#pragma once

// A channel's resting orders as CME's order-level entries tell them, and the market-by-order events each one makes. CME speaks
// in order states: a new order, an order's new price and quantity, an order gone. The server's market-by-order contract speaks
// in level deltas: Add the full quantity, Reduce by the lots taken while the order keeps its place, Cancel the full resting
// quantity. Turning one into the other needs each order's last state, so the table keeps it: a smaller quantity at the same
// price is a Reduce, anything else (a larger quantity, a new price) is a Cancel of the old state and an Add of the new one,
// which is also how the exchange treats it (the order loses its place).
//
// CME numbers orders across the channel in arrival order, almost without gaps (a recording: 22,612 new orders over 83,727
// ids, every one above the last). So an order's id is its address: a power-of-two array indexed by the id's low bits, the
// whole id kept beside the state to tell a slot's owner. One load finds an order, with no hashing or probing, and the orders
// that come and go within seconds — most of them — live in neighbouring slots the cache already holds. An order still resting
// when the numbering comes round to its slot again moves to a small overflow map, where the long-lived few are found on a
// second look. Both are sized once at subscription and never grow: a full overflow map is the capacity reached, and the
// caller starts the orders over rather than allocate on the market-data thread.
//
// Orders that rested before we joined are unknown until an order-book snapshot seeds them; a change to one is taken as its
// arrival (its quantity becomes known from then on) and a removal of one is counted and passed over. The snapshot is a photo
// of every order as of one feed packet, and it arrives thousands of packets after the live feed passed that packet (3,586 at
// the median on the equity channel, 2026-12-07), so it is older than what the table holds: an order the table knows already
// has its newer state, and only an order the table has never seen is taken from the photo. What the photo still shows but the
// live feed has since removed must not come back, so while an instrument awaits its photo every removal leaves a tombstone
// (the order's id with no quantity) in the order's slot, or in the overflow map when another order holds the slot; the
// overflow's tombstones are swept once no instrument awaits a photo, and a slot's are simply overwritten by later orders.

#include "Mdp3Sbe.hpp"
#include "Tick.hpp"   // Data::Order / MarketByOrderAction / Side
#include "HashMap.hpp"

#include <algorithm>
#include <bit>
#include <cstdint>
#include <stdexcept>
#include <vector>

namespace Mdp3
{

// One instrument's market-by-order events for the current match event, per side, in arrival order.
struct OrderEvents
{
	// The most events one side carries before they go out; a match event with more goes out in several parts.
	static constexpr int32_t Capacity = 256;

	Data::Order Bids[Capacity];
	Data::Order Asks[Capacity];
	int32_t BidsCount = 0;
	int32_t AsksCount = 0;

	// Whether either side lacks room for what one order state can make (a Cancel and an Add), so the events must go out first.
	bool Full() const { return BidsCount > Capacity - 2 || AsksCount > Capacity - 2; }

	// Whether the current match event has gathered any event.
	bool Any() const { return BidsCount + AsksCount > 0; }

	// Forget the gathered events (they were sent, or the orders were forgotten).
	void Clear()
	{
		BidsCount = 0;
		AsksCount = 0;
	}

	// Append one event to its side; the caller sends the events once Full, so there is always room.
	void Add(bool isBid, const Data::Order& order)
	{
		if (isBid)
			Bids[BidsCount++] = order;
		else
			Asks[AsksCount++] = order;
	}
};

class OrderTable
{
public:
	// Counters for judgement.
	uint64_t UnknownChanges = 0;   // changes to an order we never saw arrive, taken as its arrival
	uint64_t UnknownDeletes = 0;   // removals of an order we never saw arrive, passed over
	uint64_t Restatements = 0;     // changes that left price and quantity as they were (a priority-only change)
	uint64_t Evictions = 0;        // orders moved to the overflow map when the numbering came round to their slot
	uint64_t SeededOrders = 0;     // orders taken from an order-book snapshot, never seen live
	uint64_t SeedsKnown = 0;       // orders a snapshot showed that the table already knew, or knew as removed: the live state is newer

	// A table addressing `slots` orders by id (rounded up to a power of two), and holding at most `overflowCapacity` long-lived ones beside them.
	OrderTable(int32_t slots, int32_t overflowCapacity)
		: _slots(std::bit_ceil(static_cast<uint32_t>(slots))), _mask(std::bit_ceil(static_cast<uint64_t>(slots)) - 1),
		  _overflow(overflowCapacity * 5 / 4 + 1, /*allowResize*/ false), _overflowLimit(overflowCapacity)
	{
		_overflowTombstones.reserve(static_cast<size_t>(overflowCapacity));
	}

	// How many orders (and tombstones) rest in the overflow map now.
	int32_t OverflowCount() const { return _overflow.Count(); }

	// Forget every order and tombstone (a gap or channel reset made them untrustworthy).
	void Clear()
	{
		std::fill(_slots.begin(), _slots.end(), Slot{});
		_overflow.Clear();
		_overflowTombstones.clear();
	}

	// Leave a tombstone for every removal while some instrument awaits its order-book snapshot; turned off, the overflow's tombstones are swept.
	void SetTombstoning(bool tombstoning)
	{
		_tombstoning = tombstoning;
		if (tombstoning)
			return;
		for (const uint64_t orderId : _overflowTombstones)
		{
			Slot removed;
			const Slot* buried = _overflow.TryGetValueRef(orderId);
			if (buried != nullptr && buried->SignedQuantity == 0)
				_overflow.TryRemove(orderId, removed);
		}
		_overflowTombstones.clear();
	}

	// Take one order an order-book snapshot shows: only one the table has never seen, live or removed, is added. False when the overflow map is full.
	bool Seed(bool isBid, int32_t ticks, uint64_t orderId, uint64_t priority, int32_t quantity, OrderEvents& events)
	{
		if (_slots[static_cast<size_t>(orderId & _mask)].OrderId == orderId || _overflow.ContainsKey(orderId))
		{
			++SeedsKnown;
			return true;
		}
		++SeededOrders;
		return Apply(isBid, ticks, orderId, priority, quantity, OrderUpdateAction::New, events);
	}

	// Apply one CME order state and gather the events it makes. False when the overflow map is full: the caller starts the orders over.
	bool Apply(bool isBid, int32_t ticks, uint64_t orderId, uint64_t priority, int32_t quantity, OrderUpdateAction action, OrderEvents& events)
	{
		const uint64_t priorityId = priority & PriorityMask;
		Slot& slot = _slots[static_cast<size_t>(orderId & _mask)];
		Slot* resting = slot.OrderId == orderId ? &slot : _overflow.TryGetValueRef(orderId);
		if (resting != nullptr && resting->SignedQuantity == 0)
			resting = nullptr;   // a tombstone: the order was removed

		// Step 1: A removal takes the order's whole resting quantity off its level, and leaves its tombstone while one is wanted.
		if (action == OrderUpdateAction::Delete || quantity <= 0)
		{
			if (resting == nullptr)
			{
				++UnknownDeletes;
				return !_tombstoning || Bury(orderId, slot);
			}
			events.Add(resting->IsBid(), Data::Order(priorityId, Data::MarketByOrderAction::Cancel, SideOf(resting->IsBid()), resting->Ticks, resting->Quantity()));
			if (resting == &slot)
				slot = Slot{};
			else
			{
				Slot removed;
				_overflow.TryRemove(orderId, removed);
			}
			return !_tombstoning || Bury(orderId, slot);
		}

		// Step 2: A change to a resting order: a smaller quantity at the same price keeps its place, anything else leaves and rejoins.
		if (resting != nullptr)
		{
			const int32_t restingQuantity = resting->Quantity();
			if (resting->IsBid() == isBid && resting->Ticks == ticks)
			{
				if (quantity == restingQuantity)
				{
					++Restatements;
					return true;
				}
				if (quantity < restingQuantity)
				{
					events.Add(isBid, Data::Order(priorityId, Data::MarketByOrderAction::Reduce, SideOf(isBid), ticks, restingQuantity - quantity));
					resting->SignedQuantity = isBid ? quantity : -quantity;
					return true;
				}
			}
			events.Add(resting->IsBid(), Data::Order(priorityId, Data::MarketByOrderAction::Cancel, SideOf(resting->IsBid()), resting->Ticks, restingQuantity));
			events.Add(isBid, Data::Order(priorityId, Data::MarketByOrderAction::Add, SideOf(isBid), ticks, quantity));
			*resting = Slot{orderId, ticks, isBid ? quantity : -quantity};
			return true;
		}

		// Step 3: An arrival (or a change to an order that rested before we joined) takes its slot; an order still resting there moves
		// aside, and so does another order's tombstone while tombstones are wanted.
		if (action != OrderUpdateAction::New)
			++UnknownChanges;
		if (slot.OrderId != 0 && slot.OrderId != orderId && (slot.SignedQuantity != 0 || _tombstoning))
		{
			if (_overflow.Count() >= _overflowLimit)
				return false;
			_overflow.TryAdd(slot.OrderId, slot);
			if (slot.SignedQuantity == 0)
				_overflowTombstones.push_back(slot.OrderId);
			++Evictions;
		}
		slot = Slot{orderId, ticks, isBid ? quantity : -quantity};
		events.Add(isBid, Data::Order(priorityId, Data::MarketByOrderAction::Add, SideOf(isBid), ticks, quantity));
		return true;
	}

private:
	// The market-by-order record keeps 48 bits of priority.
	static constexpr uint64_t PriorityMask = (uint64_t{1} << 48) - 1;

	// One resting order's last state, 16 bytes so four share a cache line: the side rides in the quantity's sign. An id of 0 is an empty slot (CME never issues it), an id with no quantity a removed order's tombstone.
	struct Slot
	{
		uint64_t OrderId = 0;
		int32_t Ticks = 0;
		int32_t SignedQuantity = 0;   // bids positive, asks negative

		bool IsBid() const { return SignedQuantity > 0; }
		int32_t Quantity() const { return SignedQuantity > 0 ? SignedQuantity : -SignedQuantity; }
	};
	static_assert(sizeof(Slot) == 16);

	std::vector<Slot> _slots;
	uint64_t _mask = 0;
	Tools::HashMap<uint64_t, Slot> _overflow;
	int32_t _overflowLimit = 0;
	bool _tombstoning = false;                   // some instrument awaits its order-book snapshot: removals leave tombstones
	std::vector<uint64_t> _overflowTombstones;   // the ids whose tombstones sit in the overflow map, swept when tombstoning ends (reserved, never grows past the map)

	static Data::Side SideOf(bool isBid) { return isBid ? Data::Side::Buy : Data::Side::Sell; }

	// Leave a removed order's tombstone: in its slot unless another order rests there, else in the overflow map. False when the overflow map is full.
	bool Bury(uint64_t orderId, Slot& slot)
	{
		if (slot.SignedQuantity == 0 && (slot.OrderId == 0 || slot.OrderId == orderId))
		{
			slot = Slot{orderId, 0, 0};
			return true;
		}
		if (_overflow.ContainsKey(orderId))
			return true;
		if (_overflow.Count() >= _overflowLimit)
			return false;
		_overflow.TryAdd(orderId, Slot{orderId, 0, 0});
		_overflowTombstones.push_back(orderId);
		return true;
	}
};

} // namespace Mdp3
