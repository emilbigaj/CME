#pragma once

// Tracks the queue position of our own working orders — how many contracts rest ahead of and behind
// each at its price — from the order-level events of the market-data feed. One tracker per channel,
// driven by the market-data thread; the answer is published as each order's quantity-ahead and
// quantity-behind, the fields the strategies read.
//
// The front of the queue cannot be followed order by order: CME reports an order that changes price
// as one update at its new price, so an order leaving ours shows only as a smaller level total. The
// back can: everything behind us arrived after we did, while we were listening, so each is known by
// id, priority and size, and its every later change (resize, move away, delete) names it. Behind is
// that set's total, exact; ahead is what the level holds besides us and them — total − ours − behind.
//
// Arrival: a new order's own arrival may reach the feed before its acknowledgment names its id, so
// from send time every arrival at the price is collected (and where each went, should it leave);
// the acknowledgment fixes our priority, and the arrivals older than us are dropped — they are
// ahead, inside the level total. Once the id is known the slot follows our own order on the feed:
// an event of ours at another price is the replace landing there (the back of that level, nobody
// behind yet), a new priority at the same price a re-queue; a replace that is refused shows nothing
// and changes nothing. Every acknowledgment carries the acked price and the match engine's time —
// the clock the feed stamps too — so an acknowledgment newer than our last own feed event re-seats
// a slot the feed never showed moving (a gap, a replace sent before the create's acknowledgment),
// and an older one is history. A packet gap or a resync loses order events, so it drops the set:
// until our order is next seen, everyone else at the level is ahead of us. An acknowledged order is
// counted inside its level even before the feed shows it, so the answer is never the level including
// ourselves. An order resting below the visible window has no level total and publishes "unknown"
// ahead; behind stays exact throughout.

#include "Mdp3Sbe.hpp"

#include <array>
#include <cstdint>
#include <functional>
#include <span>

namespace Mdp3
{

class QueueTracker
{
public:
	// Published while an order's position cannot be known (resting below the visible window, or no slot to track it).
	static constexpr int32_t UnknownQuantityAhead = -1;

	// The order lifecycle commands the execution thread sends across; the market-data thread applies them between packets (single producer, single consumer).
	enum class CommandKind : uint8_t
	{
		PreArm = 1,       // new order sent: start collecting arrivals at its price
		Arm = 2,          // acknowledged (every state publish, a partial fill included): the exchange order id, the acked price and the remaining size
		Disarm = 3,       // done (filled, cancelled, rejected): free the slot
	};

	struct Command
	{
		CommandKind Kind = CommandKind::PreArm;
		int8_t IsBid = 0;
		int32_t SecurityID = 0;
		int32_t InstrumentId = 0;
		int32_t Ticks = 0;               // our order's price (the acked price on an Arm)
		int32_t Quantity = 0;            // our displayed quantity (the remaining quantity on an Arm)
		uint64_t ClientOrderId = 0;
		uint64_t ExchangeOrderID = 0;    // Arm only
		uint64_t ExchangeTime = 0;       // Arm only: the acknowledgment's match-engine time (the feed carries the same clock)
	};

	// Wired by the owner: the book's level total (same thread writes it, so reading it here is
	// consistent), whether a price is inside the visible window, and the publisher for a changed quantity ahead or behind.
	std::function<int32_t(int32_t instrumentId, bool isBid, int32_t ticks)> ReadLevelQuantity;
	std::function<bool(int32_t instrumentId, bool isBid, int32_t ticks)> IsPriceVisible;
	std::function<void(uint64_t clientOrderId, int32_t quantityAhead, int32_t quantityBehind)> OnQuantityAhead;

	// Counters for judgement, not control: how often the answer could not be exact, and how the slots moved.
	uint64_t ArrivalOverflows = 0;    // more orders joined behind one of ours than the set holds; behind is a lower bound from then on
	uint64_t SlotOverflows = 0;       // more working orders on the channel than slots; those publish unknown
	uint64_t Moves = 0;               // our own order seen landing at another price (replaces that went through)
	uint64_t Reseats = 0;             // an acknowledgment placed a slot at a price the feed had not shown it at
	uint64_t Resets = 0;              // a gap or resync dropped the sets (conservative until our orders are next seen)

private:
	enum class SlotState : uint8_t { Free, Pending, Armed };

	// One order that joined our price after we sent (before our arrival is known) or after we arrived.
	struct Arrival
	{
		uint64_t OrderID = 0;
		uint64_t Priority = 0;
		int32_t Quantity = 0;
	};

	// One order that left a pending order's price for another before the acknowledgment named ours: our own new order may be among them, replaced before it was acknowledged.
	struct Departure
	{
		uint64_t OrderID = 0;
		uint64_t Priority = 0;
		uint64_t TransactTime = 0;
		int32_t Ticks = 0;
		int32_t Quantity = 0;
		int8_t IsBid = 0;
	};

	// One working order of ours, with the orders that joined its price behind it.
	struct OwnOrder
	{
		static constexpr int32_t ArrivalCapacity = 256;
		static constexpr int32_t DepartureCapacity = 8;

		uint64_t ClientOrderId = 0;
		uint64_t ExchangeOrderID = 0;
		uint64_t Priority = 0;            // our place in the queue, from our own arrival on the feed
		uint64_t LastOwnEventTime = 0;    // match-engine time of our order's last event on the feed: an older acknowledgment cannot move the slot
		uint64_t SeatTime = 0;            // match-engine time of the acknowledgment that last seated the slot: an older own event cannot move it either
		int32_t SecurityID = 0;
		int32_t InstrumentId = 0;
		int32_t Ticks = 0;
		int32_t OwnQuantity = 0;
		int32_t BehindQuantity = 0;       // the arrivals' total
		int32_t PublishedAhead = INT32_MIN;   // "never published": the first publish always lands
		int32_t PublishedBehind = INT32_MIN;
		SlotState State = SlotState::Free;
		int8_t IsBid = 0;
		bool Arrived = false;             // our own arrival seen: the arrivals are all behind us
		bool ArrivalOverflow = false;
		int32_t ArrivalCount = 0;
		int32_t DepartureCount = 0;
		int32_t DepartureNext = 0;        // the ring's next write
		Arrival Arrivals[ArrivalCapacity];
		Departure Departures[DepartureCapacity];
	};

	static constexpr int32_t Capacity = 64;
	std::array<OwnOrder, static_cast<size_t>(Capacity)> _orders{};
	std::array<int32_t, static_cast<size_t>(Capacity)> _active{};   // the slots in use, dense: the per-event walk touches only these
	int32_t _activeCount = 0;

public:
	// True when any order is pending or armed — the one-branch skip for the hot path.
	bool HasOrders() const { return _activeCount != 0; }

	// Apply one lifecycle command from the execution thread (called between packets).
	void Apply(const Command& command)
	{
		switch (command.Kind)
		{
			case CommandKind::PreArm: PreArm(command); break;
			case CommandKind::Arm:    Arm(command); break;
			case CommandKind::Disarm: Disarm(command); break;
		}
	}

	// One order-level event from the feed (piggybacked on a book message or standalone), at the order's current price, with its message's match-engine time.
	void OnOrderEvent(int32_t securityId, bool isBid, int32_t ticks, uint64_t orderId, uint64_t priority, int32_t quantity, OrderUpdateAction action, uint64_t transactTime)
	{
		for (int32_t active = 0; active < _activeCount; ++active)
		{
			OwnOrder& order = _orders[static_cast<size_t>(_active[static_cast<size_t>(active)])];
			if (order.SecurityID != securityId)
				continue;
			const bool atOurPrice = order.Ticks == ticks && (order.IsBid != 0) == isBid;

			// Step 1: Our own order. At another price it is our replace landing there: the slot follows, at the back of that level. At our price a
			// priority we do not hold is our arrival (or a re-queue): the arrivals older than it are ahead of us. Our displayed size comes with it;
			// a delete is our fill or cancel, nothing of ours rests until the done state frees the slot. An event older than the acknowledgment
			// that seated the slot is history.
			if (orderId != 0 && orderId == order.ExchangeOrderID)
			{
				if (transactTime < order.SeatTime)
					continue;
				order.LastOwnEventTime = transactTime;
				if (action == OrderUpdateAction::Delete)
				{
					order.OwnQuantity = 0;
					continue;
				}
				if (!atOurPrice)
				{
					++Moves;
					Seat(order, isBid, ticks);
				}
				if (!order.Arrived || priority != order.Priority)
					OnArrived(order, priority);
				order.OwnQuantity = quantity;
				continue;
			}

			// Step 2: An order in the set: take out what it held; it stays in only if it still rests at our price, behind us (a resize keeps its
			// priority; a move away or a delete leaves; a re-queue here gets a new priority, still behind). While our id is unknown, where a leaver went is kept: it may be us.
			const int32_t index = Find(order, orderId);
			if (index >= 0)
			{
				if (order.State == SlotState::Pending && !atOurPrice && action != OrderUpdateAction::Delete)
					Depart(order, orderId, isBid, ticks, priority, quantity, transactTime);
				Remove(order, index);
			}

			// Step 3: Anything resting at our price that joined after us (or after the send, before our arrival is known) goes in.
			if (atOurPrice && action != OrderUpdateAction::Delete && (!order.Arrived || priority > order.Priority))
				Add(order, orderId, priority, quantity);
		}
	}

	// The batch ended and the books are published: settle every armed order against its level total and publish what moved. An instrument whose
	// event straddles into the next packet had its book withheld, so its orders wait for the batch that settles it.
	void OnEndOfEvent(std::span<const int32_t> withheldSecurityIds = {})
	{
		for (int32_t active = 0; active < _activeCount; ++active)
		{
			OwnOrder& order = _orders[static_cast<size_t>(_active[static_cast<size_t>(active)])];
			if (order.State != SlotState::Armed)
				continue;
			bool withheld = false;
			for (const int32_t securityId : withheldSecurityIds)
				withheld |= securityId == order.SecurityID;
			if (!withheld)
				Publish(order);
		}
	}

	// The instrument's book went stale (a gap, a crossed book, a channel reset): the order events of the gap are lost, so what was behind us is
	// unknown; everyone else at the level is ahead until our orders are next seen on the feed.
	void OnStale(int32_t securityId)
	{
		bool any = false;
		for (int32_t active = 0; active < _activeCount; ++active)
		{
			OwnOrder& order = _orders[static_cast<size_t>(_active[static_cast<size_t>(active)])];
			if (order.SecurityID == securityId)
			{
				Seat(order, order.IsBid != 0, order.Ticks);
				any = true;
			}
		}
		if (any)
			++Resets;
	}

	void OnStaleAll()
	{
		if (_activeCount == 0)
			return;
		for (int32_t active = 0; active < _activeCount; ++active)
		{
			OwnOrder& order = _orders[static_cast<size_t>(_active[static_cast<size_t>(active)])];
			Seat(order, order.IsBid != 0, order.Ticks);
		}
		++Resets;
	}

private:
	// Start collecting arrivals at the order's price the moment a new order is sent.
	void PreArm(const Command& command)
	{
		// Step 1: An armed order keeps its state: CME keeps the exchange order id across a modify, so the feed itself shows where the replace lands (or nothing, when it is refused); otherwise claim a free slot.
		OwnOrder* order = Get(command.ClientOrderId);
		if (order != nullptr)
		{
			if (order->ExchangeOrderID != 0)
				return;
		}
		else
		{
			order = Claim(command);
			if (order == nullptr)
				return;
		}

		// Step 2: Fresh state for this price: the new order joins the back, nobody is behind it yet.
		order->ExchangeOrderID = 0;
		order->Priority = 0;
		order->OwnQuantity = command.Quantity;
		order->DepartureCount = 0;
		order->DepartureNext = 0;
		order->State = SlotState::Pending;
		Seat(*order, command.IsBid != 0, command.Ticks);
	}

	// The acknowledgment: our exchange order id, the price the order rests at and its remaining size; then publish.
	void Arm(const Command& command)
	{
		// Step 1: An order never pre-armed (working across a restart, or sent while the slots were full) is tracked from here, conservatively.
		OwnOrder* orderPointer = Get(command.ClientOrderId);
		if (orderPointer == nullptr)
		{
			orderPointer = Claim(command);
			if (orderPointer == nullptr)
				return;
			orderPointer->ExchangeOrderID = 0;
			orderPointer->Priority = 0;
			Seat(*orderPointer, command.IsBid != 0, command.Ticks);
		}
		OwnOrder& order = *orderPointer;

		// Step 2: An acknowledgment older than our last own event on the feed is history (several replaces in flight: the first's acknowledgment lands
		// after the feed showed the second). A current one brings the remaining size, and the acked price is where the order rests: a slot the feed
		// never showed moving there (a gap, a replace sent before the create's acknowledgment) is re-seated. Then converge, don't reset — every
		// state publish re-arms (a partial fill included), and an armed slot already holds its position.
		if (command.ExchangeTime >= order.LastOwnEventTime)
		{
			order.OwnQuantity = command.Quantity;
			if (order.Ticks != command.Ticks || (order.IsBid != 0) != (command.IsBid != 0))
			{
				++Reseats;
				Seat(order, command.IsBid != 0, command.Ticks);
				order.SeatTime = command.ExchangeTime;
			}
		}
		if (order.State == SlotState::Armed && order.ExchangeOrderID == command.ExchangeOrderID)
			return;
		order.ExchangeOrderID = command.ExchangeOrderID;
		order.State = SlotState::Armed;

		// Step 3: A new order's arrival reached the feed before its id was known: it sits in the set — take it out, it fixes our priority. Or it
		// was replaced before the acknowledgment and already left for another price: the departure says where, the slot follows there.
		if (!order.Arrived)
		{
			const int32_t index = Find(order, command.ExchangeOrderID);
			if (index >= 0)
			{
				const uint64_t priority = order.Arrivals[index].Priority;
				Remove(order, index);
				OnArrived(order, priority);
			}
			else if (const Departure* departure = FindDeparture(order, command.ExchangeOrderID); departure != nullptr)
			{
				++Moves;
				const Departure went = *departure;
				Seat(order, went.IsBid != 0, went.Ticks);
				OnArrived(order, went.Priority);
				order.OwnQuantity = went.Quantity;
				order.LastOwnEventTime = went.TransactTime;
			}
		}
		Publish(order);
	}

	// The order is done: free its slot.
	void Disarm(const Command& command)
	{
		for (int32_t active = 0; active < _activeCount; ++active)
		{
			OwnOrder& order = _orders[static_cast<size_t>(_active[static_cast<size_t>(active)])];
			if (order.ClientOrderId != command.ClientOrderId)
				continue;
			order.State = SlotState::Free;
			order.ClientOrderId = 0;
			_active[static_cast<size_t>(active)] = _active[static_cast<size_t>(--_activeCount)];
			return;
		}
	}

	// ---- helpers ----

	OwnOrder* Get(uint64_t clientOrderId)
	{
		for (int32_t active = 0; active < _activeCount; ++active)
		{
			OwnOrder& order = _orders[static_cast<size_t>(_active[static_cast<size_t>(active)])];
			if (order.ClientOrderId == clientOrderId)
				return &order;
		}
		return nullptr;
	}

	// A free slot for the command's order, or none: then the order publishes unknown rather than keeping the hub's in-flight seed.
	OwnOrder* Claim(const Command& command)
	{
		for (int32_t slot = 0; slot < Capacity; ++slot)
		{
			OwnOrder& order = _orders[static_cast<size_t>(slot)];
			if (order.State != SlotState::Free)
				continue;
			_active[static_cast<size_t>(_activeCount++)] = slot;
			order.ClientOrderId = command.ClientOrderId;
			order.SecurityID = command.SecurityID;
			order.InstrumentId = command.InstrumentId;
			order.LastOwnEventTime = 0;
			order.SeatTime = 0;
			order.DepartureCount = 0;
			order.DepartureNext = 0;
			order.PublishedAhead = INT32_MIN;
			order.PublishedBehind = INT32_MIN;
			order.State = SlotState::Pending;
			return &order;
		}
		++SlotOverflows;
		if (OnQuantityAhead)
			OnQuantityAhead(command.ClientOrderId, UnknownQuantityAhead, UnknownQuantityAhead);
		return nullptr;
	}

	// Put the order at a price with nothing known about the queue there: our arrival is yet to be seen, nobody is behind.
	static void Seat(OwnOrder& order, bool isBid, int32_t ticks)
	{
		order.Ticks = ticks;
		order.IsBid = isBid ? 1 : 0;
		order.Arrived = false;
		order.ArrivalOverflow = false;
		order.ArrivalCount = 0;
		order.BehindQuantity = 0;
	}

	// Our arrival at the back: our priority is fixed, and every collected arrival older than us is ahead — inside the level total, not behind.
	static void OnArrived(OwnOrder& order, uint64_t priority)
	{
		order.Arrived = true;
		order.Priority = priority;
		for (int32_t i = order.ArrivalCount - 1; i >= 0; --i)
			if (order.Arrivals[i].Priority < priority)
				Remove(order, i);
	}

	// The set's index of an order id, or -1.
	static int32_t Find(const OwnOrder& order, uint64_t orderId)
	{
		if (orderId == 0)
			return -1;
		for (int32_t i = 0; i < order.ArrivalCount; ++i)
			if (order.Arrivals[i].OrderID == orderId)
				return i;
		return -1;
	}

	// Into the set; an entry without an id or a priority could never be taken out again, so it stays out.
	void Add(OwnOrder& order, uint64_t orderId, uint64_t priority, int32_t quantity)
	{
		if (orderId == 0 || priority == UINT64_MAX)
			return;
		if (order.ArrivalCount >= OwnOrder::ArrivalCapacity)
		{
			if (!order.ArrivalOverflow)
				++ArrivalOverflows;
			order.ArrivalOverflow = true;
			return;
		}
		order.Arrivals[order.ArrivalCount++] = Arrival{orderId, priority, quantity};
		order.BehindQuantity += quantity;
	}

	// Take one arrival out (the last fills its place; order in the set does not matter).
	static void Remove(OwnOrder& order, int32_t index)
	{
		order.BehindQuantity -= order.Arrivals[index].Quantity;
		order.Arrivals[index] = order.Arrivals[--order.ArrivalCount];
	}

	// Where a leaver of a pending order's price went (a ring: the latest leavers, our own among them if we were replaced before the acknowledgment).
	static void Depart(OwnOrder& order, uint64_t orderId, bool isBid, int32_t ticks, uint64_t priority, int32_t quantity, uint64_t transactTime)
	{
		order.Departures[order.DepartureNext] = Departure{orderId, priority, transactTime, ticks, quantity, isBid ? int8_t(1) : int8_t(0)};
		order.DepartureNext = (order.DepartureNext + 1) % OwnOrder::DepartureCapacity;
		if (order.DepartureCount < OwnOrder::DepartureCapacity)
			++order.DepartureCount;
	}

	static const Departure* FindDeparture(const OwnOrder& order, uint64_t orderId)
	{
		for (int32_t i = 0; i < order.DepartureCount; ++i)
			if (order.Departures[i].OrderID == orderId)
				return &order.Departures[i];
		return nullptr;
	}

	// Settle against the level total and publish only when a number the strategy sees actually moved. An armed order is acknowledged, so it is
	// inside the level total: ahead is the level less ourselves and whoever is behind — everyone else, until our arrival has been seen. Below
	// the visible window ahead is unknown.
	void Publish(OwnOrder& order)
	{
		const int32_t level = ReadLevelQuantity(order.InstrumentId, order.IsBid != 0, order.Ticks);
		const bool known = level > 0 && IsPriceVisible(order.InstrumentId, order.IsBid != 0, order.Ticks);
		const int32_t behind = order.Arrived ? order.BehindQuantity : 0;
		const int32_t rest = level - order.OwnQuantity - behind;
		const int32_t ahead = known ? (rest > 0 ? rest : 0) : UnknownQuantityAhead;
		if (ahead == order.PublishedAhead && behind == order.PublishedBehind)
			return;
		order.PublishedAhead = ahead;
		order.PublishedBehind = behind;
		if (OnQuantityAhead)
			OnQuantityAhead(order.ClientOrderId, ahead, behind);
	}
};

} // namespace Mdp3
