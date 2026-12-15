// The book builder's seeding of an instrument's orders from CME's order-book snapshot feed, on hand-built packets, offline,
// with the owner's book kept as the server would keep it: each level's quantity from the market-by-order events.
//   1. a photo of a packet before the table began, or of one the live feed has not reached, is refused
//   2. a usable photo adds only the orders the table never saw: a live change is newer than the photo, and a live removal leaves the order out
//   3. the photo's chunks seed the instrument only at the last one, and the owner is told once
//   4. a packet gap forgets the orders and awaits a photo of the packet after the gap or later
//   5. a chunk out of order abandons the photo, keeps what it added, and the next cycle's photo completes it without doubling an order
//   6. the order-book snapshot feed's full refresh (the top level only) never rebuilds a stale book; the book snapshot feed's does
//   7. an order at a price too far from zero for a 32-bit tick count is left out: its arrival and delete change nothing, a held order moved there leaves, a photo skips it
//
//   OrderSeedTests

#include "BookBuilder.hpp"
#include "SyntheticPacket.hpp"

#include <cstdint>
#include <iostream>
#include <map>
#include <string>
#include <utility>
#include <vector>

namespace
{

using Capture::AppendTo;
using Capture::Packet;

constexpr int32_t SecurityId = 42;
constexpr uint64_t StartTime = 1'794'000'000'000'000'000ULL;
constexpr uint8_t EndOfEvent = 0x80;
int g_failures = 0;

// Report one condition; a false one fails the run.
void Check(const std::string& what, bool held)
{
	std::cout << (held ? "  ok:   " : "  FAIL: ") << what << "\n";
	if (!held)
		++g_failures;
}

// One order state at a whole-point price, as the live feed or a photo states it.
struct OrderEntry
{
	uint64_t OrderId;
	bool IsBid;
	int64_t Price;
	int32_t Quantity;
	Mdp3::MDUpdateAction MDUpdateAction = Mdp3::MDUpdateAction::New;
};

// A standalone order-book message in its own packet, closing its event.
Packet Orders(uint32_t sequenceNumber, const std::vector<OrderEntry>& entries)
{
	const uint64_t transactTime = StartTime + sequenceNumber;
	Mdp3::MDIncrementalRefreshOrderBook orderBook{};
	orderBook.TransactTime = transactTime;
	orderBook.MatchEventIndicator.Value = EndOfEvent;
	std::vector<uint8_t> body;
	AppendTo(body, orderBook);
	AppendTo(body, Sbe::GroupSize{Mdp3::MDIncrementalRefreshOrderBook_NoMDEntries::BlockLength, static_cast<uint8_t>(entries.size())});
	for (const OrderEntry& orderEntry : entries)
	{
		Mdp3::MDIncrementalRefreshOrderBook_NoMDEntries entry{};
		entry.OrderID = orderEntry.OrderId;
		entry.MDOrderPriority = orderEntry.OrderId;
		entry.MDEntryPx.Mantissa = orderEntry.Price * 1'000'000'000LL;
		entry.MDDisplayQty = orderEntry.Quantity;
		entry.SecurityID = SecurityId;
		entry.MDUpdateAction = orderEntry.MDUpdateAction;
		entry.MDEntryType = orderEntry.IsBid ? Mdp3::MDEntryTypeBook::Bid : Mdp3::MDEntryTypeBook::Offer;
		AppendTo(body, entry);
	}
	Packet packet(sequenceNumber, transactTime);
	packet.Message(Mdp3::MDIncrementalRefreshOrderBook::TemplateId, Mdp3::MDIncrementalRefreshOrderBook::BlockLength, body);
	return packet;
}

// One chunk of an order-book photo in its own snapshot-feed packet, reflecting live packet `lastMsgSeqNumProcessed`.
Packet Photo(uint32_t lastMsgSeqNumProcessed, uint32_t currentChunk, uint32_t noChunks, const std::vector<OrderEntry>& entries)
{
	Mdp3::SnapshotFullRefreshOrderBook photo{};
	photo.LastMsgSeqNumProcessed = lastMsgSeqNumProcessed;
	photo.TotNumReports = 1;
	photo.SecurityID = SecurityId;
	photo.NoChunks = noChunks;
	photo.CurrentChunk = currentChunk;
	photo.TransactTime = StartTime + lastMsgSeqNumProcessed;
	std::vector<uint8_t> body;
	AppendTo(body, photo);
	AppendTo(body, Sbe::GroupSize{Mdp3::SnapshotFullRefreshOrderBook_NoMDEntries::BlockLength, static_cast<uint8_t>(entries.size())});
	for (const OrderEntry& orderEntry : entries)
	{
		Mdp3::SnapshotFullRefreshOrderBook_NoMDEntries entry{};
		entry.OrderID = orderEntry.OrderId;
		entry.MDOrderPriority = orderEntry.OrderId;
		entry.MDEntryPx.Mantissa = orderEntry.Price * 1'000'000'000LL;
		entry.MDDisplayQty = orderEntry.Quantity;
		entry.MDEntryType = orderEntry.IsBid ? Mdp3::MDEntryTypeBook::Bid : Mdp3::MDEntryTypeBook::Offer;
		AppendTo(body, entry);
	}
	Packet packet(currentChunk, StartTime);
	packet.Message(Mdp3::SnapshotFullRefreshOrderBook::TemplateId, Mdp3::SnapshotFullRefreshOrderBook::BlockLength, body);
	return packet;
}

// A full refresh of the instrument's book in continuous trading, one level a side, reflecting live packet `lastMsgSeqNumProcessed`.
Packet BookPhoto(uint32_t lastMsgSeqNumProcessed, int64_t bid, int64_t ask)
{
	Mdp3::SnapshotFullRefresh snapshot{};
	snapshot.LastMsgSeqNumProcessed = lastMsgSeqNumProcessed;
	snapshot.TotNumReports = 1;
	snapshot.SecurityID = SecurityId;
	snapshot.RptSeq = 1;
	snapshot.TransactTime = StartTime + lastMsgSeqNumProcessed;
	snapshot.LastUpdateTime = snapshot.TransactTime;
	snapshot.MDSecurityTradingStatus = Mdp3::SecurityTradingStatus::ReadyToTrade;
	snapshot.HighLimitPrice.Mantissa = INT64_MAX;
	snapshot.LowLimitPrice.Mantissa = INT64_MAX;
	snapshot.MaxPriceVariation.Mantissa = INT64_MAX;
	std::vector<uint8_t> body;
	AppendTo(body, snapshot);
	AppendTo(body, Sbe::GroupSize{Mdp3::SnapshotFullRefresh_NoMDEntries::BlockLength, 2});
	for (const auto& [type, price] : {std::pair{Mdp3::MDEntryType::Bid, bid}, std::pair{Mdp3::MDEntryType::Offer, ask}})
	{
		Mdp3::SnapshotFullRefresh_NoMDEntries entry{};
		entry.MDEntryPx.Mantissa = price * 1'000'000'000LL;
		entry.MDEntrySize = 5;
		entry.NumberOfOrders = 1;
		entry.MDPriceLevel = 1;
		entry.MDEntryType = type;
		AppendTo(body, entry);
	}
	Packet packet(1, StartTime);
	packet.Message(Mdp3::SnapshotFullRefresh::TemplateId, Mdp3::SnapshotFullRefresh::BlockLength, body);
	return packet;
}

// The owner's book from the market-by-order events: each side's quantity per price, and whether its orders are whole.
struct OwnerBook
{
	std::map<std::pair<bool, int32_t>, int32_t> Levels;   // (is bid, ticks) -> quantity
	int32_t Seeds = 0;
	int32_t Resets = 0;

	// Apply one side's events: an Add puts its lots on the level, a Reduce or Cancel takes them off.
	void Apply(bool isBid, std::span<const Data::Order> orders)
	{
		for (const Data::Order& order : orders)
		{
			int32_t& quantity = Levels[{isBid, order.Level.Ticks}];
			quantity += order.OrderAction() == Data::MarketByOrderAction::Add ? order.Level.Quantity : -order.Level.Quantity;
			if (quantity == 0)
				Levels.erase({isBid, order.Level.Ticks});
		}
	}

	// Whether the book holds exactly these levels.
	bool Is(const std::map<std::pair<bool, int32_t>, int32_t>& expected) const { return Levels == expected; }
};

} // namespace

int main()
{
	Mdp3::BookBuilder builder;
	OwnerBook owner;
	builder.OnOrders = [&owner](int32_t, bool, Tools::Timestamp, Tools::Timestamp, Tools::Timestamp, std::span<const Data::Order> bids, std::span<const Data::Order> asks)
	{
		owner.Apply(true, bids);
		owner.Apply(false, asks);
	};
	builder.OnMarketByOrderSeeded = [&owner](int32_t) { ++owner.Seeds; };
	builder.OnMarketByOrderReset = [&owner](int32_t)
	{
		owner.Levels.clear();
		++owner.Resets;
	};
	builder.Subscribe(SecurityId, 0, 1.0, 1.0, 10, "", Mdp3::BookSource::Orders, /*orderSlots*/ 64, /*orderOverflowCapacity*/ 8);
	const auto live = [&builder](const Packet& packet)
	{
		builder.OnPacket(std::span<const uint8_t>(packet.Bytes), Tools::Timestamp(0));
		builder.EndBatch();
	};
	const auto photo = [&builder](const Packet& packet) { builder.OnOrderBookSnapshotPacket(std::span<const uint8_t>(packet.Bytes), Tools::Timestamp(0)); };
	using Mdp3::MDUpdateAction;

	// The live feed from packet 100: orders 10 and 11 arrive; order 3 (resting before we joined) changes, order 4 (likewise) leaves,
	// order 10 is partly filled; then order 11 leaves.
	live(Orders(100, {{10, true, 99, 5}, {11, false, 101, 3}}));
	live(Orders(101, {{3, true, 98, 4, MDUpdateAction::Change}, {4, false, 102, 0, MDUpdateAction::Delete}, {10, true, 99, 2, MDUpdateAction::Change}}));
	live(Orders(102, {{11, false, 101, 0, MDUpdateAction::Delete}}));

	std::cout << "1. a photo of a packet before the table began, or of one the live feed has not reached, is refused\n";
	photo(Photo(99, 1, 1, {{5, true, 97, 7}}));
	photo(Photo(103, 1, 1, {{5, true, 97, 7}}));
	Check("both refused, nothing seeded, nothing added", builder.OrderSnapshotRefusals == 2 && owner.Seeds == 0 && builder.UnseededCount() == 1 && owner.Is({{{true, 99}, 2}, {{true, 98}, 4}}));

	std::cout << "2. a usable photo adds only the orders the table never saw: a live change is newer than the photo, and a live removal leaves the order out\n";
	std::cout << "3. the photo's chunks seed the instrument only at the last one, and the owner is told once\n";
	photo(Photo(100, 1, 2, {{10, true, 99, 5}, {4, false, 102, 6}, {5, true, 97, 7}}));
	Check("chunk 1 of 2: order 5 added, order 10's older state and the removed order 4 passed over, not yet seeded", owner.Is({{{true, 99}, 2}, {{true, 98}, 4}, {{true, 97}, 7}}) && owner.Seeds == 0 && builder.UnseededCount() == 1);
	photo(Photo(100, 2, 2, {{11, false, 101, 3}, {3, true, 98, 9}, {6, false, 103, 2}}));
	Check("chunk 2 of 2: order 6 added, the removed order 11 and order 3's older state passed over, seeded once", owner.Is({{{true, 99}, 2}, {{true, 98}, 4}, {{true, 97}, 7}, {{false, 103}, 2}}) && owner.Seeds == 1 && builder.UnseededCount() == 0);
	photo(Photo(102, 1, 1, {{7, true, 96, 1}}));
	Check("seeded: a later photo changes nothing", owner.Is({{{true, 99}, 2}, {{true, 98}, 4}, {{true, 97}, 7}, {{false, 103}, 2}}) && owner.Seeds == 1);

	std::cout << "4. a packet gap forgets the orders and awaits a photo of the packet after the gap or later\n";
	live(Orders(105, {{20, true, 99, 1}}));
	Check("forgotten and told: the owner holds only the order after the gap", owner.Resets == 1 && builder.UnseededCount() == 1 && owner.Is({{{true, 99}, 1}}));
	photo(Photo(104, 1, 1, {{5, true, 97, 7}}));
	Check("a photo of the packet before the gap is refused", builder.OrderSnapshotRefusals == 3 && owner.Is({{{true, 99}, 1}}));

	std::cout << "5. a chunk out of order abandons the photo, keeps what it added, and the next cycle's photo completes it without doubling an order\n";
	photo(Photo(105, 2, 2, {{6, false, 103, 2}}));
	Check("a photo joined at its second chunk is passed over", owner.Is({{{true, 99}, 1}}) && builder.OrderSnapshotRefusals == 3);
	photo(Photo(105, 1, 3, {{5, true, 97, 7}}));
	photo(Photo(105, 3, 3, {{6, false, 103, 2}}));
	Check("chunk 3 after chunk 1: refused, order 5 kept, not seeded", builder.OrderSnapshotRefusals == 4 && owner.Is({{{true, 99}, 1}, {{true, 97}, 7}}) && owner.Seeds == 1 && builder.UnseededCount() == 1);
	photo(Photo(105, 1, 2, {{20, true, 99, 1}, {5, true, 97, 7}}));
	photo(Photo(105, 2, 2, {{6, false, 103, 2}}));
	Check("the next cycle: order 6 added, orders 20 and 5 once, seeded", owner.Is({{{true, 99}, 1}, {{true, 97}, 7}, {{false, 103}, 2}}) && owner.Seeds == 2 && builder.UnseededCount() == 0);

	std::cout << "6. the order-book snapshot feed's full refresh (the top level only) never rebuilds a stale book; the book snapshot feed's does\n";
	live(Orders(107, {{21, true, 99, 1}}));
	Check("a gap: the book is stale and the orders await their photo", builder.StaleCount() == 1 && builder.UnseededCount() == 1);
	builder.OnOrderBookSnapshotPacket(std::span<const uint8_t>(BookPhoto(107, 99, 103).Bytes), Tools::Timestamp(0));
	Check("the order-book snapshot feed's full refresh is passed over", builder.StaleCount() == 1 && builder.UnseededCount() == 1);
	builder.OnSnapshotPacket(std::span<const uint8_t>(BookPhoto(107, 99, 103).Bytes), Tools::Timestamp(0));
	Check("the book snapshot feed's rebuilds the book", builder.StaleCount() == 0);

	std::cout << "7. an order at a price too far from zero for a 32-bit tick count is left out: its arrival and delete change nothing, a held order moved there leaves, a photo skips it\n";
	const std::map<std::pair<bool, int32_t>, int32_t> before = owner.Levels;
	live(Orders(108, {{30, false, 3'000'000'000, 1}}));
	Check("an ask arriving at 3,000,000,000 changes nothing", owner.Levels == before && builder.UnrepresentablePrices == 1);
	live(Orders(109, {{31, true, 95, 2}}));
	std::map<std::pair<bool, int32_t>, int32_t> withOrder31 = before;
	withOrder31[{true, 95}] = 2;
	Check("a bid of 2 at 95 arrives", owner.Levels == withOrder31);
	live(Orders(110, {{31, true, 3'000'000'000, 2, MDUpdateAction::Change}}));
	Check("moved to 3,000,000,000, it leaves 95", owner.Levels == before && builder.UnrepresentablePrices == 2);
	live(Orders(111, {{30, false, 3'000'000'000, 0, MDUpdateAction::Delete}}));
	Check("the far ask's delete changes nothing", owner.Levels == before && builder.UnrepresentablePrices == 3);
	photo(Photo(111, 1, 1, {{30, false, 3'000'000'000, 1}, {32, true, 94, 3}}));
	std::map<std::pair<bool, int32_t>, int32_t> seeded = before;
	seeded[{true, 94}] = 3;
	Check("a photo naming it seeds only the order at 94", owner.Levels == seeded && builder.UnseededCount() == 0 && builder.UnrepresentablePrices == 4);

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
