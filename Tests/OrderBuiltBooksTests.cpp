// The order-built books between the book builder and the trading server, on hand-built packets, offline. A model holds every order
// CME rests (some the live feed never names); each live packet carries the order changes and the venue's two-level book that the
// model implies, so the venue and the orders disagree only where the test hides an order from the live feed. The server's book is
// kept as the server keeps it, and the checks compare it with the venue's book or with the one built from the orders.
//   1. the server shows the venue's book until the orders are seeded and agree at an event close, then the order-built book whole; another instrument goes straight through
//   2. the server's copy stays the order-built book: a trade takes its lots at once, the close restates an implied fill, a real fill moves it, and a level the window reaches again is refilled
//   3. a close that disagrees with the venue puts the venue's book back and starts the orders over; the next photo and an agreeing close switch again
//   4. the third disagreement leaves the instrument on the venue's book for good
//   5. a packet gap while the order-built book shows puts the venue's book back and awaits a photo
//   6. a ladder of resting asks far above the market, past the library's default span and its outliers, still fits the book's full depth
//   7. crossed orders in an auction the server was told of: the venue shows them merged at the indicative price, and the server shows the crossed orders with no
//      disagreement and the orders kept, also when the indicative price lies beyond every bid and only the asks merge
//   8. crossed orders the venue merges after the server was told Open: the server shows the venue's merge, never a crossed book under Open, the orders kept;
//      the order-built book returns once they uncross; a book crossed partway through an event under Open waits for the close
//
//   OrderBuiltBooksTests

#include "BookBuilder.hpp"
#include "OrderBuiltBooks.hpp"
#include "ReplayBook.hpp"
#include "SyntheticPacket.hpp"

#include <cstdint>
#include <functional>
#include <iostream>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace
{

using Capture::AppendTo;
using Capture::Packet;

constexpr int32_t KeptSecurityId = 42;    // instrument 0, kept by its orders
constexpr int32_t OtherSecurityId = 43;   // instrument 1, straight through
constexpr int32_t VenueDepth = 2;         // the kept instrument's venue book: two levels a side, so the order-built one is visibly deeper
constexpr uint64_t Second = 1'000'000'000ULL;
constexpr uint64_t StartTime = 1'794'000'000ULL * Second;
constexpr uint8_t EndOfEvent = 0x80;
int g_failures = 0;

// Report one condition; a false one fails the run.
void Check(const std::string& what, bool held)
{
	std::cout << (held ? "  ok:   " : "  FAIL: ") << what << "\n";
	if (!held)
		++g_failures;
}

// One order state at a whole-point price.
struct OrderEntry
{
	uint64_t OrderId;
	bool IsBid;
	int64_t Price;
	int32_t Quantity;
	Mdp3::MDUpdateAction MDUpdateAction = Mdp3::MDUpdateAction::New;
};

// One trade at a whole-point price.
struct TradeEntry
{
	int64_t Price;
	int32_t Quantity;
	Mdp3::AggressorSide AggressorSide;
};

// One venue level at a whole-point price.
struct LevelEntry
{
	bool IsBid;
	int64_t Price;
	int32_t Quantity;
	Mdp3::MDUpdateAction MDUpdateAction;
};

using Levels = std::map<std::pair<bool, int64_t>, int32_t>;   // (is bid, price) -> quantity

// One live packet of one instrument: its trade summary, its order changes, then its book message, which closes the event when asked.
Packet LivePacket(uint32_t sequenceNumber, int32_t securityId, uint32_t& rptSeq, const std::vector<TradeEntry>& trades, const std::vector<OrderEntry>& orders, const std::vector<LevelEntry>& levels, bool closes)
{
	const uint64_t transactTime = StartTime + sequenceNumber * Second;
	Packet packet(sequenceNumber, transactTime);

	// Step 1: The trades, ahead of the book, as CME sends them.
	if (!trades.empty())
	{
		Mdp3::MDIncrementalRefreshTradeSummary summary{};
		summary.TransactTime = transactTime;
		std::vector<uint8_t> body;
		AppendTo(body, summary);
		AppendTo(body, Sbe::GroupSize{Mdp3::MDIncrementalRefreshTradeSummary_NoMDEntries::BlockLength, static_cast<uint8_t>(trades.size())});
		for (const TradeEntry& tradeEntry : trades)
		{
			Mdp3::MDIncrementalRefreshTradeSummary_NoMDEntries entry{};
			entry.MDEntryPx.Mantissa = tradeEntry.Price * 1'000'000'000LL;
			entry.MDEntrySize = tradeEntry.Quantity;
			entry.SecurityID = securityId;
			entry.RptSeq = ++rptSeq;
			entry.NumberOfOrders = 1;
			entry.AggressorSide = tradeEntry.AggressorSide;
			entry.MDUpdateAction = Mdp3::MDUpdateAction::New;
			AppendTo(body, entry);
		}
		AppendTo(body, Sbe::GroupSize8Byte{Mdp3::MDIncrementalRefreshTradeSummary_NoOrderIDEntries::BlockLength, {}, 0});
		packet.Message(Mdp3::MDIncrementalRefreshTradeSummary::TemplateId, Mdp3::MDIncrementalRefreshTradeSummary::BlockLength, body);
	}

	// Step 2: The order changes, as a standalone order-book message.
	if (!orders.empty())
	{
		Mdp3::MDIncrementalRefreshOrderBook orderBook{};
		orderBook.TransactTime = transactTime;
		std::vector<uint8_t> body;
		AppendTo(body, orderBook);
		AppendTo(body, Sbe::GroupSize{Mdp3::MDIncrementalRefreshOrderBook_NoMDEntries::BlockLength, static_cast<uint8_t>(orders.size())});
		for (const OrderEntry& orderEntry : orders)
		{
			Mdp3::MDIncrementalRefreshOrderBook_NoMDEntries entry{};
			entry.OrderID = orderEntry.OrderId;
			entry.MDOrderPriority = orderEntry.OrderId;
			entry.MDEntryPx.Mantissa = orderEntry.Price * 1'000'000'000LL;
			entry.MDDisplayQty = orderEntry.Quantity;
			entry.SecurityID = securityId;
			entry.MDUpdateAction = orderEntry.MDUpdateAction;
			entry.MDEntryType = orderEntry.IsBid ? Mdp3::MDEntryTypeBook::Bid : Mdp3::MDEntryTypeBook::Offer;
			AppendTo(body, entry);
		}
		packet.Message(Mdp3::MDIncrementalRefreshOrderBook::TemplateId, Mdp3::MDIncrementalRefreshOrderBook::BlockLength, body);
	}

	// Step 3: The book message, even with no levels: it carries the end of the event.
	Mdp3::MDIncrementalRefreshBook book{};
	book.TransactTime = transactTime;
	book.MatchEventIndicator.Value = closes ? EndOfEvent : 0;
	std::vector<uint8_t> body;
	AppendTo(body, book);
	AppendTo(body, Sbe::GroupSize{Mdp3::MDIncrementalRefreshBook_NoMDEntries::BlockLength, static_cast<uint8_t>(levels.size())});
	for (const LevelEntry& levelEntry : levels)
	{
		Mdp3::MDIncrementalRefreshBook_NoMDEntries entry{};
		entry.MDEntryPx.Mantissa = levelEntry.Price * 1'000'000'000LL;
		entry.MDEntrySize = levelEntry.Quantity;
		entry.SecurityID = securityId;
		entry.RptSeq = ++rptSeq;
		entry.NumberOfOrders = 1;
		entry.MDPriceLevel = 1;
		entry.MDUpdateAction = levelEntry.MDUpdateAction;
		entry.MDEntryType = levelEntry.IsBid ? Mdp3::MDEntryTypeBook::Bid : Mdp3::MDEntryTypeBook::Offer;
		AppendTo(body, entry);
	}
	AppendTo(body, Sbe::GroupSize8Byte{Mdp3::MDIncrementalRefreshBook_NoOrderIDEntries::BlockLength, {}, 0});
	packet.Message(Mdp3::MDIncrementalRefreshBook::TemplateId, Mdp3::MDIncrementalRefreshBook::BlockLength, body);
	return packet;
}

// A full refresh of one instrument in a trading state (continuous unless said) as of one incremental packet: exactly these levels.
Packet VenueSnapshot(int32_t securityId, uint32_t lastMsgSeqNumProcessed, uint32_t rptSeq, const Levels& levels, Mdp3::SecurityTradingStatus securityTradingStatus = Mdp3::SecurityTradingStatus::ReadyToTrade)
{
	Mdp3::SnapshotFullRefresh snapshot{};
	snapshot.LastMsgSeqNumProcessed = lastMsgSeqNumProcessed;
	snapshot.TotNumReports = 1;
	snapshot.SecurityID = securityId;
	snapshot.RptSeq = rptSeq;
	snapshot.TransactTime = StartTime;
	snapshot.LastUpdateTime = StartTime;
	snapshot.MDSecurityTradingStatus = securityTradingStatus;
	snapshot.HighLimitPrice.Mantissa = INT64_MAX;
	snapshot.LowLimitPrice.Mantissa = INT64_MAX;
	snapshot.MaxPriceVariation.Mantissa = INT64_MAX;
	std::vector<uint8_t> body;
	AppendTo(body, snapshot);
	AppendTo(body, Sbe::GroupSize{Mdp3::SnapshotFullRefresh_NoMDEntries::BlockLength, static_cast<uint8_t>(levels.size())});
	for (const auto& [sidePrice, quantity] : levels)
	{
		Mdp3::SnapshotFullRefresh_NoMDEntries entry{};
		entry.MDEntryPx.Mantissa = sidePrice.second * 1'000'000'000LL;
		entry.MDEntrySize = quantity;
		entry.NumberOfOrders = 1;
		entry.MDPriceLevel = 1;
		entry.MDEntryType = sidePrice.first ? Mdp3::MDEntryType::Bid : Mdp3::MDEntryType::Offer;
		AppendTo(body, entry);
	}
	Packet packet(1, StartTime);
	packet.Message(Mdp3::SnapshotFullRefresh::TemplateId, Mdp3::SnapshotFullRefresh::BlockLength, body);
	return packet;
}

// Whether the server's book holds exactly the venue's levels.
bool SameBook(const Data::MarketByPrice64& server, const Mdp3::OrderBuiltBooks::VenueBook& venueBook)
{
	for (const auto& [serverSide, venueSide] : {std::pair{&server.Bids, &venueBook.Bids}, std::pair{&server.Asks, &venueBook.Asks}})
	{
		if (serverSide->Count() != venueSide->Count)
			return false;
		Data::SideByPrice64::Enumerator enumerator = serverSide->GetEnumerator();
		for (int32_t i = 0; enumerator.MoveNext(); ++i)
			if (enumerator.Current().Ticks != venueSide->Levels[i].Ticks || enumerator.Current().Quantity != venueSide->Levels[i].Quantity)
				return false;
	}
	return true;
}

// Whether two books hold exactly the same levels.
bool SameBook(const Data::MarketByPrice64& left, const Data::MarketByPrice64& right)
{
	for (const auto& [leftSide, rightSide] : {std::pair{&left.Bids, &right.Bids}, std::pair{&left.Asks, &right.Asks}})
	{
		if (leftSide->Count() != rightSide->Count())
			return false;
		Data::SideByPrice64::Enumerator leftEnumerator = leftSide->GetEnumerator();
		Data::SideByPrice64::Enumerator rightEnumerator = rightSide->GetEnumerator();
		while (leftEnumerator.MoveNext() && rightEnumerator.MoveNext())
			if (leftEnumerator.Current().Ticks != rightEnumerator.Current().Ticks || leftEnumerator.Current().Quantity != rightEnumerator.Current().Quantity)
				return false;
	}
	return true;
}

// The builder and the order-built books wired as the trading server wires them, with a server book per instrument and the model of CME's orders.
struct Harness
{
	Mdp3::BookBuilder Builder;
	Mdp3::OrderBuiltBooks OrderBuiltBooks;
	Data::MarketByPrice64 Servers[2];         // the server's book of instrument 0 (kept) and 1 (straight through)
	std::map<uint64_t, OrderEntry> Resting;   // every order CME rests on the kept instrument, those the live feed never named among them
	Levels VenueShown;                        // the kept instrument's venue levels as last sent
	uint32_t SequenceNumber = 0;
	uint32_t KeptRptSeq = 1;                  // each instrument's update number, from its venue snapshot's
	uint32_t OtherRptSeq = 1;
	Mdp3::SecurityTradingStatus KeptStatus = Mdp3::SecurityTradingStatus::ReadyToTrade;   // the kept instrument's state in its venue snapshot
	std::optional<int64_t> MergedAt;                                                        // the indicative price CME merges crossed orders at before the open
	Data::TradingStatus ServerStatuses[2] = {Data::TradingStatus::Unknown, Data::TradingStatus::Unknown};   // the status the server was last told, per instrument
	int32_t CrossedWithoutAuction = 0;                                                      // books the server took crossed or locked while not told of an auction or a halt

	Harness(const Harness&) = delete;
	Harness()
	{
		OrderBuiltBooks.Publish = [this](Data::MarketByPrice& marketByPrice, std::span<uint8_t> span)
		{
			const int32_t instrumentId = marketByPrice.TickHeader.InstrumentId;
			Capture::ApplyAsServer(Servers[instrumentId], marketByPrice, span);
			const bool crossed = !Servers[instrumentId].Bids.IsEmpty() && !Servers[instrumentId].Asks.IsEmpty() && Servers[instrumentId].Bids.BestTicks() >= Servers[instrumentId].Asks.BestTicks();
			CrossedWithoutAuction += crossed && !Data::TradingStatuses::IsAuction(ServerStatuses[instrumentId]) && ServerStatuses[instrumentId] != Data::TradingStatus::Halted ? 1 : 0;
		};
		OrderBuiltBooks.PublishTrade = [this](const Data::Trade& trade, std::span<const uint8_t> src) { Capture::ApplyTradeAsServer(Servers[trade.TickHeader.InstrumentId], trade, src); };
		OrderBuiltBooks.PublishGenericTick = [this](const Data::Tick& tick)
		{
			if (tick.TickHeader.GenericTickType == Data::GenericTickType::TradingStatus)
				ServerStatuses[tick.TickHeader.InstrumentId] = tick.As<Data::TradingStatusUpdate>().TradingStatus;
		};
		OrderBuiltBooks.ReadPublishedBook = [this](int32_t instrumentId) -> const Data::MarketByPrice64& { return Servers[instrumentId]; };
		OrderBuiltBooks.Attach(Builder);
		OrderBuiltBooks.Keep(0);
		Builder.Subscribe(KeptSecurityId, 0, 1.0, 1.0, VenueDepth, "", Mdp3::BookSource::Orders, /*orderSlots*/ 1024, /*orderOverflowCapacity*/ 64);
		Builder.Subscribe(OtherSecurityId, 1, 1.0, 1.0);
	}

	const Mdp3::OrderBuiltBooks::Book& Kept() const { return *OrderBuiltBooks.Find(0); }
	const Data::MarketByPrice64& Server() const { return Servers[0]; }

	// The venue's levels the model implies: each side's best VenueDepth prices, their orders summed; crossed orders before the open as CME merges
	// them at MergedAt, every bid at or above it summed there and every ask at or below it likewise (a side none of whose orders reach it as it is).
	Levels VenueLevels() const
	{
		std::map<int64_t, int32_t, std::greater<int64_t>> bids;
		std::map<int64_t, int32_t> asks;
		for (const auto& [orderId, order] : Resting)
			(order.IsBid ? bids[order.Price] : asks[order.Price]) += order.Quantity;
		if (MergedAt.has_value() && !bids.empty() && !asks.empty() && bids.begin()->first >= asks.begin()->first)
		{
			int32_t bidsMerged = 0;
			int32_t asksMerged = 0;
			for (auto level = bids.begin(); level != bids.end() && level->first >= *MergedAt; level = bids.erase(level))
				bidsMerged += level->second;
			for (auto level = asks.begin(); level != asks.end() && level->first <= *MergedAt; level = asks.erase(level))
				asksMerged += level->second;
			if (bidsMerged > 0)
				bids[*MergedAt] = bidsMerged;
			if (asksMerged > 0)
				asks[*MergedAt] = asksMerged;
		}
		Levels levels;
		int32_t shown = 0;
		for (auto level = bids.begin(); level != bids.end() && shown < VenueDepth; ++level, ++shown)
			levels[{true, level->first}] = level->second;
		shown = 0;
		for (auto level = asks.begin(); level != asks.end() && shown < VenueDepth; ++level, ++shown)
			levels[{false, level->first}] = level->second;
		return levels;
	}

	// Orders CME rests without the live feed naming them: resting before we joined, or missed.
	void Rest(const std::vector<OrderEntry>& orders)
	{
		for (const OrderEntry& order : orders)
			Resting[order.OrderId] = order;
	}

	// A quiet live packet, then both instruments' venue snapshots as of it: the kept one's levels from the model, the other's a bid and an ask.
	void SnapshotVenues()
	{
		Feed(Packet(++SequenceNumber, StartTime));
		VenueShown = VenueLevels();
		Builder.OnSnapshotPacket(std::span<const uint8_t>(VenueSnapshot(KeptSecurityId, SequenceNumber, KeptRptSeq, VenueShown, KeptStatus).Bytes), Tools::Timestamp(0));
		Builder.OnSnapshotPacket(std::span<const uint8_t>(VenueSnapshot(OtherSecurityId, SequenceNumber, OtherRptSeq, {{{true, 200}, 5}, {{false, 201}, 5}}).Bytes), Tools::Timestamp(0));
	}

	// One live packet of the kept instrument: the trades, the order changes (into the model), and the venue levels they change; then the batch ends.
	void Event(const std::vector<TradeEntry>& trades, const std::vector<OrderEntry>& orders, bool closes = true)
	{
		// Step 1: The orders into the model.
		for (const OrderEntry& order : orders)
		{
			if (order.MDUpdateAction == Mdp3::MDUpdateAction::Delete)
				Resting.erase(order.OrderId);
			else
				Resting[order.OrderId] = order;
		}

		// Step 2: The venue's change: a price gone, then a price new to its levels or changed; one shifted below its depth (its orders still rest, and the side is
		// full of better prices) goes without a message, as CME's does. The deletes go first so that every entry is valid in CME's positional book when it
		// applies: a new level in a full side pushes the bottom one off.
		const Levels levels = VenueLevels();
		std::vector<LevelEntry> changes;
		for (const auto& [sidePrice, quantity] : VenueShown)
		{
			if (levels.contains(sidePrice))
				continue;
			bool rests = false;
			for (const auto& [orderId, order] : Resting)
				rests |= order.IsBid == sidePrice.first && order.Price == sidePrice.second;
			int32_t better = 0;
			for (const auto& [levelSidePrice, levelQuantity] : levels)
				better += levelSidePrice.first == sidePrice.first && (sidePrice.first ? levelSidePrice.second > sidePrice.second : levelSidePrice.second < sidePrice.second);
			if (!rests || better < VenueDepth)
				changes.push_back({sidePrice.first, sidePrice.second, 0, Mdp3::MDUpdateAction::Delete});
		}
		for (const auto& [sidePrice, quantity] : levels)
		{
			const auto shown = VenueShown.find(sidePrice);
			if (shown == VenueShown.end())
				changes.push_back({sidePrice.first, sidePrice.second, quantity, Mdp3::MDUpdateAction::New});
			else if (shown->second != quantity)
				changes.push_back({sidePrice.first, sidePrice.second, quantity, Mdp3::MDUpdateAction::Change});
		}
		VenueShown = levels;
		Feed(LivePacket(++SequenceNumber, KeptSecurityId, KeptRptSeq, trades, orders, changes, closes));
	}

	// One live packet of the other instrument: one level's new state.
	void OtherEvent(const LevelEntry& level) { Feed(LivePacket(++SequenceNumber, OtherSecurityId, OtherRptSeq, {}, {}, {level}, true)); }

	// One live packet carrying the kept instrument's new trading status.
	void Announce(Mdp3::SecurityTradingStatus securityTradingStatus)
	{
		Mdp3::SecurityStatus status{};
		status.TransactTime = StartTime + (SequenceNumber + 1) * Second;
		status.SecurityID = KeptSecurityId;
		status.MatchEventIndicator.Value = EndOfEvent;
		status.SecurityTradingStatus = securityTradingStatus;
		std::vector<uint8_t> body;
		AppendTo(body, status);
		Packet packet(++SequenceNumber, status.TransactTime);
		packet.Message(Mdp3::SecurityStatus::TemplateId, Mdp3::SecurityStatus::BlockLength, body);
		Feed(packet);
	}

	// One live packet through the builder and the order-built books, its batch ended as the market-data thread ends it.
	void Feed(const Packet& packet)
	{
		Builder.OnPacket(std::span<const uint8_t>(packet.Bytes), Tools::Timestamp(0));
		Builder.EndBatch();
		OrderBuiltBooks.EndBatch(Builder);
	}

	// The kept instrument's order-book photo as of the last live packet: every order the model rests.
	void Photo()
	{
		Mdp3::SnapshotFullRefreshOrderBook photo{};
		photo.LastMsgSeqNumProcessed = SequenceNumber;
		photo.TotNumReports = 1;
		photo.SecurityID = KeptSecurityId;
		photo.NoChunks = 1;
		photo.CurrentChunk = 1;
		photo.TransactTime = StartTime + SequenceNumber * Second;
		std::vector<uint8_t> body;
		AppendTo(body, photo);
		AppendTo(body, Sbe::GroupSize{Mdp3::SnapshotFullRefreshOrderBook_NoMDEntries::BlockLength, static_cast<uint8_t>(Resting.size())});
		for (const auto& [orderId, order] : Resting)
		{
			Mdp3::SnapshotFullRefreshOrderBook_NoMDEntries entry{};
			entry.OrderID = orderId;
			entry.MDOrderPriority = orderId;
			entry.MDEntryPx.Mantissa = order.Price * 1'000'000'000LL;
			entry.MDDisplayQty = order.Quantity;
			entry.MDEntryType = order.IsBid ? Mdp3::MDEntryTypeBook::Bid : Mdp3::MDEntryTypeBook::Offer;
			AppendTo(body, entry);
		}
		Packet packet(1, StartTime);
		packet.Message(Mdp3::SnapshotFullRefreshOrderBook::TemplateId, Mdp3::SnapshotFullRefreshOrderBook::BlockLength, body);
		Builder.OnOrderBookSnapshotPacket(std::span<const uint8_t>(packet.Bytes), Tools::Timestamp(0));
	}

	// The orders resting before we joined, the venue's snapshots, a first packet the table follows from, its photo, and an agreeing close.
	void Start()
	{
		Rest({{2, true, 100, 5}, {3, true, 99, 5}, {8, true, 98, 5}, {9, true, 36, 4}, {4, false, 101, 5}, {5, false, 102, 5}, {7, false, 103, 5}});
		SnapshotVenues();
		Event({}, {{1, true, 97, 3}});
		Photo();
		Event({}, {{10, true, 100, 1}});
	}
};

} // namespace

int main()
{
	using Mdp3::MDUpdateAction;
	using Mdp3::AggressorSide;
	Harness harness;

	std::cout << "1. the server shows the venue's book until the orders are seeded and agree at an event close, then the order-built book whole; another instrument goes straight through\n";
	harness.Rest({{2, true, 100, 5}, {3, true, 99, 5}, {8, true, 98, 5}, {9, true, 36, 4}, {4, false, 101, 5}, {5, false, 102, 5}, {7, false, 103, 5}});
	harness.SnapshotVenues();
	Check("the venue's two levels a side on the server", harness.Server().Bids.Count() == 2 && harness.Server().Asks.Count() == 2 && harness.Server().Bids.GetQuantity(100) == 5);
	harness.Event({}, {{1, true, 97, 3}});
	Check("an order below the venue's depth: still the venue's book, the orders not yet whole", SameBook(harness.Server(), harness.Kept().VenueBook) && !harness.Kept().ShowsOrders && harness.Builder.UnseededCount() == 1);
	harness.Photo();
	Check("seeded, still the venue's book until a close agrees", harness.Kept().Seeded && !harness.Kept().ShowsOrders && SameBook(harness.Server(), harness.Kept().VenueBook));
	harness.Event({}, {{10, true, 100, 1}});
	Check("the close agrees: the server shows the order-built book", harness.OrderBuiltBooks.Switches == 1 && harness.Kept().ShowsOrders && SameBook(harness.Server(), harness.Kept().OrderBook));
	Check("deeper than the venue: 98 and 97 shown, 36 beyond the 64-tick window", harness.Server().Bids.GetQuantity(100) == 6 && harness.Server().Bids.GetQuantity(98) == 5 && harness.Server().Bids.GetQuantity(97) == 3 && harness.Server().Bids.GetQuantity(36) == 0
	                                                                               && harness.Server().Asks.GetQuantity(103) == 5);
	harness.OtherEvent({true, 200, 7, MDUpdateAction::Change});
	Check("the other instrument straight through", harness.OrderBuiltBooks.Find(1) == nullptr && harness.Servers[1].Bids.GetQuantity(200) == 7 && harness.Servers[1].Asks.GetQuantity(201) == 5);

	std::cout << "2. the server's copy stays the order-built book: a trade takes its lots at once, the close restates an implied fill, a real fill moves it, and a level the window reaches again is refilled\n";
	harness.Event({{100, 2, AggressorSide::Sell}}, {}, /*closes*/ false);
	Check("a seller's 2 at 100 filled by an implied order: the server takes them at once", harness.Server().Bids.GetQuantity(100) == 4 && harness.Kept().OrderBook.Bids.GetQuantity(100) == 6);
	harness.Event({}, {});
	Check("the close restates 100 from the orders, which never moved", harness.Server().Bids.GetQuantity(100) == 6 && SameBook(harness.Server(), harness.Kept().OrderBook));
	harness.Event({{101, 5, AggressorSide::Buy}}, {{4, false, 101, 0, MDUpdateAction::Delete}});
	Check("a buyer takes the 5 at 101: gone from the server, 102 best, 103 kept", SameBook(harness.Server(), harness.Kept().OrderBook) && harness.Server().Asks.BestTicks() == 102 && harness.Server().Asks.GetQuantity(101) == 0 && harness.Server().Asks.GetQuantity(103) == 5);
	harness.Event({}, {{2, true, 100, 0, MDUpdateAction::Delete}, {10, true, 100, 0, MDUpdateAction::Delete}, {3, true, 99, 0, MDUpdateAction::Delete}});
	Check("100 and 99 cancelled: the window reaches 36 again and the server has it", harness.Server().Bids.BestTicks() == 98 && harness.Server().Bids.GetQuantity(36) == 4 && SameBook(harness.Server(), harness.Kept().OrderBook));
	Check("no disagreement, no restart, nothing sent whole", harness.OrderBuiltBooks.Disagreements == 0 && harness.OrderBuiltBooks.Restarts == 0 && harness.OrderBuiltBooks.WholeBooks == 0);

	std::cout << "3. a close that disagrees with the venue puts the venue's book back and starts the orders over; the next photo and an agreeing close switch again\n";
	harness.Rest({{11, true, 98, 4}});
	harness.Event({}, {{12, false, 120, 1}});
	Check("an order the live feed never named: 98 at 9 on the venue, 5 from the orders: the venue's book back", harness.OrderBuiltBooks.Disagreements == 1 && !harness.Kept().ShowsOrders && SameBook(harness.Server(), harness.Kept().VenueBook)
	                                                                                                              && harness.Server().Bids.GetQuantity(98) == 9 && harness.Server().Bids.GetQuantity(36) == 0);
	Check("the channel's orders start over: the instrument awaits its photo", harness.OrderBuiltBooks.Restarts == 1 && harness.Builder.OrderRestarts == 1 && harness.Builder.UnseededCount() == 1 && !harness.Kept().Seeded);
	harness.Event({}, {{13, false, 121, 1}});
	harness.Photo();
	harness.Event({}, {{14, true, 97, 1}});
	Check("the photo has the missed order, the close agrees: the order-built book again", harness.OrderBuiltBooks.Switches == 2 && harness.Kept().ShowsOrders && SameBook(harness.Server(), harness.Kept().OrderBook) && harness.Server().Bids.GetQuantity(98) == 9
	                                                                                       && harness.Server().Bids.GetQuantity(36) == 4);

	std::cout << "4. the third disagreement leaves the instrument on the venue's book for good\n";
	for (uint64_t missed = 2; missed <= 3; ++missed)
	{
		harness.Rest({{20 + missed, true, 98, 1}});
		harness.Event({}, {{30 + missed, false, 120 + static_cast<int64_t>(missed), 1}});
		harness.Event({}, {{40 + missed, false, 130 + static_cast<int64_t>(missed), 1}});
		harness.Photo();
		harness.Event({}, {{50 + missed, true, 97, 1}});
	}
	Check("three disagreements: pinned once, on the venue's book", harness.OrderBuiltBooks.Disagreements == 3 && harness.OrderBuiltBooks.Pins == 1 && harness.Kept().Pinned && !harness.Kept().ShowsOrders);
	Check("seeded again and agreeing, it still shows the venue's book", harness.OrderBuiltBooks.Switches == 3 && harness.Kept().Seeded && SameBook(harness.Server(), harness.Kept().VenueBook) && harness.Server().Bids.GetQuantity(36) == 0);

	std::cout << "5. a packet gap while the order-built book shows puts the venue's book back and awaits a photo\n";
	Harness gapHarness;
	gapHarness.Start();
	Check("showing the order-built book", gapHarness.Kept().ShowsOrders && SameBook(gapHarness.Server(), gapHarness.Kept().OrderBook));
	++gapHarness.SequenceNumber;
	gapHarness.Event({}, {{60, true, 97, 1}});
	Check("the gap: the venue's book back, the orders void until a photo", !gapHarness.Kept().ShowsOrders && !gapHarness.Kept().Seeded && gapHarness.Builder.UnseededCount() == 1 && SameBook(gapHarness.Server(), gapHarness.Kept().VenueBook)
	                                                                       && gapHarness.Server().Bids.GetQuantity(97) == 0);

	std::cout << "6. a ladder of resting asks 40,000 ticks above the market, more prices than the outliers hold, beyond the library's 65,536-tick span (NQ's on 2026-12-07): the book takes every rung\n";
	Harness ladderHarness;
	std::vector<OrderEntry> ladder;
	for (int64_t rung = 0; rung < 70; ++rung)
		ladder.push_back({static_cast<uint64_t>(1000 + rung), false, 40'101 + 41 * rung, 1});
	ladderHarness.Rest(ladder);
	ladderHarness.Start();
	Check("seeded and shown, no disagreement", ladderHarness.Kept().ShowsOrders && ladderHarness.OrderBuiltBooks.Disagreements == 0 && SameBook(ladderHarness.Server(), ladderHarness.Kept().OrderBook));
	bool everyRung = ladderHarness.Kept().FromOrders.IsValid();
	for (int64_t rung = 0; rung < 70; ++rung)
		everyRung = everyRung && ladderHarness.Kept().FromOrders.GetQuantity(Data::Side::Sell, static_cast<int32_t>(40'101 + 41 * rung)) == 1;
	Check("every rung in full depth", everyRung);

	std::cout << "7. crossed orders in an auction the server was told of: the venue shows them merged at the indicative price, and the server shows the crossed orders with no disagreement and the orders kept, also when the indicative price lies beyond every bid and only the asks merge\n";
	Harness preOpenHarness;
	preOpenHarness.KeptStatus = Mdp3::SecurityTradingStatus::PreOpen;
	preOpenHarness.MergedAt = 101;
	preOpenHarness.Start();
	Check("before the open, the server told PreOpen and showing the order-built book", preOpenHarness.Kept().ShowsOrders && preOpenHarness.OrderBuiltBooks.Switches == 1 && preOpenHarness.ServerStatuses[0] == Data::TradingStatus::PreOpen);
	preOpenHarness.Event({}, {{70, true, 102, 3}});
	Check("a bid of 3 at 102 crosses the ask at 101: the venue locks both sides at 101, the server shows the crossed orders", preOpenHarness.Kept().ShowsOrders && SameBook(preOpenHarness.Server(), preOpenHarness.Kept().OrderBook)
	                                                                                                                          && preOpenHarness.Server().Bids.GetQuantity(102) == 3 && preOpenHarness.Server().Asks.GetQuantity(101) == 5
	                                                                                                                          && preOpenHarness.Kept().VenueBook.Bids.GetQuantity(101) == 3 && preOpenHarness.Kept().VenueBook.Asks.GetQuantity(101) == 5);
	Check("no disagreement, no restart, the orders kept", preOpenHarness.OrderBuiltBooks.PreOpenMerges == 1 && preOpenHarness.OrderBuiltBooks.MergesWhileOpen == 0 && preOpenHarness.OrderBuiltBooks.Disagreements == 0
	                                                      && preOpenHarness.OrderBuiltBooks.Restarts == 0 && preOpenHarness.Kept().Seeded);
	preOpenHarness.Event({}, {{70, true, 102, 0, MDUpdateAction::Delete}});
	Check("the bid cancelled, the orders uncross and agree: still the order-built book", preOpenHarness.Kept().ShowsOrders && preOpenHarness.OrderBuiltBooks.Switches == 1 && SameBook(preOpenHarness.Server(), preOpenHarness.Kept().OrderBook)
	                                                                                     && preOpenHarness.Server().Bids.BestTicks() == 100 && preOpenHarness.Server().Bids.GetQuantity(98) == 5 && preOpenHarness.OrderBuiltBooks.Disagreements == 0);
	preOpenHarness.MergedAt = 103;
	preOpenHarness.Event({}, {{71, true, 101, 2}});
	Check("a bid of 2 locks at 101 with CME's indicative price 103, beyond every bid: the venue merges the asks at 103 and leaves the bids, the server shows the locked orders",
	      preOpenHarness.Kept().ShowsOrders && SameBook(preOpenHarness.Server(), preOpenHarness.Kept().OrderBook) && preOpenHarness.Server().Bids.GetQuantity(101) == 2 && preOpenHarness.Server().Asks.BestTicks() == 101
	          && preOpenHarness.Kept().VenueBook.Asks.Levels[0].Ticks == 103 && preOpenHarness.Kept().VenueBook.Asks.Levels[0].Quantity == 15);
	Check("no disagreement, no restart, the orders kept", preOpenHarness.OrderBuiltBooks.PreOpenMerges == 2 && preOpenHarness.OrderBuiltBooks.Disagreements == 0 && preOpenHarness.OrderBuiltBooks.Restarts == 0 && preOpenHarness.Kept().Seeded);
	preOpenHarness.Event({}, {{71, true, 101, 0, MDUpdateAction::Delete}});
	Check("the bid cancelled: still the order-built book", preOpenHarness.Kept().ShowsOrders && preOpenHarness.OrderBuiltBooks.Switches == 1 && SameBook(preOpenHarness.Server(), preOpenHarness.Kept().OrderBook) && preOpenHarness.OrderBuiltBooks.Disagreements == 0);
	Check("the server took a crossed book only after it was told Auction", preOpenHarness.CrossedWithoutAuction == 0);

	std::cout << "8. crossed orders the venue merges after the server was told Open: the server shows the venue's merge, never a crossed book under Open, the orders kept; the order-built book returns once they uncross; a book crossed partway through an event under Open waits for the close\n";
	Harness openHarness;
	openHarness.KeptStatus = Mdp3::SecurityTradingStatus::PreOpen;
	openHarness.MergedAt = 103;
	openHarness.Start();
	openHarness.Announce(Mdp3::SecurityTradingStatus::ReadyToTrade);
	Check("the server told Open, still the order-built book", openHarness.ServerStatuses[0] == Data::TradingStatus::Open && openHarness.Kept().ShowsOrders);
	openHarness.Event({}, {{72, true, 101, 2}});
	Check("a bid of 2 locks at 101 and the venue merges the asks at 103: the server shows the venue's book", !openHarness.Kept().ShowsOrders && SameBook(openHarness.Server(), openHarness.Kept().VenueBook)
	                                                                                                          && openHarness.Server().Bids.GetQuantity(101) == 2 && openHarness.Server().Asks.BestTicks() == 103);
	Check("no disagreement, no restart, the orders kept", openHarness.OrderBuiltBooks.PreOpenMerges == 1 && openHarness.OrderBuiltBooks.MergesWhileOpen == 1 && openHarness.OrderBuiltBooks.Disagreements == 0
	                                                      && openHarness.OrderBuiltBooks.Restarts == 0 && openHarness.Kept().Seeded && openHarness.Kept().FromOrders.GetQuantity(Data::Side::Buy, 101) == 2);
	openHarness.Event({}, {{72, true, 101, 0, MDUpdateAction::Delete}});
	Check("the bid cancelled, the orders uncross and agree: the order-built book again", openHarness.Kept().ShowsOrders && openHarness.OrderBuiltBooks.Switches == 2 && SameBook(openHarness.Server(), openHarness.Kept().OrderBook));
	openHarness.Event({}, {{73, true, 102, 3}}, /*closes*/ false);
	Check("a bid of 3 at 102 crosses partway through an event: its writes wait, the server's best bid still 100", openHarness.Kept().ShowsOrders && openHarness.Server().Bids.BestTicks() == 100 && openHarness.Kept().OrderBook.Bids.BestTicks() == 102);
	openHarness.Event({}, {{73, true, 102, 0, MDUpdateAction::Delete}});
	Check("the event closes uncrossed: the server takes its writes, the order-built book", openHarness.Kept().ShowsOrders && SameBook(openHarness.Server(), openHarness.Kept().OrderBook) && openHarness.OrderBuiltBooks.Disagreements == 0);
	Check("the server never took a crossed book under Open", openHarness.CrossedWithoutAuction == 0 && harness.CrossedWithoutAuction == 0);

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
