// The book builder's trades on hand-built packets, offline, wired to books as the trading server wires
// them: the trade's lots come off the book as soon as the trade is published, ahead of the book message.
//   1. a buyer sweeping two ask levels is one trade with two levels, and the book moves before the book message arrives
//   2. a trade the book message does not restate (an implied fill) leaves the outright level as it was
//   3. a busted trade publishes nothing, moves nothing, and still consumes its update number
//   4. one summary naming two instruments is two trades, and a price named twice is one level
//   5. the book message's own state wins over the trade's reduction (an iceberg refilling)
//
//   BookTradeTests

#include "BookBuilder.hpp"
#include "ReplayBook.hpp"
#include "SyntheticPacket.hpp"

#include <cstdint>
#include <iostream>
#include <string>
#include <vector>

namespace
{

using Capture::AppendTo;
using Capture::Packet;

constexpr int32_t FirstSecurityId = 42;
constexpr int32_t SecondSecurityId = 43;
constexpr uint64_t Second = 1'000'000'000ULL;
constexpr uint64_t StartTime = 1'794'000'000ULL * Second;
constexpr uint8_t LastTradeMessage = 0x01;
constexpr uint8_t EndOfEvent = 0x80;
int g_failures = 0;

// Report one condition; a false one fails the run.
void Check(const std::string& what, bool held)
{
	std::cout << (held ? "  ok:   " : "  FAIL: ") << what << "\n";
	if (!held)
		++g_failures;
}

// One trade summary entry at a whole-point price.
struct TradeEntry
{
	int32_t SecurityId;
	uint32_t RptSeq;
	int64_t Price;
	int32_t Quantity;
	Mdp3::AggressorSide AggressorSide;
	Mdp3::MDUpdateAction MDUpdateAction = Mdp3::MDUpdateAction::New;
};

// One book level entry at a whole-point price.
struct BookEntry
{
	int32_t SecurityId;
	uint32_t RptSeq;
	Mdp3::MDEntryTypeBook Side;
	int64_t Price;
	int32_t Quantity;
	Mdp3::MDUpdateAction MDUpdateAction;
};

// A trade summary in its own packet, as CME sends one: its entries and no order detail.
Packet TradeSummary(uint32_t sequenceNumber, uint64_t transactTime, uint8_t matchEventIndicator, const std::vector<TradeEntry>& entries)
{
	Mdp3::MDIncrementalRefreshTradeSummary summary{};
	summary.TransactTime = transactTime;
	summary.MatchEventIndicator.Value = matchEventIndicator;
	std::vector<uint8_t> body;
	AppendTo(body, summary);
	AppendTo(body, Sbe::GroupSize{Mdp3::MDIncrementalRefreshTradeSummary_NoMDEntries::BlockLength, static_cast<uint8_t>(entries.size())});
	for (const TradeEntry& tradeEntry : entries)
	{
		Mdp3::MDIncrementalRefreshTradeSummary_NoMDEntries entry{};
		entry.MDEntryPx.Mantissa = tradeEntry.Price * 1'000'000'000LL;
		entry.MDEntrySize = tradeEntry.Quantity;
		entry.SecurityID = tradeEntry.SecurityId;
		entry.RptSeq = tradeEntry.RptSeq;
		entry.NumberOfOrders = 1;
		entry.AggressorSide = tradeEntry.AggressorSide;
		entry.MDUpdateAction = tradeEntry.MDUpdateAction;
		AppendTo(body, entry);
	}
	AppendTo(body, Sbe::GroupSize8Byte{Mdp3::MDIncrementalRefreshTradeSummary_NoOrderIDEntries::BlockLength, {}, 0});
	Packet packet(sequenceNumber, transactTime);
	packet.Message(Mdp3::MDIncrementalRefreshTradeSummary::TemplateId, Mdp3::MDIncrementalRefreshTradeSummary::BlockLength, body);
	return packet;
}

// A book message in its own packet, closing its event.
Packet Book(uint32_t sequenceNumber, uint64_t transactTime, const std::vector<BookEntry>& entries)
{
	Mdp3::MDIncrementalRefreshBook book{};
	book.TransactTime = transactTime;
	book.MatchEventIndicator.Value = EndOfEvent;
	std::vector<uint8_t> body;
	AppendTo(body, book);
	AppendTo(body, Sbe::GroupSize{Mdp3::MDIncrementalRefreshBook_NoMDEntries::BlockLength, static_cast<uint8_t>(entries.size())});
	for (const BookEntry& bookEntry : entries)
	{
		Mdp3::MDIncrementalRefreshBook_NoMDEntries entry{};
		entry.MDEntryPx.Mantissa = bookEntry.Price * 1'000'000'000LL;
		entry.MDEntrySize = bookEntry.Quantity;
		entry.SecurityID = bookEntry.SecurityId;
		entry.RptSeq = bookEntry.RptSeq;
		entry.NumberOfOrders = 1;
		entry.MDPriceLevel = 1;
		entry.MDUpdateAction = bookEntry.MDUpdateAction;
		entry.MDEntryType = bookEntry.Side;
		AppendTo(body, entry);
	}
	AppendTo(body, Sbe::GroupSize8Byte{Mdp3::MDIncrementalRefreshBook_NoOrderIDEntries::BlockLength, {}, 0});
	Packet packet(sequenceNumber, transactTime);
	packet.Message(Mdp3::MDIncrementalRefreshBook::TemplateId, Mdp3::MDIncrementalRefreshBook::BlockLength, body);
	return packet;
}

// A full refresh of one instrument in continuous trading: its bids and asks, five lots each.
Packet Snapshot(int32_t securityId, uint32_t rptSeq, const std::vector<int64_t>& bids, const std::vector<int64_t>& asks)
{
	Mdp3::SnapshotFullRefresh snapshot{};
	snapshot.TotNumReports = 1;
	snapshot.SecurityID = securityId;
	snapshot.RptSeq = rptSeq;
	snapshot.TransactTime = StartTime;
	snapshot.LastUpdateTime = StartTime;
	snapshot.MDSecurityTradingStatus = Mdp3::SecurityTradingStatus::ReadyToTrade;
	snapshot.HighLimitPrice.Mantissa = INT64_MAX;
	snapshot.LowLimitPrice.Mantissa = INT64_MAX;
	snapshot.MaxPriceVariation.Mantissa = INT64_MAX;
	std::vector<uint8_t> body;
	AppendTo(body, snapshot);
	AppendTo(body, Sbe::GroupSize{Mdp3::SnapshotFullRefresh_NoMDEntries::BlockLength, static_cast<uint8_t>(bids.size() + asks.size())});
	for (const auto& [type, prices] : {std::pair{Mdp3::MDEntryType::Bid, bids}, std::pair{Mdp3::MDEntryType::Offer, asks}})
		for (const int64_t price : prices)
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

// One published trade, copied out of the builder's buffer.
struct PublishedTrade
{
	int32_t InstrumentId;
	int8_t Direction;
	std::vector<Data::Level> Levels;
};

} // namespace

int main()
{
	// Step 1: Two instruments, each wired to its own book as the trading server wires it (the trade wiring included), every trade recorded.
	Data::MarketByPrice64 firstBook;
	Data::MarketByPrice64 secondBook;
	Mdp3::BookBuilder builder;
	Capture::WireReplayBook(builder, firstBook);
	Data::MarketByPrice64* books[] = {&firstBook, &secondBook};
	builder.ReadSide = [&books](int32_t instrumentId, bool isBid, Data::Level* levels, int32_t capacity)
	{
		const Data::SideByPrice64& side = isBid ? books[instrumentId]->Bids : books[instrumentId]->Asks;
		int32_t count = 0;
		Data::SideByPrice64::Enumerator enumerator = side.GetEnumerator();
		while (count < capacity && enumerator.MoveNext())
			levels[count++] = enumerator.Current();
		return count;
	};
	builder.Queue.ReadLevelQuantity = [&books](int32_t instrumentId, bool isBid, int32_t ticks) { return isBid ? books[instrumentId]->Bids.GetQuantity(ticks) : books[instrumentId]->Asks.GetQuantity(ticks); };
	builder.OnMarketByPrice = [&books](Data::MarketByPrice& tick, std::span<uint8_t> span) { books[tick.TickHeader.InstrumentId]->TrySet(span); };
	std::vector<PublishedTrade> trades;
	builder.OnTrade = [&books, &trades](const Data::Trade& trade, std::span<const uint8_t> src)
	{
		trades.push_back(PublishedTrade{trade.TickHeader.InstrumentId, trade.Direction, std::vector<Data::Level>(trade.LevelsAsSpan(src).begin(), trade.LevelsAsSpan(src).end())});
		alignas(Data::MarketByPrice) uint8_t deltaBuffer[Data::Trade::s_maxSizeOfDelta];
		books[trade.TickHeader.InstrumentId]->OnTrade(trade, src, std::span<uint8_t>(deltaBuffer, static_cast<size_t>(trade.SizeOfDelta())));
	};
	builder.Subscribe(FirstSecurityId, /*instrumentId*/ 0, /*tickSize*/ 1.0, /*displayFactor*/ 1.0);
	builder.Subscribe(SecondSecurityId, /*instrumentId*/ 1, /*tickSize*/ 1.0, /*displayFactor*/ 1.0);
	const auto feed = [&builder](const Packet& packet) { builder.OnPacket(std::span<const uint8_t>(packet.Bytes), Tools::Timestamp(0)); builder.EndBatch(); };
	builder.OnSnapshotPacket(std::span<const uint8_t>(Snapshot(FirstSecurityId, 1, {100, 99}, {101, 102, 103}).Bytes), Tools::Timestamp(0));
	builder.OnSnapshotPacket(std::span<const uint8_t>(Snapshot(SecondSecurityId, 1, {200}, {201}).Bytes), Tools::Timestamp(0));
	Check("both books synced", builder.StaleCount() == 0);
	using Side = Mdp3::MDEntryTypeBook;
	using Action = Mdp3::MDUpdateAction;

	// Step 2: A buyer sweeps 5 at 101 and 3 at 102; the trade comes in its own packet, the book message in the next.
	std::cout << "1. a two-level sweep\n";
	feed(TradeSummary(1, StartTime + Second, LastTradeMessage, {{FirstSecurityId, 2, 101, 5, Mdp3::AggressorSide::Buy}, {FirstSecurityId, 3, 102, 3, Mdp3::AggressorSide::Buy}}));
	Check("one trade, a buyer, two levels", trades.size() == 1 && trades[0].InstrumentId == 0 && trades[0].Direction == 1 && trades[0].Levels.size() == 2);
	Check("its levels are 5 at 101 and 3 at 102", trades.size() == 1 && trades[0].Levels.size() == 2 && trades[0].Levels[0].Ticks == 101 && trades[0].Levels[0].Quantity == 5 && trades[0].Levels[1].Ticks == 102 && trades[0].Levels[1].Quantity == 3);
	Check("the book moved before its book message: 101 gone, 102 at 2", firstBook.Asks.GetQuantity(101) == 0 && firstBook.Asks.GetQuantity(102) == 2);
	feed(Book(2, StartTime + Second, {{FirstSecurityId, 4, Side::Offer, 101, 0, Action::Delete}, {FirstSecurityId, 5, Side::Offer, 102, 2, Action::Change}}));
	Check("after the book message: 101 gone, 102 at 2, 103 at 5", firstBook.Asks.GetQuantity(101) == 0 && firstBook.Asks.GetQuantity(102) == 2 && firstBook.Asks.GetQuantity(103) == 5);

	// Step 3: A seller's 4 at 100 filled by an implied order: the event closes with no outright change at 100.
	std::cout << "2. an implied fill the book message does not restate\n";
	feed(TradeSummary(3, StartTime + 2 * Second, LastTradeMessage | EndOfEvent, {{FirstSecurityId, 6, 100, 4, Mdp3::AggressorSide::Sell}}));
	Check("one more trade, a seller", trades.size() == 2 && trades[1].Direction == -1);
	Check("the outright bid at 100 keeps its 5", firstBook.Bids.GetQuantity(100) == 5);

	// Step 4: A busted trade at 102, then the next book change, numbered after it.
	std::cout << "3. a busted trade\n";
	feed(TradeSummary(4, StartTime + 3 * Second, LastTradeMessage | EndOfEvent, {{FirstSecurityId, 7, 102, 2, Mdp3::AggressorSide::Buy, Action::Delete}}));
	Check("no trade published", trades.size() == 2);
	Check("the ask at 102 keeps its 2", firstBook.Asks.GetQuantity(102) == 2);
	feed(Book(5, StartTime + 4 * Second, {{FirstSecurityId, 8, Side::Bid, 99, 6, Action::Change}}));
	Check("its update number was consumed: the next change applies, no resync", firstBook.Bids.GetQuantity(99) == 6 && builder.GapResyncs == 0 && builder.StaleCount() == 0);

	// Step 5: One summary: a buyer takes 102 twice in the first instrument, a seller hits 200 in the second.
	std::cout << "4. two instruments in one summary, one price named twice\n";
	feed(TradeSummary(6, StartTime + 5 * Second, LastTradeMessage, {{FirstSecurityId, 9, 102, 1, Mdp3::AggressorSide::Buy}, {FirstSecurityId, 10, 102, 1, Mdp3::AggressorSide::Buy}, {SecondSecurityId, 2, 200, 2, Mdp3::AggressorSide::Sell}}));
	Check("two more trades", trades.size() == 4);
	Check("the first: instrument 0, a buyer, one level of 2 at 102", trades.size() == 4 && trades[2].InstrumentId == 0 && trades[2].Direction == 1 && trades[2].Levels.size() == 1 && trades[2].Levels[0].Ticks == 102 && trades[2].Levels[0].Quantity == 2);
	Check("the second: instrument 1, a seller, 2 at 200", trades.size() == 4 && trades[3].InstrumentId == 1 && trades[3].Direction == -1 && trades[3].Levels.size() == 1 && trades[3].Levels[0].Ticks == 200 && trades[3].Levels[0].Quantity == 2);
	feed(Book(7, StartTime + 5 * Second, {{FirstSecurityId, 11, Side::Offer, 102, 0, Action::Delete}, {SecondSecurityId, 3, Side::Bid, 200, 3, Action::Change}}));
	Check("both books as the venue says: 102 gone, 200 at 3", firstBook.Asks.GetQuantity(102) == 0 && secondBook.Bids.GetQuantity(200) == 3);

	// Step 6: A buyer takes all 5 at 103 and an iceberg shows 4 more: the book message's state wins.
	std::cout << "5. the book message's state wins\n";
	feed(TradeSummary(8, StartTime + 6 * Second, LastTradeMessage, {{FirstSecurityId, 12, 103, 5, Mdp3::AggressorSide::Buy}}));
	Check("the trade took 103 off the book", firstBook.Asks.GetQuantity(103) == 0);
	feed(Book(9, StartTime + 6 * Second, {{FirstSecurityId, 13, Side::Offer, 103, 4, Action::Change}}));
	Check("103 shows the refill of 4", firstBook.Asks.GetQuantity(103) == 4);
	Check("no resyncs of any kind", builder.GapResyncs == 0 && builder.OverflowResyncs == 0 && builder.CrossedResyncs == 0 && builder.PacketGaps == 0 && builder.StaleCount() == 0);

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
