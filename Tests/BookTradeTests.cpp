// The book builder's trades and the venue's depth on hand-built packets, offline, wired to books as the trading server
// wires them: the trade's lots come off the book as soon as the trade is published, ahead of the book message.
//   1. a buyer sweeping two ask levels is one trade with two levels, and the book moves before the book message arrives
//   2. a trade the book message does not restate (an implied fill) leaves the outright level as it was
//   3. a busted trade publishes nothing, moves nothing, and still consumes its update number
//   4. one summary naming two instruments is two trades, and a price named twice is one level
//   5. the book message's own state wins over the trade's reduction (an iceberg refilling)
//   6. a book change whose event closes in the next packet publishes at once, and the empty closing message adds nothing
//   7. a book crossed while its event is still open waits for the close, which uncrosses it
//   8. a snapshot photo older than a trade the book already took still rebuilds the book: the owner refuses anything stamped older
//   9. a new level in a full side pushes the bottom one off at once, as CME's positional book does, even when the same event then deletes another
//  10. a level and a trade at a price too far from zero for a 32-bit tick count are left out, their update numbers consumed
//
//   BookTradeTests

#include "BookBuilder.hpp"
#include "OrderBuiltBooks.hpp"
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
constexpr int32_t ThirdSecurityId = 44;   // three levels deep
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

// A book message in its own packet, closing its event unless told otherwise.
Packet Book(uint32_t sequenceNumber, uint64_t transactTime, const std::vector<BookEntry>& entries, uint8_t matchEventIndicator = EndOfEvent)
{
	Mdp3::MDIncrementalRefreshBook book{};
	book.TransactTime = transactTime;
	book.MatchEventIndicator.Value = matchEventIndicator;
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

// A full refresh of one instrument in continuous trading as of one incremental packet: its bids and asks, five lots each.
Packet Snapshot(int32_t securityId, uint32_t lastMsgSeqNumProcessed, uint32_t rptSeq, const std::vector<int64_t>& bids, const std::vector<int64_t>& asks)
{
	Mdp3::SnapshotFullRefresh snapshot{};
	snapshot.LastMsgSeqNumProcessed = lastMsgSeqNumProcessed;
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
	Data::AggressorSide AggressorSide;
	std::vector<Data::Level> Levels;
};

} // namespace

int main()
{
	// Step 1: Two instruments, each wired to its own book as the trading server wires it (the trade wiring included), every trade recorded.
	Data::MarketByPrice64 firstBook;
	Data::MarketByPrice64 secondBook;
	Data::MarketByPrice64 thirdBook;
	Mdp3::BookBuilder builder;
	Mdp3::OrderBuiltBooks orderBuiltBooks;
	Data::MarketByPrice64* books[] = {&firstBook, &secondBook, &thirdBook};
	int32_t ticks = 0;
	orderBuiltBooks.Publish = [&books, &ticks](Data::MarketByPrice& tick, std::span<uint8_t> span)
	{
		++ticks;
		books[tick.TickHeader.InstrumentId]->TrySet(span);
	};
	std::vector<PublishedTrade> trades;
	orderBuiltBooks.PublishTrade = [&books, &trades](const Data::Trade& trade, std::span<const uint8_t> src)
	{
		trades.push_back(PublishedTrade{trade.TickHeader.InstrumentId, trade.AggressorSide, std::vector<Data::Level>(trade.LevelsAsSpan(src).begin(), trade.LevelsAsSpan(src).end())});
		alignas(Data::MarketByPrice) uint8_t deltaBuffer[Data::Trade::s_maxSizeOfDelta];
		books[trade.TickHeader.InstrumentId]->OnTrade(trade, src, std::span<uint8_t>(deltaBuffer, static_cast<size_t>(trade.SizeOfDelta())));
	};
	orderBuiltBooks.ReadPublishedBook = [&books](int32_t instrumentId) -> const Data::MarketByPrice64& { return *books[instrumentId]; };
	orderBuiltBooks.Attach(builder);
	builder.Subscribe(FirstSecurityId, /*instrumentId*/ 0, /*tickSize*/ 1.0, /*displayFactor*/ 1.0);
	builder.Subscribe(SecondSecurityId, /*instrumentId*/ 1, /*tickSize*/ 1.0, /*displayFactor*/ 1.0);
	builder.Subscribe(ThirdSecurityId, /*instrumentId*/ 2, /*tickSize*/ 1.0, /*displayFactor*/ 1.0, /*marketDepth*/ 3);
	const auto feed = [&builder](const Packet& packet) { builder.OnPacket(std::span<const uint8_t>(packet.Bytes), Tools::Timestamp(0)); builder.EndBatch(); };
	feed(Packet(1, StartTime));   // a quiet first packet: the photos are taken from it on
	builder.OnSnapshotPacket(std::span<const uint8_t>(Snapshot(FirstSecurityId, /*lastMsgSeqNumProcessed*/ 1, 1, {100, 99}, {101, 102, 103}).Bytes), Tools::Timestamp(0));
	builder.OnSnapshotPacket(std::span<const uint8_t>(Snapshot(SecondSecurityId, /*lastMsgSeqNumProcessed*/ 1, 1, {200}, {201}).Bytes), Tools::Timestamp(0));
	builder.OnSnapshotPacket(std::span<const uint8_t>(Snapshot(ThirdSecurityId, /*lastMsgSeqNumProcessed*/ 1, 1, {299}, {301, 302, 303}).Bytes), Tools::Timestamp(0));
	Check("every book synced", builder.StaleCount() == 0);
	using Side = Mdp3::MDEntryTypeBook;
	using Action = Mdp3::MDUpdateAction;

	// Step 2: A buyer sweeps 5 at 101 and 3 at 102; the trade comes in its own packet, the book message in the next.
	std::cout << "1. a two-level sweep\n";
	feed(TradeSummary(2, StartTime + Second, LastTradeMessage, {{FirstSecurityId, 2, 101, 5, Mdp3::AggressorSide::Buy}, {FirstSecurityId, 3, 102, 3, Mdp3::AggressorSide::Buy}}));
	Check("one trade, a buyer, two levels", trades.size() == 1 && trades[0].InstrumentId == 0 && trades[0].AggressorSide == Data::AggressorSide::Buy && trades[0].Levels.size() == 2);
	Check("its levels are 5 at 101 and 3 at 102", trades.size() == 1 && trades[0].Levels.size() == 2 && trades[0].Levels[0].Ticks == 101 && trades[0].Levels[0].Quantity == 5 && trades[0].Levels[1].Ticks == 102 && trades[0].Levels[1].Quantity == 3);
	Check("the book moved before its book message: 101 gone, 102 at 2", firstBook.Asks.GetQuantity(101) == 0 && firstBook.Asks.GetQuantity(102) == 2);
	feed(Book(3, StartTime + Second, {{FirstSecurityId, 4, Side::Offer, 101, 0, Action::Delete}, {FirstSecurityId, 5, Side::Offer, 102, 2, Action::Change}}));
	Check("after the book message: 101 gone, 102 at 2, 103 at 5", firstBook.Asks.GetQuantity(101) == 0 && firstBook.Asks.GetQuantity(102) == 2 && firstBook.Asks.GetQuantity(103) == 5);

	// Step 3: A seller's 4 at 100 filled by an implied order: the event closes with no outright change at 100.
	std::cout << "2. an implied fill the book message does not restate\n";
	feed(TradeSummary(4, StartTime + 2 * Second, LastTradeMessage | EndOfEvent, {{FirstSecurityId, 6, 100, 4, Mdp3::AggressorSide::Sell}}));
	Check("one more trade, a seller", trades.size() == 2 && trades[1].AggressorSide == Data::AggressorSide::Sell);
	Check("the outright bid at 100 keeps its 5", firstBook.Bids.GetQuantity(100) == 5);

	// Step 4: A busted trade at 102, then the next book change, numbered after it.
	std::cout << "3. a busted trade\n";
	feed(TradeSummary(5, StartTime + 3 * Second, LastTradeMessage | EndOfEvent, {{FirstSecurityId, 7, 102, 2, Mdp3::AggressorSide::Buy, Action::Delete}}));
	Check("no trade published", trades.size() == 2);
	Check("the ask at 102 keeps its 2", firstBook.Asks.GetQuantity(102) == 2);
	feed(Book(6, StartTime + 4 * Second, {{FirstSecurityId, 8, Side::Bid, 99, 6, Action::Change}}));
	Check("its update number was consumed: the next change applies, no resync", firstBook.Bids.GetQuantity(99) == 6 && builder.GapResyncs == 0 && builder.StaleCount() == 0);

	// Step 5: One summary: a buyer takes 102 twice in the first instrument, a seller hits 200 in the second.
	std::cout << "4. two instruments in one summary, one price named twice\n";
	feed(TradeSummary(7, StartTime + 5 * Second, LastTradeMessage, {{FirstSecurityId, 9, 102, 1, Mdp3::AggressorSide::Buy}, {FirstSecurityId, 10, 102, 1, Mdp3::AggressorSide::Buy}, {SecondSecurityId, 2, 200, 2, Mdp3::AggressorSide::Sell}}));
	Check("two more trades", trades.size() == 4);
	Check("the first: instrument 0, a buyer, one level of 2 at 102", trades.size() == 4 && trades[2].InstrumentId == 0 && trades[2].AggressorSide == Data::AggressorSide::Buy && trades[2].Levels.size() == 1 && trades[2].Levels[0].Ticks == 102 && trades[2].Levels[0].Quantity == 2);
	Check("the second: instrument 1, a seller, 2 at 200", trades.size() == 4 && trades[3].InstrumentId == 1 && trades[3].AggressorSide == Data::AggressorSide::Sell && trades[3].Levels.size() == 1 && trades[3].Levels[0].Ticks == 200 && trades[3].Levels[0].Quantity == 2);
	feed(Book(8, StartTime + 5 * Second, {{FirstSecurityId, 11, Side::Offer, 102, 0, Action::Delete}, {SecondSecurityId, 3, Side::Bid, 200, 3, Action::Change}}));
	Check("both books as the venue says: 102 gone, 200 at 3", firstBook.Asks.GetQuantity(102) == 0 && secondBook.Bids.GetQuantity(200) == 3);

	// Step 6: A buyer takes all 5 at 103 and an iceberg shows 4 more: the book message's state wins.
	std::cout << "5. the book message's state wins\n";
	feed(TradeSummary(9, StartTime + 6 * Second, LastTradeMessage, {{FirstSecurityId, 12, 103, 5, Mdp3::AggressorSide::Buy}}));
	Check("the trade took 103 off the book", firstBook.Asks.GetQuantity(103) == 0);
	feed(Book(10, StartTime + 6 * Second, {{FirstSecurityId, 13, Side::Offer, 103, 4, Action::Change}}));
	Check("103 shows the refill of 4", firstBook.Asks.GetQuantity(103) == 4);

	// Step 7: The bid at 99 grows to 7 and the event closes with an empty book message in the next packet, as CME mostly does.
	std::cout << "6. an event closing in the next packet\n";
	const int32_t ticksBefore = ticks;
	feed(Book(11, StartTime + 7 * Second, {{FirstSecurityId, 14, Side::Bid, 99, 7, Action::Change}}, /*matchEventIndicator*/ 0));
	Check("published at the packet end: 99 at 7", firstBook.Bids.GetQuantity(99) == 7 && ticks == ticksBefore + 1 && builder.EarlyPublishes == 1);
	feed(Book(12, StartTime + 7 * Second, {}));
	Check("the empty closer publishes nothing more", ticks == ticksBefore + 1 && builder.EarlyFollowUps == 0);

	// Step 8: A bid at 103 locks the ask at 103 while the event is open; the close deletes the ask.
	std::cout << "7. crossed while the event is open\n";
	feed(Book(13, StartTime + 8 * Second, {{FirstSecurityId, 15, Side::Bid, 103, 4, Action::New}}, /*matchEventIndicator*/ 0));
	Check("held back: no bid at 103 yet, the ask still 4", firstBook.Bids.GetQuantity(103) == 0 && firstBook.Asks.GetQuantity(103) == 4 && builder.StaleCount() == 0);
	feed(Book(14, StartTime + 8 * Second, {{FirstSecurityId, 16, Side::Offer, 103, 0, Action::Delete}}));
	Check("published whole at the close: bid 103 at 4, no ask at 103", firstBook.Bids.GetQuantity(103) == 4 && firstBook.Asks.GetQuantity(103) == 0);
	Check("no resyncs of any kind", builder.GapResyncs == 0 && builder.OverflowResyncs == 0 && builder.CrossedResyncs == 0 && builder.PacketGaps == 0 && builder.StaleCount() == 0);


	// Step 9: The second instrument skips an update number and goes stale; a buyer takes 2 at 201 while it waits; the photo that rebuilds it is older than that trade.
	std::cout << "8. a snapshot older than a trade the book took\n";
	feed(Book(15, StartTime + 9 * Second, {{SecondSecurityId, 5, Side::Bid, 200, 4, Action::Change}}));
	Check("the second instrument went stale", builder.StaleCount() == 1);
	feed(TradeSummary(16, StartTime + 10 * Second, LastTradeMessage | EndOfEvent, {{SecondSecurityId, 6, 201, 2, Mdp3::AggressorSide::Buy}}));
	Check("the trade moved the book: 201 at 3", secondBook.Asks.GetQuantity(201) == 3);
	builder.OnSnapshotPacket(std::span<const uint8_t>(Snapshot(SecondSecurityId, /*lastMsgSeqNumProcessed*/ 16, 6, {200}, {202}).Bytes), Tools::Timestamp(0));
	Check("rebuilt from the older photo: 201 gone, 202 at 5, 200 at 5", builder.StaleCount() == 0 && secondBook.Asks.GetQuantity(201) == 0 && secondBook.Asks.GetQuantity(202) == 5 && secondBook.Bids.GetQuantity(200) == 5);

	// Step 10: Asks 301 302 303, three deep. One event: a new 300 at the top pushes 303 off, 301 is deleted, and a new 304 fills the third place.
	std::cout << "9. a new level in a full side\n";
	feed(Book(17, StartTime + 11 * Second, {{ThirdSecurityId, 2, Side::Offer, 300, 5, Action::New}, {ThirdSecurityId, 3, Side::Offer, 301, 0, Action::Delete}, {ThirdSecurityId, 4, Side::Offer, 304, 6, Action::New}}));
	Check("asks 300 302 304 as CME's positional book holds them: 303 went when 300 came", thirdBook.Asks.GetQuantity(300) == 5 && thirdBook.Asks.GetQuantity(301) == 0 && thirdBook.Asks.GetQuantity(302) == 5 && thirdBook.Asks.GetQuantity(303) == 0 && thirdBook.Asks.GetQuantity(304) == 6);
	Check("no resyncs", builder.StaleCount() == 0 && builder.OverflowResyncs == 0);

	// Step 11: An ask at 3,000,000,000 (3 billion ticks, past a 32-bit count; Micro EUR/USD rested one at 30,000,000 on 2025-03-09), then a trade naming that price beside a real one.
	std::cout << "10. a price too far from zero for a 32-bit tick count\n";
	const uint64_t gapResyncsBefore = builder.GapResyncs;
	feed(Book(18, StartTime + 12 * Second, {{SecondSecurityId, 7, Side::Offer, 3'000'000'000, 1, Action::New}, {SecondSecurityId, 8, Side::Offer, 203, 4, Action::New}}));
	Check("the far ask left out, 203 taken after it: asks 202 and 203, no wrapped price, no resync", secondBook.Asks.Count() == 2 && secondBook.Asks.BestTicks() == 202 && secondBook.Asks.GetQuantity(203) == 4 && builder.StaleCount() == 0
	                                                                                                   && builder.UnrepresentablePrices == 1);
	trades.clear();
	feed(TradeSummary(19, StartTime + 13 * Second, LastTradeMessage | EndOfEvent, {{SecondSecurityId, 9, 3'000'000'000, 1, Mdp3::AggressorSide::Buy}, {SecondSecurityId, 10, 202, 1, Mdp3::AggressorSide::Buy}}));
	Check("the trade has only its real price: 1 at 202, restated at the close to the venue's 5 (no book message moved it)", trades.size() == 1 && trades[0].Levels.size() == 1 && trades[0].Levels[0].Ticks == 202 && trades[0].Levels[0].Quantity == 1
	                                                                                                                       && secondBook.Asks.GetQuantity(202) == 5);
	Check("both counted, the update numbers whole", builder.UnrepresentablePrices == 2 && builder.StaleCount() == 0 && builder.GapResyncs == gapResyncsBefore);

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
