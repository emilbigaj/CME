// The book builder's trading status and crossed-book rules on hand-built packets, offline: the
// sequence that left MES March stuck in an auction after the 2026-11-11 open, and its relatives.
//   1. a snapshot in pre-open seeds the book and the status (Auction), but only one reflecting the first live packet walked or a
//      later one: before it, changes the book never saw could be missing
//   2. a crossed book in pre-open is the real book: it publishes, with no resync
//   3. the group-wide open moves the instrument to Open
//   4. a crossed book in continuous trading is a phantom: held, and the book resyncs
//   5. a pre-open snapshot reflecting a packet before the open's is refused: the status stays Open
//   6. after a gap, a snapshot from before the gap's packet is refused (the lost packet's changes could be
//      missing from it); one reflecting a later packet is accepted even though its own time is older than
//      the open's (a quiet contract's last book event): the status moves to Halted
//   7. the no-cancel event on a pre-open status is a state of its own (AuctionNoCancel) until the open
//   8. implied matching goes out only when it switches; a status message carrying only the event leaves the status alone
//   9. a statistics reset starts a new trading session
//  10. every CME status maps as the library numbers it; the ones it does not name leave the status alone
//  11. the daily price band goes out a side at a time (Buy the upper limit, Sell the lower), only when it moves, an empty side as no bound
//
//   BookStatusTests

#include "BookBuilder.hpp"
#include "ReplayBook.hpp"
#include "SyntheticPacket.hpp"

#include <magic_enum.hpp>

#include <cstdint>
#include <iostream>
#include <limits>
#include <string>
#include <vector>

namespace
{

using Capture::AppendTo;
using Capture::Packet;

constexpr int32_t SecurityId = 42;
constexpr uint64_t Second = 1'000'000'000ULL;
constexpr uint64_t OpenTime = 1'794'000'000ULL * Second;   // the open's exchange time; everything else is placed around it
int g_failures = 0;

// Report one condition; a false one fails the run.
void Check(const std::string& what, bool held)
{
	std::cout << (held ? "  ok:   " : "  FAIL: ") << what << "\n";
	if (!held)
		++g_failures;
}

// A group-wide status message for group TST, with the event it carries, closing its event.
Packet Status(uint32_t sequenceNumber, Mdp3::SecurityTradingStatus securityTradingStatus, uint64_t transactTime, Mdp3::SecurityTradingEvent securityTradingEvent = Mdp3::SecurityTradingEvent::NoEvent)
{
	Mdp3::SecurityStatus status{};
	status.TransactTime = transactTime;
	status.SecurityGroup = Tools::StringN<6>("TST");
	status.SecurityID = INT32_MAX;
	status.MatchEventIndicator.Value = 0x80;
	status.SecurityTradingStatus = securityTradingStatus;
	status.SecurityTradingEvent = securityTradingEvent;
	std::vector<uint8_t> body;
	AppendTo(body, status);
	Packet packet(sequenceNumber, transactTime);
	packet.Message(Mdp3::SecurityStatus::TemplateId, Mdp3::SecurityStatus::BlockLength, body);
	return packet;
}

// One book level change for the instrument at whole-point prices, closing its event.
Packet Book(uint32_t sequenceNumber, uint32_t rptSeq, Mdp3::MDEntryTypeBook side, int64_t price, int32_t quantity, uint8_t level, uint64_t transactTime)
{
	Mdp3::MDIncrementalRefreshBook book{};
	book.TransactTime = transactTime;
	book.MatchEventIndicator.Value = 0x80;
	Mdp3::MDIncrementalRefreshBook_NoMDEntries entry{};
	entry.MDEntryPx.Mantissa = price * 1'000'000'000LL;
	entry.MDEntrySize = quantity;
	entry.SecurityID = SecurityId;
	entry.RptSeq = rptSeq;
	entry.NumberOfOrders = 1;
	entry.MDPriceLevel = level;
	entry.MDUpdateAction = Mdp3::MDUpdateAction::New;
	entry.MDEntryType = side;
	std::vector<uint8_t> body;
	AppendTo(body, book);
	AppendTo(body, Sbe::GroupSize{Mdp3::MDIncrementalRefreshBook_NoMDEntries::BlockLength, 1});
	AppendTo(body, entry);
	AppendTo(body, Sbe::GroupSize8Byte{Mdp3::MDIncrementalRefreshBook_NoOrderIDEntries::BlockLength, {}, 0});
	Packet packet(sequenceNumber, transactTime);
	packet.Message(Mdp3::MDIncrementalRefreshBook::TemplateId, Mdp3::MDIncrementalRefreshBook::BlockLength, body);
	return packet;
}

// The instrument's daily price band at whole-point prices (an empty side sent as the null price), closing its event.
Packet Limits(uint32_t sequenceNumber, uint32_t rptSeq, int64_t highLimit, int64_t lowLimit, uint64_t transactTime)
{
	constexpr int64_t Empty = std::numeric_limits<int64_t>::max();
	Mdp3::MDIncrementalRefreshLimitsBanding banding{};
	banding.TransactTime = transactTime;
	banding.MatchEventIndicator.Value = 0x80;
	Mdp3::MDIncrementalRefreshLimitsBanding_NoMDEntries entry{};
	entry.HighLimitPrice.Mantissa = highLimit == Empty ? Empty : highLimit * 1'000'000'000LL;
	entry.LowLimitPrice.Mantissa = lowLimit == Empty ? Empty : lowLimit * 1'000'000'000LL;
	entry.MaxPriceVariation.Mantissa = Empty;
	entry.SecurityID = SecurityId;
	entry.RptSeq = rptSeq;
	std::vector<uint8_t> body;
	AppendTo(body, banding);
	AppendTo(body, Sbe::GroupSize{Mdp3::MDIncrementalRefreshLimitsBanding_NoMDEntries::BlockLength, 1});
	AppendTo(body, entry);
	Packet packet(sequenceNumber, transactTime);
	packet.Message(Mdp3::MDIncrementalRefreshLimitsBanding::TemplateId, Mdp3::MDIncrementalRefreshLimitsBanding::BlockLength, body);
	return packet;
}

// A full refresh of the instrument: one bid and one ask, the status, the incremental packet it reflects, and its own time.
Packet Snapshot(uint32_t lastMsgSeqNumProcessed, uint32_t rptSeq, Mdp3::SecurityTradingStatus securityTradingStatus, int64_t bid, int64_t ask, uint64_t transactTime)
{
	Mdp3::SnapshotFullRefresh snapshot{};
	snapshot.LastMsgSeqNumProcessed = lastMsgSeqNumProcessed;
	snapshot.TotNumReports = 1;
	snapshot.SecurityID = SecurityId;
	snapshot.RptSeq = rptSeq;
	snapshot.TransactTime = transactTime;
	snapshot.LastUpdateTime = transactTime;
	snapshot.MDSecurityTradingStatus = securityTradingStatus;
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
	Packet packet(1, transactTime);
	packet.Message(Mdp3::SnapshotFullRefresh::TemplateId, Mdp3::SnapshotFullRefresh::BlockLength, body);
	return packet;
}

} // namespace

int main()
{
	// Step 1: One instrument in group TST, wired to a book as the trading server wires it, every generic tick the server would take captured.
	Data::MarketByPrice64 book;
	Mdp3::BookBuilder builder;
	Mdp3::OrderBuiltBooks orderBuiltBooks;
	Capture::WireReplayBook(builder, orderBuiltBooks, book);
	Data::TradingStatus status = Data::TradingStatus::Unknown;
	std::vector<Data::Tick> ticks;
	orderBuiltBooks.PublishGenericTick = [&status, &ticks](const Data::Tick& tick)
	{
		ticks.push_back(tick);
		if (tick.TickHeader.GenericTickType == Data::GenericTickType::TradingStatus)
			status = tick.As<Data::TradingStatusUpdate>().TradingStatus;
	};
	const auto ticksOf = [&ticks](Data::GenericTickType genericTickType) { std::vector<Data::Tick> matching; for (const Data::Tick& tick : ticks) if (tick.TickHeader.GenericTickType == genericTickType) matching.push_back(tick); return matching; };
	builder.Subscribe(SecurityId, /*instrumentId*/ 0, /*tickSize*/ 1.0, /*displayFactor*/ 1.0, /*marketDepth*/ 10, "TST");
	const auto feed = [&builder](const Packet& packet) { builder.OnPacket(std::span<const uint8_t>(packet.Bytes), Tools::Timestamp(0)); builder.EndBatch(); };
	const auto photo = [&builder](const Packet& packet) { builder.OnSnapshotPacket(std::span<const uint8_t>(packet.Bytes), Tools::Timestamp(0)); };
	const auto bestBid = [&book]() { Data::SideByPrice64::Enumerator enumerator = book.Bids.GetEnumerator(); return enumerator.MoveNext() ? enumerator.Current().Ticks : 0; };
	const auto bestAsk = [&book]() { Data::SideByPrice64::Enumerator enumerator = book.Asks.GetEnumerator(); return enumerator.MoveNext() ? enumerator.Current().Ticks : 0; };

	// Step 2: Pre-open: the snapshot seeds book and status once the live feed has reached the packet it reflects; a bid through the ask is the real book.
	std::cout << "1. a pre-open snapshot seeds the book and the status, once the live feed has reached the packet it reflects\n";
	photo(Snapshot(/*lastMsgSeqNumProcessed*/ 9, /*rptSeq*/ 1, Mdp3::SecurityTradingStatus::PreOpen, 100, 101, OpenTime - 60 * Second));
	Check("before any live packet: the book still awaits its photo", builder.StaleCount() == 1);
	Check("status PreOpen", status == Data::TradingStatus::PreOpen);
	feed(Packet(9, OpenTime - 60 * Second));
	photo(Snapshot(/*lastMsgSeqNumProcessed*/ 8, /*rptSeq*/ 1, Mdp3::SecurityTradingStatus::PreOpen, 100, 101, OpenTime - 60 * Second));
	Check("a photo from before the first live packet: refused", builder.StaleCount() == 1);
	photo(Snapshot(/*lastMsgSeqNumProcessed*/ 9, /*rptSeq*/ 1, Mdp3::SecurityTradingStatus::PreOpen, 100, 101, OpenTime - 60 * Second));
	Check("synced", builder.StaleCount() == 0);
	std::cout << "2. a crossed book in pre-open publishes\n";
	feed(Book(10, 2, Mdp3::MDEntryTypeBook::Bid, 102, 3, 1, OpenTime - 30 * Second));
	Check("no crossed resync", builder.CrossedResyncs == 0 && builder.StaleCount() == 0);
	Check("the book shows bid 102 over ask 101", bestBid() == 102 && bestAsk() == 101);

	// Step 3: The open, then a crossed book in continuous trading.
	std::cout << "3. the group-wide open\n";
	feed(Status(11, Mdp3::SecurityTradingStatus::ReadyToTrade, OpenTime));
	Check("status Open", status == Data::TradingStatus::Open);
	std::cout << "4. a crossed book while open is held and resynced\n";
	feed(Book(12, 3, Mdp3::MDEntryTypeBook::Offer, 99, 2, 1, OpenTime + Second));
	Check("one crossed resync, the book stale", builder.CrossedResyncs == 1 && builder.StaleCount() == 1);

	// Step 4: A pre-open photo that reflects only packets before the open's must not undo it.
	std::cout << "5. a pre-open snapshot from before the open's packet is refused\n";
	photo(Snapshot(/*lastMsgSeqNumProcessed*/ 10, /*rptSeq*/ 3, Mdp3::SecurityTradingStatus::PreOpen, 100, 101, OpenTime - 30 * Second));
	Check("status still Open", status == Data::TradingStatus::Open);

	// Step 5: A gap makes the book stale again; a photo reflecting a later packet carries a newer status, though its own time (the last book event) predates the open.
	std::cout << "6. a later snapshot with an older time is accepted\n";
	feed(Book(14, 4, Mdp3::MDEntryTypeBook::Bid, 98, 1, 2, OpenTime + 2 * Second));
	Check("a gap", builder.PacketGaps == 1 && builder.StaleCount() == 1);
	photo(Snapshot(/*lastMsgSeqNumProcessed*/ 12, /*rptSeq*/ 3, Mdp3::SecurityTradingStatus::ReadyToTrade, 100, 101, OpenTime - 30 * Second));
	Check("a photo from before the gap's packet: refused, though the gathered change follows its update number", builder.StaleCount() == 1);
	photo(Snapshot(/*lastMsgSeqNumProcessed*/ 14, /*rptSeq*/ 4, Mdp3::SecurityTradingStatus::TradingHalt, 98, 101, OpenTime - 30 * Second));
	Check("status Halted", status == Data::TradingStatus::Halted);
	Check("synced again", builder.StaleCount() == 0);
	Check("photos with no band published no limit", ticksOf(Data::GenericTickType::PriceLimit).empty());

	// Step 6: The no-cancel window before an open.
	std::cout << "7. the no-cancel window\n";
	feed(Status(15, Mdp3::SecurityTradingStatus::PreOpen, OpenTime + 10 * Second));
	Check("status PreOpen", status == Data::TradingStatus::PreOpen);
	feed(Status(16, Mdp3::SecurityTradingStatus::PreOpen, OpenTime + 11 * Second, Mdp3::SecurityTradingEvent::NoCancel));
	Check("status AuctionNoCancel", status == Data::TradingStatus::AuctionNoCancel);
	feed(Status(17, Mdp3::SecurityTradingStatus::ReadyToTrade, OpenTime + 12 * Second));
	Check("status Open", status == Data::TradingStatus::Open);

	// Step 7: Implied matching on, again, then off, on status messages carrying no new state.
	std::cout << "8. implied matching goes out only when it switches\n";
	ticks.clear();
	feed(Status(18, Mdp3::SecurityTradingStatus::NoChange, OpenTime + 13 * Second, Mdp3::SecurityTradingEvent::ImpliedMatchingON));
	feed(Status(19, Mdp3::SecurityTradingStatus::NoChange, OpenTime + 14 * Second, Mdp3::SecurityTradingEvent::ImpliedMatchingON));
	std::vector<Data::Tick> impliedMatching = ticksOf(Data::GenericTickType::ImpliedMatchingStatus);
	Check("one update, on", impliedMatching.size() == 1 && impliedMatching[0].As<Data::ImpliedMatchingStatusUpdate>().IsImpliedMatching);
	feed(Status(20, Mdp3::SecurityTradingStatus::NoChange, OpenTime + 15 * Second, Mdp3::SecurityTradingEvent::ImpliedMatchingOFF));
	impliedMatching = ticksOf(Data::GenericTickType::ImpliedMatchingStatus);
	Check("a second update, off", impliedMatching.size() == 2 && !impliedMatching[1].As<Data::ImpliedMatchingStatusUpdate>().IsImpliedMatching);
	Check("no status published, still Open", ticksOf(Data::GenericTickType::TradingStatus).empty() && status == Data::TradingStatus::Open);

	// Step 8: The statistics reset that opens a new session.
	std::cout << "9. a statistics reset starts a new trading session\n";
	ticks.clear();
	feed(Status(21, Mdp3::SecurityTradingStatus::PreOpen, OpenTime + 16 * Second, Mdp3::SecurityTradingEvent::ResetStatistics));
	const std::vector<Data::Tick> sessionChanges = ticksOf(Data::GenericTickType::TradingSessionChange);
	Check("one session change, for the instrument", sessionChanges.size() == 1 && sessionChanges[0].TickHeader.InstrumentId == 0);
	Check("status PreOpen", status == Data::TradingStatus::PreOpen);

	// Step 9: Every CME status, then the ones the library does not name.
	std::cout << "10. the CME status mapping\n";
	uint32_t sequenceNumber = 22;
	for (const auto& [securityTradingStatus, tradingStatus] : {std::pair{Mdp3::SecurityTradingStatus::TradingHalt, Data::TradingStatus::Halted}, std::pair{Mdp3::SecurityTradingStatus::Close, Data::TradingStatus::Closed},
			 std::pair{Mdp3::SecurityTradingStatus::NewPriceIndication, Data::TradingStatus::NewPriceIndication}, std::pair{Mdp3::SecurityTradingStatus::ReadyToTrade, Data::TradingStatus::Open},
			 std::pair{Mdp3::SecurityTradingStatus::NotAvailableForTrading, Data::TradingStatus::NotAvailableForTrading}, std::pair{Mdp3::SecurityTradingStatus::PreOpen, Data::TradingStatus::PreOpen},
			 std::pair{Mdp3::SecurityTradingStatus::PreCross, Data::TradingStatus::PreCross}, std::pair{Mdp3::SecurityTradingStatus::Cross, Data::TradingStatus::Cross},
			 std::pair{Mdp3::SecurityTradingStatus::PostClose, Data::TradingStatus::PostClose}})
	{
		feed(Status(sequenceNumber++, securityTradingStatus, OpenTime + 30 * Second));
		Check(std::string(magic_enum::enum_name(securityTradingStatus)) + " is " + std::string(magic_enum::enum_name(tradingStatus)), status == tradingStatus);
	}
	ticks.clear();
	for (const Mdp3::SecurityTradingStatus securityTradingStatus : {Mdp3::SecurityTradingStatus::UnknownorInvalid, Mdp3::SecurityTradingStatus::NoChange, Mdp3::SecurityTradingStatus::PrivateWorkup, Mdp3::SecurityTradingStatus::PublicWorkup})
		feed(Status(sequenceNumber++, securityTradingStatus, OpenTime + 30 * Second));
	Check("unknown, no change and the workups publish nothing, still PostClose", ticks.empty() && status == Data::TradingStatus::PostClose);

	// Step 10: The band arrives, repeats, loses its upper side, then moves on both.
	std::cout << "11. the daily price band\n";
	constexpr int64_t Empty = std::numeric_limits<int64_t>::max();
	const auto limitsAre = [&ticksOf](std::vector<std::pair<int32_t, Data::Side>> expected)
	{
		const std::vector<Data::Tick> priceLimits = ticksOf(Data::GenericTickType::PriceLimit);
		if (priceLimits.size() != expected.size())
			return false;
		for (size_t i = 0; i < expected.size(); ++i)
			if (priceLimits[i].As<Data::PriceLimitUpdate>().Ticks != expected[i].first || priceLimits[i].As<Data::PriceLimitUpdate>().Side != expected[i].second || priceLimits[i].TickHeader.InstrumentId != 0)
				return false;
		return true;
	};
	ticks.clear();
	feed(Limits(sequenceNumber++, /*rptSeq*/ 5, 110, 90, OpenTime + 40 * Second));
	Check("two records: upper 110 (Buy), lower 90 (Sell)", limitsAre({{110, Data::Side::Buy}, {90, Data::Side::Sell}}));
	ticks.clear();
	feed(Limits(sequenceNumber++, /*rptSeq*/ 6, 110, 90, OpenTime + 41 * Second));
	Check("the same band again: nothing", limitsAre({}));
	feed(Limits(sequenceNumber++, /*rptSeq*/ 7, Empty, 90, OpenTime + 42 * Second));
	Check("an empty upper side: one record, no upper bound", limitsAre({{std::numeric_limits<int32_t>::max(), Data::Side::Buy}}));
	ticks.clear();
	feed(Limits(sequenceNumber++, /*rptSeq*/ 8, 112, 91, OpenTime + 43 * Second));
	Check("both sides moved: two records", limitsAre({{112, Data::Side::Buy}, {91, Data::Side::Sell}}));
	Check("still synced, no gap", builder.StaleCount() == 0 && builder.PacketGaps == 1);

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
