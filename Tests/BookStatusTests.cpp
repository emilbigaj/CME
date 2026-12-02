// The book builder's trading status and crossed-book rules on hand-built packets, offline: the
// sequence that left MES March stuck in an auction after the 2026-11-11 open, and its relatives.
//   1. a snapshot in pre-open seeds the book and the status (Auction)
//   2. a crossed book in pre-open is the real book: it publishes, with no resync
//   3. the group-wide open moves the instrument to Open
//   4. a crossed book in continuous trading is a phantom: held, and the book resyncs
//   5. a pre-open snapshot reflecting a packet before the open's is refused: the status stays Open
//   6. after a gap, a snapshot reflecting a later packet is accepted even though its own time is
//      older than the open's (a quiet contract's last book event): the status moves to Halted
//
//   BookStatusTests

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

// A group-wide status message for group TST, closing its event.
Packet Status(uint32_t sequenceNumber, Mdp3::SecurityTradingStatus securityTradingStatus, uint64_t transactTime)
{
	Mdp3::SecurityStatus status{};
	status.TransactTime = transactTime;
	status.SecurityGroup = Tools::StringN<6>("TST");
	status.SecurityID = INT32_MAX;
	status.MatchEventIndicator.Value = 0x80;
	status.SecurityTradingStatus = securityTradingStatus;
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
	// Step 1: One instrument in group TST, wired to a book as the trading server wires it, its status transitions captured.
	Data::MarketByPrice64 book;
	Mdp3::BookBuilder builder;
	Capture::WireReplayBook(builder, book);
	Data::TradingStatus status = Data::TradingStatus::Unknown;
	builder.OnTradingStatus = [&status](const Data::TradingStatusUpdate& update) { status = update.TradingStatus; };
	builder.Subscribe(SecurityId, /*instrumentId*/ 0, /*tickSize*/ 1.0, /*displayFactor*/ 1.0, /*marketDepth*/ 10, "TST");
	const auto feed = [&builder](const Packet& packet) { builder.OnPacket(std::span<const uint8_t>(packet.Bytes), Tools::Timestamp(0)); builder.EndBatch(); };
	const auto photo = [&builder](const Packet& packet) { builder.OnSnapshotPacket(std::span<const uint8_t>(packet.Bytes), Tools::Timestamp(0)); };
	const auto bestBid = [&book]() { Data::SideByPrice64::Enumerator enumerator = book.Bids.GetEnumerator(); return enumerator.MoveNext() ? enumerator.Current().Ticks : 0; };
	const auto bestAsk = [&book]() { Data::SideByPrice64::Enumerator enumerator = book.Asks.GetEnumerator(); return enumerator.MoveNext() ? enumerator.Current().Ticks : 0; };

	// Step 2: Pre-open: the snapshot seeds book and status; a bid through the ask is the real book.
	std::cout << "1. a pre-open snapshot seeds the book and the status\n";
	photo(Snapshot(/*lastMsgSeqNumProcessed*/ 9, /*rptSeq*/ 1, Mdp3::SecurityTradingStatus::PreOpen, 100, 101, OpenTime - 60 * Second));
	Check("synced", builder.StaleCount() == 0);
	Check("status Auction", status == Data::TradingStatus::Auction);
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
	photo(Snapshot(/*lastMsgSeqNumProcessed*/ 14, /*rptSeq*/ 4, Mdp3::SecurityTradingStatus::TradingHalt, 98, 101, OpenTime - 30 * Second));
	Check("status Halted", status == Data::TradingStatus::Halted);
	Check("synced again", builder.StaleCount() == 0);

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
