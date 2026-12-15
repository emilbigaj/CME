// The book builder on a recording of the real feed, through the real packet path: capture ->
// BookBuilder -> in-memory book, wired as the trading server wires it and subscribed with the
// depth the security definitions give. Beside it runs an independent positional market-by-price
// book built straight off the wire bytes by CME's rules (no shared code with the walker or the
// builder): a photo from the snapshot feed seeds it, then every level entry naming the instrument
// is applied at the level it names — an insert shifts the rest down and drops what falls past the
// window, a delete shifts up, the bulk deletes clear through or from a level — with the
// instrument's update sequence policed, and a photo older than an update already seen passed over.
// At the end of every match event with both books whole, ours must equal it level for level over the server's 64-tick window
// from the best (a level 64 ticks or more away is counted apart: the server's book cannot hold it).
// Passing means the builder's window is the venue's: the book reaches the window's full depth and
// never differs from the positional truth. (Every implied-eligible instrument was two deep until
// the security-definition parse took the outright feed's depth over the implied feed's.)
//
//   BookReplay <capture.bin> <secdef.dat> <securityId> [verbose=0]
//
// Capture format: Tests/capture.py's, read by CaptureRecording.hpp.

#include "BookBuilder.hpp"
#include "CaptureRecording.hpp"
#include "ReplayBook.hpp"
#include "SecDefFile.hpp"
#include "Timestamp.hpp"

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

namespace
{

using Capture::ReadAt;
using Capture::Record;

int g_failures = 0;

// Report one condition; a false one fails the run.
void Check(const std::string& what, bool held)
{
	std::cout << (held ? "  ok:   " : "  FAIL: ") << what << "\n";
	if (!held)
		++g_failures;
}

// The outright book's depth straight off the instrument's security-definition line: the MarketDepth (264) under the GBX feed type (1022), or the first one when no feed type precedes it; -1 when the line is absent.
int32_t OutrightDepthOf(const std::string& secdefPath, int32_t securityId)
{
	std::ifstream file(secdefPath);
	const std::string key = "\x01" "48=" + std::to_string(securityId) + "\x01";
	std::string line;
	while (std::getline(file, line))
	{
		if (line.find(key) == std::string::npos)
			continue;
		std::string feedType;
		size_t at = 0;
		while (at < line.size())
		{
			const size_t end = line.find('\x01', at);
			const std::string field = line.substr(at, end == std::string::npos ? std::string::npos : end - at);
			if (field.rfind("1022=", 0) == 0)
				feedType = field.substr(5);
			else if (field.rfind("264=", 0) == 0 && (feedType.empty() || feedType == "GBX"))
				return std::stoi(field.substr(4));
			if (end == std::string::npos)
				break;
			at = end + 1;
		}
		return -1;
	}
	return -1;
}

struct TruthLevel
{
	int64_t PriceMantissa = 0;
	int32_t Quantity = 0;
};

// The positional book: what CME's rules make of the wire bytes, level by level.
struct TruthBook
{
	int32_t SecurityId = 0;
	int32_t Depth = 10;
	std::vector<TruthLevel> Bids;   // index 0 is level 1
	std::vector<TruthLevel> Asks;
	bool Synced = false;
	uint32_t RptSeq = 0;           // the last update applied
	uint32_t LastSeenRptSeq = 0;   // the newest update number seen for the instrument, whole or not: a photo older than it cannot seed
	uint64_t Seeds = 0;
	uint64_t Gaps = 0;
	uint64_t Applied = 0;
	uint64_t Anomalies = 0;        // an entry the rules cannot place: a level beyond the book, a change or delete naming another price

	// One level entry naming this instrument: police the sequence, then apply by position.
	void OnEntry(uint32_t rptSeq, uint8_t action, char entryType, uint8_t level, int64_t priceMantissa, int32_t quantity)
	{
		LastSeenRptSeq = std::max(LastSeenRptSeq, rptSeq);
		if (!Synced)
			return;
		if (rptSeq <= RptSeq)
			return;   // in the photo already, or a repeat
		if (rptSeq != RptSeq + 1)
		{
			Synced = false;
			++Gaps;
			return;
		}
		RptSeq = rptSeq;
		if (entryType != '0' && entryType != '1')
			return;   // implied levels and the rest consume a number and change no outright level
		std::vector<TruthLevel>& side = entryType == '0' ? Bids : Asks;
		const size_t index = level >= 1 ? static_cast<size_t>(level - 1) : 0;
		++Applied;
		switch (action)
		{
			case 0:   // New: insert at the level, shift the rest down, drop what falls past the window
				if (index > side.size())
					++Anomalies;
				side.insert(side.begin() + static_cast<std::ptrdiff_t>(std::min(index, side.size())), TruthLevel{priceMantissa, quantity});
				if (side.size() > static_cast<size_t>(Depth))
					side.resize(static_cast<size_t>(Depth));
				break;
			case 1:   // Change: the quantity at a level whose price stays
				if (index >= side.size() || side[index].PriceMantissa != priceMantissa)
					++Anomalies;
				if (index < side.size())
					side[index].Quantity = quantity;
				break;
			case 2:   // Delete: the level goes, the rest shift up
				if (index >= side.size() || side[index].PriceMantissa != priceMantissa)
					++Anomalies;
				if (index < side.size())
					side.erase(side.begin() + static_cast<std::ptrdiff_t>(index));
				break;
			case 3:   // Delete thru: the top of the book through this level
				side.erase(side.begin(), side.begin() + static_cast<std::ptrdiff_t>(std::min(static_cast<size_t>(level), side.size())));
				break;
			case 4:   // Delete from: this level through the bottom
				if (index < side.size())
					side.erase(side.begin() + static_cast<std::ptrdiff_t>(index), side.end());
				break;
			case 5:   // Overlay: the level's price and quantity replaced in place
				if (index < side.size())
					side[index] = TruthLevel{priceMantissa, quantity};
				else if (index == side.size())
					side.push_back(TruthLevel{priceMantissa, quantity});
				else
					++Anomalies;
				break;
			default:
				++Anomalies;
		}
	}

	// A photo of this instrument: seeds the book when it is not whole and the photo is no older than what the feed has shown.
	void OnSnapshot(uint32_t rptSeq, const std::vector<TruthLevel>& bids, const std::vector<TruthLevel>& asks)
	{
		if (Synced || rptSeq < LastSeenRptSeq)
			return;
		Bids = bids;
		Asks = asks;
		RptSeq = rptSeq;
		Synced = true;
		++Seeds;
	}
};

// Where an incremental template's entries keep the instrument id and its update number: book (46), trade summary (48), daily statistics (49), limits (50), session statistics (51), volume (37). Every one of them consumes the instrument's numbers; only the book's entries change levels.
struct EntryLayout
{
	uint16_t TemplateId;
	size_t SecurityIdOffset;
	size_t RptSeqOffset;
};
constexpr EntryLayout EntryLayouts[] = {{46, 12, 16}, {48, 12, 16}, {49, 12, 16}, {50, 24, 28}, {51, 8, 12}, {37, 4, 8}};

// Walk an incremental packet's messages: every entry naming the instrument goes to the truth (book entries by level, the rest for their update number alone); returns whether the packet's last event-bearing message closed its match event.
bool FeedIncremental(const std::vector<uint8_t>& packet, TruthBook& truth, bool& sawEventMessage)
{
	bool endOfEvent = false;
	sawEventMessage = false;
	size_t at = 12;   // past the packet header: sequence number and sending time
	while (at + 10 <= packet.size())
	{
		const uint16_t size = ReadAt<uint16_t>(packet.data() + at);
		const uint16_t blockLength = ReadAt<uint16_t>(packet.data() + at + 2);
		const uint16_t templateId = ReadAt<uint16_t>(packet.data() + at + 4);
		if (size < 10)
			break;
		const size_t body = at + 10;
		const EntryLayout* layout = std::find_if(std::begin(EntryLayouts), std::end(EntryLayouts), [templateId](const EntryLayout& l) { return l.TemplateId == templateId; });
		if (layout != std::end(EntryLayouts) && body + blockLength + 3 <= packet.size())
		{
			sawEventMessage = true;
			endOfEvent = (packet[body + 8] & 0x80) != 0;   // MatchEventIndicator bit 7, after TransactTime
			const size_t group = body + blockLength;
			const uint16_t entryLength = ReadAt<uint16_t>(packet.data() + group);
			const uint8_t count = packet[group + 2];
			for (uint8_t i = 0; i < count; ++i)
			{
				const size_t entry = group + 3 + static_cast<size_t>(i) * entryLength;
				if (entry + entryLength > packet.size())
					break;
				if (ReadAt<int32_t>(packet.data() + entry + layout->SecurityIdOffset) != truth.SecurityId)
					continue;
				const uint32_t rptSeq = ReadAt<uint32_t>(packet.data() + entry + layout->RptSeqOffset);
				if (templateId == 46)
					truth.OnEntry(rptSeq, packet[entry + 25], static_cast<char>(packet[entry + 26]), packet[entry + 24], ReadAt<int64_t>(packet.data() + entry), ReadAt<int32_t>(packet.data() + entry + 8));
				else
					truth.OnEntry(rptSeq, 0, 'x', 0, 0, 0);
			}
		}
		at += size;
	}
	return endOfEvent;
}

// Walk a snapshot packet's messages: a photo (template 52) of the instrument is offered to the truth.
void FeedSnapshot(const std::vector<uint8_t>& packet, TruthBook& truth)
{
	size_t at = 12;
	while (at + 10 <= packet.size())
	{
		const uint16_t size = ReadAt<uint16_t>(packet.data() + at);
		const uint16_t blockLength = ReadAt<uint16_t>(packet.data() + at + 2);
		const uint16_t templateId = ReadAt<uint16_t>(packet.data() + at + 4);
		if (size < 10)
			break;
		const size_t body = at + 10;
		if (templateId == 52 && body + blockLength + 3 <= packet.size() && ReadAt<int32_t>(packet.data() + body + 8) == truth.SecurityId)
		{
			const uint32_t rptSeq = ReadAt<uint32_t>(packet.data() + body + 12);
			const size_t group = body + blockLength;
			const uint16_t entryLength = ReadAt<uint16_t>(packet.data() + group);
			const uint8_t count = packet[group + 2];
			std::vector<TruthLevel> bids, asks;
			for (uint8_t i = 0; i < count; ++i)
			{
				const size_t entry = group + 3 + static_cast<size_t>(i) * entryLength;
				if (entry + 22 > packet.size())
					break;
				const char entryType = static_cast<char>(packet[entry + 21]);
				const int8_t level = static_cast<int8_t>(packet[entry + 16]);
				if ((entryType != '0' && entryType != '1') || level < 1)
					continue;
				std::vector<TruthLevel>& side = entryType == '0' ? bids : asks;
				if (static_cast<size_t>(level) != side.size() + 1)
					++truth.Anomalies;   // a photo lists each side's levels from one, contiguous
				side.push_back(TruthLevel{ReadAt<int64_t>(packet.data() + entry), ReadAt<int32_t>(packet.data() + entry + 8)});
			}
			truth.OnSnapshot(rptSeq, bids, asks);
		}
		at += size;
	}
}

// One side of our book, best first, as (ticks, quantity) up to the window.
std::vector<std::pair<int32_t, int32_t>> OurSide(const Data::SideByPrice64& side, int32_t depth)
{
	std::vector<std::pair<int32_t, int32_t>> levels;
	Data::SideByPrice64::Enumerator enumerator = side.GetEnumerator();
	while (static_cast<int32_t>(levels.size()) < depth && enumerator.MoveNext())
		levels.emplace_back(enumerator.Current().Ticks, enumerator.Current().Quantity);
	return levels;
}

// One side of the truth as (ticks, quantity).
std::vector<std::pair<int32_t, int32_t>> TruthSide(const std::vector<TruthLevel>& side, const Schema::TickDivision& tickDivider)
{
	std::vector<std::pair<int32_t, int32_t>> levels;
	for (const TruthLevel& level : side)
		levels.emplace_back(static_cast<int32_t>(tickDivider.ToTicks(level.PriceMantissa)), level.Quantity);
	return levels;
}

// The levels of one side within the server's 64-tick window of its best: what its book can show at all.
std::vector<std::pair<int32_t, int32_t>> InWindow(const std::vector<std::pair<int32_t, int32_t>>& side)
{
	std::vector<std::pair<int32_t, int32_t>> levels;
	for (const std::pair<int32_t, int32_t>& level : side)
		if (std::abs(level.first - side.front().first) < 64)
			levels.push_back(level);
	return levels;
}

// Print two books side by side: ours and the truth, bids then asks.
void PrintBooks(const std::vector<std::pair<int32_t, int32_t>>& ourBids, const std::vector<std::pair<int32_t, int32_t>>& ourAsks, const std::vector<std::pair<int32_t, int32_t>>& truthBids, const std::vector<std::pair<int32_t, int32_t>>& truthAsks, double tickSize)
{
	const size_t rows = std::max({ourBids.size(), ourAsks.size(), truthBids.size(), truthAsks.size()});
	std::cout << "    level |        ours bid |        ours ask |       truth bid |       truth ask\n";
	for (size_t i = 0; i < rows; ++i)
	{
		auto cell = [&](const std::vector<std::pair<int32_t, int32_t>>& side)
		{
			if (i >= side.size())
				return std::string("               -");
			std::string text = std::to_string(side[i].second) + " @ " + std::to_string(static_cast<double>(side[i].first) * tickSize);
			text.erase(text.find_last_not_of('0') + 1);
			if (!text.empty() && text.back() == '.')
				text.pop_back();
			return std::string(text.size() < 16 ? 16 - text.size() : 0, ' ') + text;
		};
		std::cout << "    " << std::string(i + 1 < 10 ? 4 : 3, ' ') << i + 1 << " | " << cell(ourBids) << " | " << cell(ourAsks) << " | " << cell(truthBids) << " | " << cell(truthAsks) << "\n";
	}
}

} // namespace

int main(int argc, char** argv)
{
	if (argc < 4)
	{
		std::cerr << "usage: BookReplay <capture.bin> <secdef.dat> <securityId> [verbose=0]\n";
		return 2;
	}
	const int32_t securityId = std::stoi(argv[3]);
	const bool verbose = argc > 4 && std::stoi(argv[4]) != 0;

	// Step 1: The recording, whole.
	const std::vector<Record> records = Capture::Load(argv[1]);
	if (records.empty())
		return 2;
	std::cout << records.size() << " records\n";

	// Step 2: The instrument, subscribed exactly as the trading server subscribes it, and the window the truth reads for itself.
	SecDef::SecDefFile secdef = SecDef::SecDefFile::Load(argv[2]);
	const SecDef::SecDef* instrument = secdef.GetBySecurityId(securityId);
	if (instrument == nullptr)
	{
		std::cerr << "SecurityID " << securityId << " not in the security definitions\n";
		return 2;
	}
	const Data::InstrumentHeader& header = instrument->InstrumentHeader;
	const Schema::TickDivision tickDivider = Schema::TickDivision::FromDisplayTick(header.State.TickSize, header.Definition.DisplayFactor);
	const int32_t outrightDepth = OutrightDepthOf(argv[2], securityId);
	std::cout << header.Definition.Root.ToString() << " " << securityId << ": the security definitions give the builder a window of " << instrument->MarketDepth << "; the outright feed's own is " << outrightDepth << "\n";
	Data::MarketByPrice64 book;
	Mdp3::BookBuilder builder;
	Mdp3::OrderBuiltBooks orderBuiltBooks;
	Capture::WireReplayBook(builder, orderBuiltBooks, book);
	builder.Subscribe(securityId, /*instrumentId*/ 0, header.State.TickSize, header.Definition.DisplayFactor, instrument->MarketDepth, instrument->SecurityGroup);
	TruthBook truth;
	truth.SecurityId = securityId;
	truth.Depth = outrightDepth > 0 ? outrightDepth : 10;

	// Step 3: Drive both: every incremental packet to the builder (one per batch, as a quiet feed is read) and the truth; the snapshot feed to the builder only while it has a stale book, to the truth always.
	uint64_t incrementals = 0, snapshotsTaken = 0, compares = 0, mismatches = 0, beyondWindow = 0, entriesForUs = 0;
	int32_t deepestBids = 0, deepestAsks = 0;
	bool eventOpen = false;
	for (size_t r = 0; r < records.size(); ++r)
	{
		const Record& record = records[r];
		const Tools::Timestamp arrived(static_cast<int64_t>(record.UtcNanos));
		if (record.Kind == 0)
		{
			++incrementals;
			builder.OnPacket(std::span<const uint8_t>(record.Bytes.data(), record.Bytes.size()), arrived);
			builder.EndBatch();
			const uint64_t appliedBefore = truth.Applied;
			bool sawEventMessage = false;
			const bool endOfEvent = FeedIncremental(record.Bytes, truth, sawEventMessage);
			entriesForUs += truth.Applied - appliedBefore;
			if (sawEventMessage)
				eventOpen = !endOfEvent;
		}
		else if (record.Kind == 1)
		{
			if (builder.StaleCount() > 0)
			{
				++snapshotsTaken;
				builder.OnSnapshotPacket(std::span<const uint8_t>(record.Bytes.data(), record.Bytes.size()), arrived);
			}
			const uint64_t seedsBefore = truth.Seeds;
			FeedSnapshot(record.Bytes, truth);
			if (verbose && truth.Seeds != seedsBefore)
				std::cout << "record " << r << ": the truth seeded from a photo at update " << truth.RptSeq << " (" << truth.Bids.size() << " bids, " << truth.Asks.size() << " asks)\n";
			continue;
		}
		else
			continue;   // the order-book snapshot feed: its photos show the top level only

		// Step 4: At every event end with both books whole, ours must equal the truth level for level.
		if (eventOpen || builder.StaleCount() > 0 || !truth.Synced)
			continue;
		const std::vector<std::pair<int32_t, int32_t>> ourBids = OurSide(book.Bids, truth.Depth);
		const std::vector<std::pair<int32_t, int32_t>> ourAsks = OurSide(book.Asks, truth.Depth);
		const std::vector<std::pair<int32_t, int32_t>> truthBids = TruthSide(truth.Bids, tickDivider);
		const std::vector<std::pair<int32_t, int32_t>> truthAsks = TruthSide(truth.Asks, tickDivider);
		deepestBids = std::max(deepestBids, book.Bids.Count());
		deepestAsks = std::max(deepestAsks, book.Asks.Count());
		++compares;
		if (ourBids == truthBids && ourAsks == truthAsks)
			continue;
		if (InWindow(ourBids) == InWindow(truthBids) && InWindow(ourAsks) == InWindow(truthAsks))
		{
			++beyondWindow;   // only levels 64 ticks or more from the best differ: the server's book cannot hold them
			continue;
		}
		++mismatches;
		if (mismatches <= 5 || verbose)
		{
			std::cout << "record " << r << " (packet " << ReadAt<uint32_t>(record.Bytes.data()) << ", update " << truth.RptSeq << "): our book differs from the positional truth\n";
			PrintBooks(ourBids, ourAsks, truthBids, truthAsks, header.State.TickSize);
		}
	}

	// Step 5: The tallies, the final books, and the verdict.
	std::cout << "\n" << incrementals << " incremental packets, " << records.size() - incrementals << " snapshot packets (" << snapshotsTaken << " read by the builder); " << entriesForUs << " level entries applied by the truth, "
	          << truth.Seeds << " seeds, " << truth.Gaps << " gaps, " << truth.Anomalies << " anomalies\n";
	std::cout << "builder: " << builder.SnapshotResyncs << " snapshot resyncs, " << builder.GapResyncs << " gap resyncs, " << builder.PacketGaps << " packet gaps, " << builder.BulkDeletes << " bulk deletes, "
	          << builder.OverflowResyncs << " overflow resyncs, " << builder.CrossedResyncs << " crossed resyncs\n";
	std::cout << compares << " event ends compared, " << mismatches << " differed inside the server's 64-tick window, " << beyondWindow << " only beyond it; our book reached " << deepestBids << " bid and " << deepestAsks << " ask levels\n";
	std::cout << "\nfinal books:\n";
	PrintBooks(OurSide(book.Bids, truth.Depth), OurSide(book.Asks, truth.Depth), TruthSide(truth.Bids, tickDivider), TruthSide(truth.Asks, tickDivider), header.State.TickSize);

	std::cout << "\nVerdict:\n";
	Check("the builder's window is the outright feed's (" + std::to_string(instrument->MarketDepth) + " of " + std::to_string(outrightDepth) + ")", instrument->MarketDepth == outrightDepth);
	Check("both books were whole together (" + std::to_string(compares) + " event ends compared)", compares > 0);
	Check("our book never differed from the positional truth inside its 64-tick window (" + std::to_string(mismatches) + " differed)", mismatches == 0);
	Check("our book reached the window's full depth (" + std::to_string(std::max(deepestBids, deepestAsks)) + " of " + std::to_string(truth.Depth) + ")", std::max(deepestBids, deepestAsks) == truth.Depth);
	Check("the positional truth placed every entry (" + std::to_string(truth.Anomalies) + " anomalies)", truth.Anomalies == 0);
	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
