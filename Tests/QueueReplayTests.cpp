// The queue tracker on a recording of the real feed, through the real packet path: capture ->
// BookBuilder -> in-memory book -> tracker, with the order lifecycle commands the trading server
// would send (pre-arm before our own arrival shows on the feed, arm from the acknowledgment a few
// packets later or before, arm again on a reduce, disarm on a delete) derived from our own order's
// events in the recording. Beside it runs an independent order-level book built straight off the
// wire bytes (no shared code with the walker or the tracker): every order at our price by id,
// priority and size. Our priority is renewed by every replace inside the recording, so an order
// the independent book never saw can only be ahead of us: behind is exact on every packet, and so
// is ahead = level − ours − behind. Every packet on which we rest is compared. A packet-drop mode
// withholds a run of packets from the builder (never from the truth) to exercise gap recovery: the
// tracker must go conservative (nobody behind) and be exact again once our order is next seen. A
// renumbering mode numbers the incremental packets from 1 again at a chosen record, as CME does at
// its weekly and Saturday restarts: the builder must start the channel over, rebuild the book from
// the snapshot feed, and match the wire again — where it once froze, dropping every packet as old.
// A builds-from-orders mode keeps the instrument by its orders, as the server does on such a channel (the order-book photos of
// the recording seed it), and seeds the independent book from the same photo: below the venue's ten levels, where only the
// orders know the level, the tracker must be exact against every order there while the server shows the order-built book.
//
//   QueueReplay <capture.bin> <secdef.dat> <securityId> <exchangeOrderId> [ackDelayPackets=3] [ackFirst=0] [packetsPerBatch=1] [verbose=0] [dropFromRecord=0] [dropCount=0] [renumberFromRecord=0] [buildsFromOrders=0]
//
// Capture format: Tests/capture.py's, read by CaptureRecording.hpp.

#include "BookBuilder.hpp"
#include "CaptureRecording.hpp"
#include "ReplayBook.hpp"
#include "MarketByPrice.hpp"
#include "SecDefFile.hpp"
#include "Timestamp.hpp"

#include <cstdint>
#include <cstring>
#include <fstream>
#include <iostream>
#include <map>
#include <string>
#include <vector>

namespace
{

using Capture::Record;
using Capture::ReadAt;

// One order the independent book knows.
struct TruthOrder
{
	bool IsBid = false;
	int64_t PriceMantissa = 0;
	uint64_t Priority = 0;
	int32_t Quantity = 0;
	uint64_t TransactTime = 0;   // the match-engine time of its last event
};


// The independent order-level book for one security, parsed from the raw bytes of template 46 and 47.
struct TruthBook
{
	int32_t SecurityId = 0;
	std::map<uint64_t, TruthOrder> Orders;
	std::map<std::pair<bool, int64_t>, int32_t> LevelTotals;   // (isBid, price) -> the MBP level total
	uint64_t Events = 0;
	bool Seeded = false;          // every resting order is known: seeded from an order-book photo
	uint32_t SeededThrough = 0;   // the photo's last incremental packet: packets up to it are inside the photo

	// Seed every resting order from the recording's first whole order-book photo of the security (template 53, every chunk of one photo); false when there is none.
	bool SeedFromOrderBookPhoto(const std::vector<Record>& records)
	{
		std::map<uint64_t, TruthOrder> photo;
		uint32_t photoSequence = 0, nextChunk = 1;
		for (const Record& record : records)
		{
			if (record.Kind != 2)
				continue;
			const std::vector<uint8_t>& packet = record.Bytes;
			for (size_t at = 12; at + 10 <= packet.size(); at += ReadAt<uint16_t>(&packet[at]))
			{
				if (ReadAt<uint16_t>(&packet[at]) < 10)
					break;
				const uint16_t blockLength = ReadAt<uint16_t>(&packet[at + 2]);
				const uint8_t* body = &packet[at + 10];
				if (ReadAt<uint16_t>(&packet[at + 4]) != 53 || ReadAt<int32_t>(body + 8) != SecurityId)
					continue;
				const uint32_t lastSequence = ReadAt<uint32_t>(body), chunks = ReadAt<uint32_t>(body + 12), chunk = ReadAt<uint32_t>(body + 16);
				if (chunk == 1)
				{
					photo.clear();
					photoSequence = lastSequence;
					nextChunk = 1;
				}
				if (chunk != nextChunk || lastSequence != photoSequence)
				{
					nextChunk = 0;   // a chunk missing: wait for the next photo's first
					continue;
				}
				const uint8_t* group = body + blockLength;
				const uint16_t entryLength = ReadAt<uint16_t>(group);
				for (uint8_t k = 0; k < group[2]; ++k)
				{
					const uint8_t* e = group + 3 + static_cast<size_t>(k) * entryLength;
					const char entryType = static_cast<char>(e[28]);
					if (entryType == '0' || entryType == '1')
						photo[ReadAt<uint64_t>(e)] = TruthOrder{entryType == '0', ReadAt<int64_t>(e + 16), ReadAt<uint64_t>(e + 8), ReadAt<int32_t>(e + 24), 0};
				}
				if (++nextChunk <= chunks)
					continue;
				Orders = std::move(photo);
				SeededThrough = photoSequence;
				Seeded = true;
				return true;
			}
		}
		return false;
	}

	void OnPacket(const std::vector<uint8_t>& packet)
	{
		if (Seeded && ReadAt<uint32_t>(packet.data()) <= SeededThrough)
			return;
		size_t at = 12;
		while (at + 10 <= packet.size())
		{
			const uint16_t size = ReadAt<uint16_t>(&packet[at]);
			const uint16_t blockLength = ReadAt<uint16_t>(&packet[at + 2]);
			const uint16_t templateId = ReadAt<uint16_t>(&packet[at + 4]);
			const uint8_t* body = &packet[at + 10];
			const uint64_t transactTime = (templateId == 46 || templateId == 47) ? ReadAt<uint64_t>(body) : 0;
			if (templateId == 46)
			{
				const uint8_t* group = body + blockLength;
				const uint16_t entryLength = ReadAt<uint16_t>(group);
				const uint8_t count = group[2];
				const uint8_t* entries = group + 3;
				std::vector<std::pair<bool, int64_t>> levels;   // by one-based reference
				for (uint8_t k = 0; k < count; ++k)
				{
					const uint8_t* e = entries + k * entryLength;
					const int64_t price = ReadAt<int64_t>(e);
					const int32_t sizeOfLevel = ReadAt<int32_t>(e + 8);
					const int32_t securityId = ReadAt<int32_t>(e + 12);
					const uint8_t updateAction = e[25];
					const char entryType = static_cast<char>(e[26]);
					const bool isBid = entryType == '0';
					levels.emplace_back(isBid, price);
					if (securityId != SecurityId || (entryType != '0' && entryType != '1'))
						continue;
					if (updateAction == 0 || updateAction == 1)
						LevelTotals[{isBid, price}] = sizeOfLevel;
					else if (updateAction == 2)
						LevelTotals.erase({isBid, price});
				}
				const uint8_t* orderGroup = entries + static_cast<size_t>(count) * entryLength;
				const uint16_t orderEntryLength = ReadAt<uint16_t>(orderGroup);
				const uint8_t orderCount = orderGroup[7];
				const uint8_t* orderEntries = orderGroup + 8;
				for (uint8_t k = 0; k < orderCount; ++k)
				{
					const uint8_t* e = orderEntries + k * orderEntryLength;
					const uint64_t orderId = ReadAt<uint64_t>(e);
					const uint64_t priority = ReadAt<uint64_t>(e + 8);
					const int32_t quantity = ReadAt<int32_t>(e + 16);
					const uint8_t reference = e[20];
					const uint8_t action = e[21];
					if (reference == 0 || reference > count)
						continue;
					const uint8_t* level = entries + (reference - 1) * entryLength;
					if (ReadAt<int32_t>(level + 12) != SecurityId)
						continue;
					++Events;
					if (action == 2)
						Orders.erase(orderId);
					else
						Orders[orderId] = TruthOrder{levels[reference - 1].first, levels[reference - 1].second, priority, quantity, transactTime};
				}
			}
			else if (templateId == 47)
			{
				const uint8_t* group = body + blockLength;
				const uint16_t entryLength = ReadAt<uint16_t>(group);
				const uint8_t count = group[2];
				const uint8_t* entries = group + 3;
				for (uint8_t k = 0; k < count; ++k)
				{
					const uint8_t* e = entries + k * entryLength;
					const uint64_t orderId = ReadAt<uint64_t>(e);
					const uint64_t priority = ReadAt<uint64_t>(e + 8);
					const int64_t price = ReadAt<int64_t>(e + 16);
					const int32_t quantity = ReadAt<int32_t>(e + 24);
					const int32_t securityId = ReadAt<int32_t>(e + 28);
					const uint8_t action = e[32];
					const char entryType = static_cast<char>(e[33]);
					if (securityId != SecurityId || (entryType != '0' && entryType != '1'))
						continue;
					++Events;
					if (action == 2)
						Orders.erase(orderId);
					else
						Orders[orderId] = TruthOrder{entryType == '0', price, priority, quantity, transactTime};
				}
			}
			at += size;
		}
	}

	// The queue around one order: ahead among the known, behind (exact), the known total at its price, and the level total (-1 when the level is not shown).
	bool Queue(uint64_t orderId, int32_t& ahead, int32_t& behind, int32_t& knownTotal, int32_t& levelTotal) const
	{
		const auto it = Orders.find(orderId);
		if (it == Orders.end())
			return false;
		const TruthOrder& ours = it->second;
		ahead = behind = knownTotal = 0;
		for (const auto& [id, order] : Orders)
		{
			if (order.IsBid != ours.IsBid || order.PriceMantissa != ours.PriceMantissa)
				continue;
			knownTotal += order.Quantity;
			if (id == orderId)
				continue;
			if (order.Priority < ours.Priority)
				ahead += order.Quantity;
			else
				behind += order.Quantity;
		}
		const auto level = LevelTotals.find({ours.IsBid, ours.PriceMantissa});
		levelTotal = level == LevelTotals.end() ? -1 : level->second;
		return true;
	}
};

// One of our own order's events in the recording, found ahead of the replay to place the lifecycle commands.
struct OwnEvent
{
	size_t RecordIndex = 0;
	bool IsBid = false;
	int64_t PriceMantissa = 0;
	uint64_t Priority = 0;
	int32_t Quantity = 0;
	uint64_t TransactTime = 0;
	bool IsDelete = false;
};

} // namespace

int main(int argc, char** argv)
{
	if (argc < 5)
	{
		std::cerr << "usage: QueueReplay <capture.bin> <secdef.dat> <securityId> <exchangeOrderId> [ackDelayPackets=3] [ackFirst=0] [packetsPerBatch=1] [verbose=0] [dropFromRecord=0] [dropCount=0] [renumberFromRecord=0] [buildsFromOrders=0]\n";
		return 2;
	}
	const int32_t securityId = std::stoi(argv[3]);
	const uint64_t exchangeOrderId = std::stoull(argv[4]);
	const size_t ackDelay = argc > 5 ? std::stoul(argv[5]) : 3;
	const bool ackFirst = argc > 6 && std::stoi(argv[6]) != 0;
	const size_t packetsPerBatch = argc > 7 ? std::stoul(argv[7]) : 1;
	const bool verbose = argc > 8 && std::stoi(argv[8]) != 0;
	const size_t dropFrom = argc > 9 ? std::stoul(argv[9]) : 0;
	const size_t dropCount = argc > 10 ? std::stoul(argv[10]) : 0;
	const size_t renumberFrom = argc > 11 ? std::stoul(argv[11]) : 0;
	const bool buildsFromOrders = argc > 12 && std::stoi(argv[12]) != 0;
	constexpr uint64_t ClientOrderId = 1;

	// Step 1: The recording, whole, so commands can be placed by record index.
	std::vector<Record> records = Capture::Load(argv[1]);
	if (records.empty())
		return 2;
	std::cout << records.size() << " records\n";

	// The renumbering: from the chosen record on, every incremental packet's number starts again from 1 (send times untouched, as CME's are); the truth reads no numbers, so only the builder sees it.
	if (renumberFrom > 0)
	{
		uint32_t base = 0;
		for (size_t r = renumberFrom; r < records.size(); ++r)
		{
			if (records[r].Kind != 0)
				continue;
			const uint32_t original = ReadAt<uint32_t>(records[r].Bytes.data());
			if (base == 0)
				base = original;
			const uint32_t renumbered = original - base + 1;
			std::memcpy(records[r].Bytes.data(), &renumbered, sizeof(renumbered));
		}
		std::cout << "incremental packets numbered from 1 again at record " << renumberFrom << " (was " << base << ")\n";
	}

	// Step 2: The instrument, subscribed exactly as the trading server subscribes it.
	SecDef::SecDefFile secdef = SecDef::SecDefFile::Load(argv[2]);
	const SecDef::SecDef* instrument = secdef.GetBySecurityId(securityId);
	if (instrument == nullptr)
	{
		std::cerr << "SecurityID " << securityId << " not in the security definitions\n";
		return 2;
	}
	const Data::InstrumentHeader& header = instrument->InstrumentHeader;
	const Schema::TickDivision tickDivider = Schema::TickDivision::FromDisplayTick(header.State.TickSize, header.Definition.DisplayFactor);
	Data::MarketByPrice64 book;
	Mdp3::BookBuilder builder;
	Mdp3::OrderBuiltBooks orderBuiltBooks;
	Capture::WireReplayBook(builder, orderBuiltBooks, book);
	int32_t publishedAhead = INT32_MIN, publishedBehind = INT32_MIN;
	uint64_t publishes = 0;
	builder.Queue.OnQuantityAhead = [&](uint64_t, int32_t ahead, int32_t behind) { publishedAhead = ahead; publishedBehind = behind; ++publishes; };
	if (buildsFromOrders)
		orderBuiltBooks.Keep(0);
	builder.Subscribe(securityId, /*instrumentId*/ 0, header.State.TickSize, header.Definition.DisplayFactor, instrument->MarketDepth, instrument->SecurityGroup, buildsFromOrders ? Mdp3::BookSource::Orders : Mdp3::BookSource::PriceLevels);

	// Step 3: Our own events, off the raw bytes, and the lifecycle commands they imply: the first is the order's creation (pre-arm just before, arm
	// from the acknowledgment ackDelay packets later or just before the feed shows it); every later one is acknowledged the same way (a replace
	// landing, a reduce); a delete is done.
	std::vector<OwnEvent> ownEvents;
	{
		TruthBook scan;
		scan.SecurityId = securityId;
		for (size_t r = 0; r < records.size(); ++r)
		{
			if (records[r].Kind != 0)
				continue;
			const bool before = scan.Orders.count(exchangeOrderId) != 0;
			const TruthOrder was = before ? scan.Orders[exchangeOrderId] : TruthOrder{};
			scan.OnPacket(records[r].Bytes);
			const bool after = scan.Orders.count(exchangeOrderId) != 0;
			if (!after && before)
				ownEvents.push_back(OwnEvent{r, was.IsBid, was.PriceMantissa, was.Priority, 0, was.TransactTime, true});
			else if (after)
			{
				const TruthOrder& now = scan.Orders[exchangeOrderId];
				if (!before || now.Priority != was.Priority || now.PriceMantissa != was.PriceMantissa || now.Quantity != was.Quantity)
					ownEvents.push_back(OwnEvent{r, now.IsBid, now.PriceMantissa, now.Priority, now.Quantity, now.TransactTime, false});
			}
		}
	}
	std::cout << ownEvents.size() << " events of order " << exchangeOrderId << " in the recording\n";
	if (ownEvents.empty())
		return 1;

	std::multimap<size_t, Mdp3::QueueTracker::Command> before, after;   // commands applied before / after the record at that index
	{
		bool resting = false;
		for (const OwnEvent& event : ownEvents)
		{
			Mdp3::QueueTracker::Command command{};
			command.IsBid = event.IsBid ? 1 : 0;
			command.SecurityID = securityId;
			command.InstrumentId = 0;
			command.Ticks = static_cast<int32_t>(tickDivider.ToTicks(event.PriceMantissa));
			command.Quantity = event.Quantity;
			command.ClientOrderId = ClientOrderId;
			command.ExchangeOrderID = exchangeOrderId;
			command.ExchangeTime = event.TransactTime;
			if (event.IsDelete)
			{
				command.Kind = Mdp3::QueueTracker::CommandKind::Disarm;
				after.emplace(event.RecordIndex + ackDelay, command);
				resting = false;
				continue;
			}
			if (!resting)
			{
				command.Kind = Mdp3::QueueTracker::CommandKind::PreArm;
				before.emplace(event.RecordIndex, command);
			}
			command.Kind = Mdp3::QueueTracker::CommandKind::Arm;
			if (ackFirst)
				before.emplace(event.RecordIndex, command);
			else
				after.emplace(event.RecordIndex + ackDelay, command);
			resting = true;
		}
	}

	// The recovery window of a packet drop or a renumbering: from the disturbance to our order's first event after it, where the tracker may only be conservative.
	const bool disturbed = dropCount > 0 || renumberFrom > 0;
	const size_t disturbanceFrom = dropCount > 0 ? dropFrom : renumberFrom;
	size_t recoveryEnd = 0;
	if (disturbed)
	{
		recoveryEnd = records.size();
		for (const OwnEvent& event : ownEvents)
			if (event.RecordIndex >= (dropCount > 0 ? dropFrom + dropCount : renumberFrom))
			{
				recoveryEnd = event.RecordIndex;
				break;
			}
	}

	// Step 4: Replay, and compare after every packet on which the independent book has us resting at a shown level.
	TruthBook truth;
	truth.SecurityId = securityId;
	if (buildsFromOrders && !truth.SeedFromOrderBookPhoto(records))
	{
		std::cerr << "no whole order-book photo of " << securityId << " in the recording: the independent book cannot know the deep levels\n";
		return 2;
	}
	if (buildsFromOrders)
		std::cout << "independent book seeded with " << truth.Orders.size() << " resting orders from the photo through packet " << truth.SeededThrough << "\n";
	uint64_t deepExact = 0, deepUnknown = 0, eventOpenRows = 0;
	uint64_t resting = 0, compared = 0, exact = 0, aheadWrong = 0, behindWrong = 0, levelDisagreements = 0, unknownAtShownLevel = 0, beforeFirstPublish = 0, deepRows = 0, complete = 0;
	uint64_t recoveryRows = 0, recoveryConservative = 0, recoveryExact = 0, recoveryOther = 0, shown = 0, comparedAfterDisturbance = 0;
	size_t inBatch = 0;
	auto apply = [&](std::multimap<size_t, Mdp3::QueueTracker::Command>& commands, size_t index)
	{
		auto range = commands.equal_range(index);
		for (auto it = range.first; it != range.second; ++it)
			builder.Queue.Apply(it->second);
	};
	for (size_t r = 0; r < records.size(); ++r)
	{
		const Record& record = records[r];
		apply(before, r);
		const bool dropped = dropCount > 0 && r >= dropFrom && r < dropFrom + dropCount && record.Kind == 0;
		if (record.Kind == 0)
		{
			if (!dropped)
				builder.OnPacket(std::span<const uint8_t>(record.Bytes.data(), record.Bytes.size()), Tools::Timestamp(static_cast<int64_t>(record.UtcNanos)));
			if (!dropped && ++inBatch >= packetsPerBatch)
			{
				builder.EndBatch();
				inBatch = 0;
			}
			truth.OnPacket(record.Bytes);
		}
		else if (record.Kind == 1)
			builder.OnSnapshotPacket(std::span<const uint8_t>(record.Bytes.data(), record.Bytes.size()), Tools::Timestamp(static_cast<int64_t>(record.UtcNanos)));
		else if (record.Kind == 2 && buildsFromOrders)
			builder.OnOrderBookSnapshotPacket(std::span<const uint8_t>(record.Bytes.data(), record.Bytes.size()), Tools::Timestamp(static_cast<int64_t>(record.UtcNanos)));
		apply(after, r);
		if (record.Kind != 0 || dropped || inBatch != 0 || builder.StaleCount() > 0)
			continue;

		int32_t truthAhead = 0, truthBehind = 0, knownTotal = 0, levelTotal = 0;
		if (!truth.Queue(exchangeOrderId, truthAhead, truthBehind, knownTotal, levelTotal))
			continue;
		const TruthOrder& ours = truth.Orders[exchangeOrderId];
		const int32_t ticks = static_cast<int32_t>(tickDivider.ToTicks(ours.PriceMantissa));
		const int32_t bookLevel = ours.IsBid ? book.Bids.GetQuantity(ticks) : book.Asks.GetQuantity(ticks);
		++resting;
		if (buildsFromOrders)
		{
			// Every order at the price is known (the photo seeded the independent book), so while the server shows the order-built book the tracker must
			// match the orders exactly, at a shown level or below the venue's ten, where only the orders know the level.
			const Mdp3::OrderBuiltBooks::Book* kept = orderBuiltBooks.Find(0);
			if (kept == nullptr || !kept->ShowsOrders || publishedAhead == INT32_MIN)
			{
				++beforeFirstPublish;
				continue;
			}
			if (kept->EventOpen)
			{
				++eventOpenRows;   // an event still open across packets: the tracker holds its settle until the event closes, the independent book is mid-event
				continue;
			}
			Data::Level venueLevels[10];
			const int32_t venueCount = (ours.IsBid ? kept->VenueBook.Bids : kept->VenueBook.Asks).Read(venueLevels, 10);
			const bool deep = venueCount == 10 && (ours.IsBid ? ticks < venueLevels[9].Ticks : ticks > venueLevels[9].Ticks);
			const bool ok = publishedAhead == truthAhead && publishedBehind == truthBehind;
			++compared;
			exact += ok ? 1 : 0;
			aheadWrong += publishedAhead != truthAhead ? 1 : 0;
			behindWrong += publishedBehind != truthBehind ? 1 : 0;
			deepRows += deep ? 1 : 0;
			deepExact += deep && ok ? 1 : 0;
			deepUnknown += deep && publishedAhead == Mdp3::QueueTracker::UnknownQuantityAhead ? 1 : 0;
			if ((verbose || !ok) && shown < 40)
			{
				++shown;
				std::cout << "record " << r << (deep ? " deep" : " shown") << " price " << static_cast<double>(ours.PriceMantissa) / 1e9 << " | orders at the price " << knownTotal << " | tracker ahead " << publishedAhead << " behind "
				          << publishedBehind << " | truth ahead " << truthAhead << " behind " << truthBehind << (ok ? "" : "   <-- MISMATCH") << "\n";
			}
			continue;
		}
		if (levelTotal < 0)
		{
			++deepRows;   // below the shown window: no level total to settle against
			continue;
		}
		if (bookLevel != levelTotal)
			++levelDisagreements;
		if (publishedAhead == INT32_MIN)
		{
			++beforeFirstPublish;
			continue;
		}
		if (knownTotal == levelTotal)
			++complete;
		const int32_t expectedRest = bookLevel - ours.Quantity - truthBehind;
		const int32_t expectedAhead = expectedRest > 0 ? expectedRest : 0;
		const bool aheadOk = publishedAhead == expectedAhead, behindOk = publishedBehind == truthBehind;

		// Inside a disturbance's recovery window the tracker may only be conservative: nobody known behind, everyone else ahead.
		if (disturbed && r >= disturbanceFrom && r < recoveryEnd)
		{
			++recoveryRows;
			if (aheadOk && behindOk)
				++recoveryExact;
			else if (publishedBehind == 0 && publishedAhead == (bookLevel - ours.Quantity > 0 ? bookLevel - ours.Quantity : 0))
				++recoveryConservative;
			else
				++recoveryOther;
			continue;
		}

		++compared;
		if (disturbed && r >= recoveryEnd)
			++comparedAfterDisturbance;
		if (publishedAhead == Mdp3::QueueTracker::UnknownQuantityAhead)
		{
			++unknownAtShownLevel;
			continue;
		}
		if (aheadOk && behindOk)
			++exact;
		if (!aheadOk)
			++aheadWrong;
		if (!behindOk)
			++behindWrong;
		if ((verbose || !(aheadOk && behindOk)) && shown < 40)
		{
			++shown;
			std::cout << "record " << r << " pkt " << ReadAt<uint32_t>(record.Bytes.data()) << " price " << static_cast<double>(ours.PriceMantissa) / 1e9 << " prio " << ours.Priority
			          << " | level " << levelTotal << " (book " << bookLevel << ", known " << knownTotal << ") | tracker ahead " << publishedAhead << " behind " << publishedBehind
			          << " | truth ahead " << expectedAhead << " behind " << truthBehind << (aheadOk && behindOk ? "" : "   <-- MISMATCH") << "\n";
		}
	}

	std::cout << "\nown events " << ownEvents.size() << ", tracker publishes " << publishes << ", moves followed " << builder.Queue.Moves << ", re-seats " << builder.Queue.Reseats << ", resets " << builder.Queue.Resets
	          << ", arrival overflows " << builder.Queue.ArrivalOverflows << ", packet gaps " << builder.PacketGaps << ", numbering restarts " << builder.NumberingRestarts << ", snapshot resyncs " << builder.SnapshotResyncs << ", independent order events " << truth.Events << "\n";
	std::cout << "packets resting " << resting << ": below the shown window " << deepRows << ", before the first publish " << beforeFirstPublish << ", level disagreements (book vs wire) " << levelDisagreements << "\n";
	std::cout << "compared " << compared << " (independent book complete on " << complete << "): exact " << exact << ", ahead wrong " << aheadWrong << ", behind wrong " << behindWrong << ", unknown at a shown level " << unknownAtShownLevel << "\n";
	if (dropCount > 0)
		std::cout << "dropped records " << dropFrom << ".." << dropFrom + dropCount - 1 << ", recovery until record " << recoveryEnd << ": " << recoveryRows << " rows, conservative " << recoveryConservative << ", exact " << recoveryExact << ", other " << recoveryOther
		          << "; compared after it " << comparedAfterDisturbance << "\n";
	if (renumberFrom > 0)
		std::cout << "renumbered from record " << renumberFrom << ", recovery until record " << recoveryEnd << ": " << recoveryRows << " rows, conservative " << recoveryConservative << ", exact " << recoveryExact << ", other " << recoveryOther
		          << "; compared after it " << comparedAfterDisturbance << "\n";
	const bool recovered = (dropCount == 0 || (builder.PacketGaps > 0 && recoveryRows > 0 && recoveryOther == 0 && comparedAfterDisturbance > 0))
	                    && (renumberFrom == 0 || (builder.NumberingRestarts == 1 && recoveryOther == 0 && comparedAfterDisturbance > 0));
	if (buildsFromOrders)
		std::cout << "of those, below the venue's ten levels " << deepRows << ": exact " << deepExact << ", unknown " << deepUnknown << "; rows inside an event still open, not compared " << eventOpenRows << "\n";
	const bool pass = resting > 0 && compared > 0 && exact == compared && levelDisagreements == 0 && recovered;
	std::cout << (pass ? "\nALL PASSED\n" : "\nFAILED\n");
	return pass ? 0 : 1;
}
