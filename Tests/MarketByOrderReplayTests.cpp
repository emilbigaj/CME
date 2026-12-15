// The order-built books on recordings of the real feed, through the real packet path: what building each instrument's book from its
// orders costs on the market-data thread, and whether the server's copy stays exactly the book the orders built. The recordings are
// replayed in order through one book builder and its order-built books, wired as the trading server wires them, with the most active
// instruments of the first recording subscribed. The order-book snapshot feed (a recording's kind 2, which Tests/record-day.sh takes
// on feed A) seeds their orders and the venue's snapshot feed (kind 1) rebuilds a stale book, each read only while needed, as the
// server reads them; the packets lost between two hourly recordings are a gap the replay recovers from as the server does. Two modes:
//   PriceLevels   the venue's 10 levels, every instrument straight through the order-built books (the server before them)
//   OrderBuilt    every instrument kept by its orders: seeded, shown once it agrees with the venue, checked at every event close
// Both are timed per incremental packet, from its arrival to the end of its batch. In the first pass of OrderBuilt, after every batch,
// each instrument the batch published that shows its order-built book is checked, unless a trade awaits its event's close: the
// server's copy must be the order-built book exactly; where the instrument's last order call also closed its event, the server's top
// levels are compared with the venue's own as well, and apart over the venue's levels the 64-tick window can hold (a venue level
// further out is beyond the server's book by design; one inside that differs is counted per instrument, the first few printed). EXACT: every
// event close of an instrument whose orders are whole is also held to the venue level for level: full depth's best levels, to the venue's
// depth, must be exactly CME's own, wherever they lie (repetitions 0 runs this checking pass alone). The instruments are read straight off the security-definition lines (tick,
// display factor, outright depth, group), so the replay needs nothing but the feed library.
//
//   MarketByOrderReplay <capture.bin>[,<capture.bin>...] <secdef.dat> [repetitions=3, 0 = the checks alone] [instruments=32, or ranks first-last] [orderSlots=262144] [width=131072] [overflow=65536]
//
// Capture format: Tests/capture.py's, read by CaptureRecording.hpp. Run it pinned to one quiet core.

#include "BookBuilder.hpp"
#include "CaptureRecording.hpp"
#include "MarketByPrice.hpp"
#include "OrderBuiltBooks.hpp"
#include "ReplayBook.hpp"
#include "Timestamp.hpp"

#include <x86intrin.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

namespace
{

using Capture::ReadAt;
using Capture::Record;

enum class Mode
{
	PriceLevels,
	OrderBuilt,
};

const char* NameOf(Mode mode) { return mode == Mode::PriceLevels ? "PriceLevels" : "OrderBuilt"; }

// One subscribed instrument as the secdef gives it.
struct Subscription
{
	int32_t SecurityId = 0;
	double TickSize = 0;
	double DisplayFactor = 0;
	int32_t MarketDepth = 10;
	std::string SecurityGroup;
	std::string Symbol;
	uint64_t Entries = 0;
};

// What the first pass of OrderBuilt saw of one instrument.
struct InstrumentTally
{
	double FirstShownSeconds = -1;   // when the server first showed its order-built book, from the replay's start
	uint64_t PublishedBatches = 0;   // batches that published it
	uint64_t ShownBatches = 0;       // of those, while the server showed its order-built book
	int32_t Disagreements = 0;       // the order-built book's own count at the end
	bool Pinned = false;
	uint64_t TopDiffersInWindow = 0;   // closed events whose top levels inside the 64-tick window were not the venue's
	double FirstDiffersSeconds = -1, LastDiffersSeconds = -1;
	uint64_t ExactChecks = 0, ExactDiffers = 0;   // closed events whose full depth's best levels were held against the venue's, and those not exactly the same
	double FirstExactDiffersSeconds = -1, LastExactDiffersSeconds = -1;
};

// What one mode's run tallies besides time.
struct Tally
{
	uint64_t Packets = 0;
	uint64_t PublishingPackets = 0;
	uint64_t CopyChecks = 0, CopyDiffers = 0;   // the server's copy against the order-built book
	uint64_t TopChecks = 0, TopAgrees = 0;      // the server's top levels against the venue's, at a closed event
	uint64_t TopAgreesInWindow = 0;             // of the checks, those agreeing over the venue's levels inside the 64-tick window
	uint64_t TopMerged = 0;                     // closed events not checked so: crossed orders the venue shows merged at the indicative price
	uint64_t CrossedInAuction = 0;                 // published order-built books whose best bid met or passed the best ask, the server told of an auction or a halt
	uint64_t CrossedOpen = 0, CrossedClosed = 0;   // the same outside one, the event still open or closed
	uint64_t ExactChecks = 0, ExactDiffers = 0;    // closed events whose full depth's best levels, to the venue's depth, were held against the venue's, and those not exactly the same
	uint64_t ExactSkipped = 0;                     // closed events not held: orders not whole, full depth invalid, or a venue book awaiting its snapshot
	uint64_t ExactMerged = 0;                      // of those differing, a crossed order-built book that is exactly the venue's once merged at the indicative price (CME's pre-open book)
	int32_t PeakOverflow = 0;
	std::vector<InstrumentTally> Instruments;
	uint64_t Switches = 0, Disagreements = 0, PreOpenMerges = 0, MergesWhileOpen = 0, Pins = 0, Restarts = 0, WholeBooks = 0;   // the order-built books' counters at the end
	uint64_t Seeds = 0, Refusals = 0, OrderResets = 0, Overflows = 0, Gaps = 0, Resyncs = 0;       // the builder's
};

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

// Whether one side's best `depth` levels are the venue's, over the venue's own range; `inWindow` stops at the first venue level the 64-tick window cannot hold.
bool TopAgrees(const Data::SideByPrice64& ours, const Mdp3::OrderBuiltBooks::VenueBook::Side& venue, int32_t depth, bool inWindow)
{
	Data::SideByPrice64::Enumerator ourEnumerator = ours.GetEnumerator();
	for (int32_t level = 0; level < depth && level < venue.Count; ++level)
	{
		if (inWindow && std::abs(venue.Levels[level].Ticks - venue.Levels[0].Ticks) >= Data::SideByPrice64::Capacity)
			return true;
		if (!ourEnumerator.MoveNext() || ourEnumerator.Current().Ticks != venue.Levels[level].Ticks || ourEnumerator.Current().Quantity != venue.Levels[level].Quantity)
			return false;
	}
	return true;
}

// One side's best levels as text, for a copy that differs.
std::string TopOf(const Data::SideByPrice64& side, int32_t depth)
{
	std::ostringstream text;
	Data::SideByPrice64::Enumerator enumerator = side.GetEnumerator();
	for (int32_t level = 0; level < depth && enumerator.MoveNext(); ++level)
		text << " " << enumerator.Current().Quantity << "@" << enumerator.Current().Ticks;
	return text.str();
}

// The venue's best levels of one side as text.
std::string TopOf(const Mdp3::OrderBuiltBooks::VenueBook::Side& side, int32_t depth)
{
	std::ostringstream text;
	for (int32_t level = 0; level < depth && level < side.Count; ++level)
		text << " " << side.Levels[level].Quantity << "@" << side.Levels[level].Ticks;
	return text.str();
}

// Whether one side's best levels in full depth are exactly the venue's, level for level, to the venue's depth. Every price between two
// venue levels is probed in full depth, so a level only one of them holds is found wherever it lies; when the venue shows fewer levels
// than its depth, `beyondTicks` more prices past its last are probed too. Says why in `why` when they differ. With `mergedAt`, the side's
// orders at that price or better are first summed into one level there, as CME shows crossed orders before the open at the indicative
// price (a side none of whose orders reach it shows as it is).
bool ExactTop(const Mdp3::OrderBuiltBooks::Book& book, bool isBid, int32_t depth, int32_t beyondTicks, std::string& why, std::optional<int32_t> mergedAt = std::nullopt)
{
	// Step 1: An empty order-built side matches only an empty venue side.
	const Data::Side side = isBid ? Data::Side::Buy : Data::Side::Sell;
	const Mdp3::OrderBuiltBooks::VenueBook::Side& venue = isBid ? book.VenueBook.Bids : book.VenueBook.Asks;
	const Data::SideByPrice64& window = isBid ? book.OrderBook.Bids : book.OrderBook.Asks;
	const int32_t step = isBid ? -1 : 1;
	if (window.IsEmpty())
	{
		why = venue.Count == 0 ? "" : "orders hold no level, the venue's best is " + std::to_string(venue.Levels[0].Quantity) + "@" + std::to_string(venue.Levels[0].Ticks);
		return venue.Count == 0;
	}

	// Step 2: A crossed book merged at one price: everything at it or better is its first level.
	int32_t ticks = window.BestTicks();
	const int32_t shown = std::min(venue.Count, depth);
	int32_t level = 0;
	if (mergedAt.has_value())
	{
		int32_t merged = 0;
		for (int32_t at = ticks; isBid ? at >= *mergedAt : at <= *mergedAt; at += step)
			merged += book.FromOrders.GetQuantity(side, at);
		if (merged > 0 && (shown == 0 || venue.Levels[0].Ticks != *mergedAt || venue.Levels[0].Quantity != merged))
		{
			why = "merged at " + std::to_string(*mergedAt) + ": orders sum " + std::to_string(merged) + ", the venue's first level " + (shown == 0 ? std::string("none") : std::to_string(venue.Levels[0].Quantity) + "@" + std::to_string(venue.Levels[0].Ticks));
			return false;
		}
		if (merged > 0)
		{
			ticks = *mergedAt + step;
			level = 1;
		}
	}

	// Step 3: Each venue level in turn: no order-built level before it, and the same quantity at it.
	for (; level < shown; ++level)
	{
		const int32_t venueTicks = venue.Levels[level].Ticks;
		for (; isBid ? ticks > venueTicks : ticks < venueTicks; ticks += step)
			if (const int32_t quantity = book.FromOrders.GetQuantity(side, ticks); quantity > 0)
			{
				why = "level " + std::to_string(level + 1) + ": orders hold " + std::to_string(quantity) + "@" + std::to_string(ticks) + " where the venue's next is " + std::to_string(venue.Levels[level].Quantity) + "@" + std::to_string(venueTicks);
				return false;
			}
		if (const int32_t quantity = book.FromOrders.GetQuantity(side, venueTicks); quantity != venue.Levels[level].Quantity)
		{
			why = "level " + std::to_string(level + 1) + ": orders hold " + std::to_string(quantity) + "@" + std::to_string(venueTicks) + ", the venue " + std::to_string(venue.Levels[level].Quantity);
			return false;
		}
		ticks = venueTicks + step;
	}

	// Step 4: A venue side short of its depth shows every level there is: none may follow in full depth.
	for (int32_t probed = 0; shown < depth && probed < beyondTicks; ++probed, ticks += step)
		if (const int32_t quantity = book.FromOrders.GetQuantity(side, ticks); quantity > 0)
		{
			why = "past the venue's " + std::to_string(shown) + " levels: orders hold " + std::to_string(quantity) + "@" + std::to_string(ticks);
			return false;
		}
	why.clear();
	return true;
}

// One replay of the recordings in one mode: each incremental packet's cycles, and apart those of the packets that published something.
void Replay(const std::vector<std::string>& capturePaths, const std::vector<Record>& firstRecords, const std::vector<Subscription>& subscriptions, Mode mode, int32_t orderSlots, int32_t orderOverflow, int32_t width, bool diagnose,
            std::vector<uint64_t>& cycles, std::vector<uint64_t>& publishingCycles, Tally& tally)
{
	// Step 1: The builder and the order-built books wired as the trading server wires them, a server book per instrument; the first pass also notes each instrument's last order call.
	const std::unique_ptr<Mdp3::BookBuilder> builder = std::make_unique<Mdp3::BookBuilder>();
	const std::unique_ptr<Mdp3::OrderBuiltBooks> orderBuiltBooksOwner = std::make_unique<Mdp3::OrderBuiltBooks>();
	Mdp3::BookBuilder& books = *builder;
	Mdp3::OrderBuiltBooks& orderBuiltBooks = *orderBuiltBooksOwner;
	std::vector<Data::MarketByPrice64> servers(subscriptions.size());
	std::vector<uint8_t> touched(subscriptions.size(), 0);
	std::vector<uint8_t> eventOpen(subscriptions.size(), 0);
	bool published = false;
	orderBuiltBooks.Publish = [&](Data::MarketByPrice& marketByPrice, std::span<uint8_t> span)
	{
		Capture::ApplyAsServer(servers[static_cast<size_t>(marketByPrice.TickHeader.InstrumentId)], marketByPrice, span);
		touched[static_cast<size_t>(marketByPrice.TickHeader.InstrumentId)] = 1;
		published = true;
	};
	orderBuiltBooks.PublishTrade = [&](const Data::Trade& trade, std::span<const uint8_t> src)
	{
		Capture::ApplyTradeAsServer(servers[static_cast<size_t>(trade.TickHeader.InstrumentId)], trade, src);
		touched[static_cast<size_t>(trade.TickHeader.InstrumentId)] = 1;
		published = true;
	};
	std::vector<Data::TradingStatus> serverStatuses(subscriptions.size(), Data::TradingStatus::Unknown);
	orderBuiltBooks.PublishGenericTick = [&serverStatuses](const Data::Tick& tick)
	{
		if (tick.TickHeader.GenericTickType == Data::GenericTickType::TradingStatus)
			serverStatuses[static_cast<size_t>(tick.TickHeader.InstrumentId)] = tick.As<Data::TradingStatusUpdate>().TradingStatus;
	};
	orderBuiltBooks.ReadPublishedBook = [&servers](int32_t instrumentId) -> const Data::MarketByPrice64& { return servers[static_cast<size_t>(instrumentId)]; };
	orderBuiltBooks.Attach(books);
	std::vector<uint8_t> closedInBatch(subscriptions.size(), 0);
	std::vector<int32_t> closedList;
	closedList.reserve(subscriptions.size());
	if (diagnose && mode == Mode::OrderBuilt)
	{
		auto attached = books.OnOrders;
		books.OnOrders = [&eventOpen, &closedInBatch, &closedList, attached](int32_t instrumentId, bool isPartial, Tools::Timestamp exchangeTimestamp, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp, std::span<const Data::Order> bids, std::span<const Data::Order> asks)
		{
			eventOpen[static_cast<size_t>(instrumentId)] = isPartial ? 1 : 0;
			if (!isPartial && closedInBatch[static_cast<size_t>(instrumentId)] == 0)
			{
				closedInBatch[static_cast<size_t>(instrumentId)] = 1;
				closedList.push_back(instrumentId);
			}
			attached(instrumentId, isPartial, exchangeTimestamp, sendingTimestamp, nicTimestamp, bids, asks);
		};
	}

	// Step 2: The subscriptions, kept by their orders in OrderBuilt.
	for (size_t i = 0; i < subscriptions.size(); ++i)
	{
		const Subscription& subscription = subscriptions[i];
		if (mode == Mode::OrderBuilt)
			orderBuiltBooks.Keep(static_cast<int32_t>(i), width);
		books.Subscribe(subscription.SecurityId, static_cast<int32_t>(i), subscription.TickSize, subscription.DisplayFactor, subscription.MarketDepth, subscription.SecurityGroup,
		                mode == Mode::OrderBuilt ? Mdp3::BookSource::Orders : Mdp3::BookSource::PriceLevels, orderSlots, orderOverflow);
	}
	tally.Instruments.assign(subscriptions.size(), InstrumentTally{});

	// Step 3: Every recording in turn, every packet in order, one per batch as a quiet feed is read; only the incremental packets are timed, the snapshot
	// feeds are read while the books need them. After a timed packet, the first pass of OrderBuilt checks what it published.
	cycles.clear();
	publishingCycles.clear();
	const uint64_t firstNanos = firstRecords.front().UtcNanos;
	int32_t differencesShown = 0;
	for (size_t fileIndex = 0; fileIndex < capturePaths.size(); ++fileIndex)
	{
		std::vector<Record> loaded;
		if (fileIndex > 0)
			loaded = Capture::Load(capturePaths[fileIndex]);
		const std::vector<Record>& records = fileIndex == 0 ? firstRecords : loaded;
		for (const Record& record : records)
		{
			const Tools::Timestamp arrived(static_cast<int64_t>(record.UtcNanos));
			const std::span<const uint8_t> datagram(record.Bytes.data(), record.Bytes.size());
			if (record.Kind != 0)
			{
				if (record.Kind == 1)
					books.OnSnapshotPacket(datagram, arrived);
				else
					books.OnOrderBookSnapshotPacket(datagram, arrived);
				continue;
			}
			published = false;
			_mm_lfence();
			const uint64_t start = __rdtsc();
			_mm_lfence();
			books.OnPacket(datagram, arrived);
			books.EndBatch();
			orderBuiltBooks.EndBatch(books);
			_mm_lfence();
			const uint64_t end = __rdtsc();
			cycles.push_back(end - start);
			++tally.Packets;
			if (published)
			{
				publishingCycles.push_back(end - start);
				++tally.PublishingPackets;
			}
			if (!diagnose || mode != Mode::OrderBuilt)
				continue;

			// The first pass's checks. Every event this batch closed: its full depth's best levels exactly the venue's, while both books are whole.
			tally.PeakOverflow = std::max(tally.PeakOverflow, books.OrderOverflowCount());
			for (const int32_t instrumentId : closedList)
			{
				const size_t i = static_cast<size_t>(instrumentId);
				closedInBatch[i] = 0;
				const Mdp3::OrderBuiltBooks::Book& book = *orderBuiltBooks.Find(instrumentId);
				if (!book.Seeded || !book.FromOrders.IsValid() || books.StaleCount() > 0)
				{
					++tally.ExactSkipped;
					continue;
				}
				InstrumentTally& instrumentTally = tally.Instruments[i];
				++tally.ExactChecks;
				++instrumentTally.ExactChecks;
				std::string why;
				const bool bidsExact = ExactTop(book, true, subscriptions[i].MarketDepth, 4096, why);
				if (bidsExact && ExactTop(book, false, subscriptions[i].MarketDepth, 4096, why))
					continue;
				const double seconds = static_cast<double>(record.UtcNanos - firstNanos) / 1e9;
				++tally.ExactDiffers;
				const bool crossed = !book.OrderBook.Bids.IsEmpty() && !book.OrderBook.Asks.IsEmpty() && book.OrderBook.Bids.BestTicks() >= book.OrderBook.Asks.BestTicks();
				const std::optional<int32_t> mergeTicks = Mdp3::OrderBuiltBooks::PreOpenMergePrice(book);
				std::string mergedWhy;
				if (mergeTicks.has_value() && ExactTop(book, true, subscriptions[i].MarketDepth, 4096, mergedWhy, mergeTicks) && ExactTop(book, false, subscriptions[i].MarketDepth, 4096, mergedWhy, mergeTicks))
				{
					++tally.ExactMerged;
					continue;
				}
				why += crossed ? (mergeTicks.has_value() ? "; crossed, and merged at " + std::to_string(*mergeTicks) + ": " + mergedWhy : "; crossed, the venue's bests not a merge of the orders") : "";
				++instrumentTally.ExactDiffers;
				instrumentTally.FirstExactDiffersSeconds = instrumentTally.FirstExactDiffersSeconds < 0 ? seconds : instrumentTally.FirstExactDiffersSeconds;
				instrumentTally.LastExactDiffersSeconds = seconds;
				if (tally.ExactDiffers - tally.ExactMerged <= 20)
					std::printf("  not exact: %s %s at %.6f s (utc ns %lu, packet %u): %s\n    orders bids:%s\n    venue  bids:%s\n    orders asks:%s\n    venue  asks:%s\n", subscriptions[i].Symbol.c_str(), bidsExact ? "asks" : "bids", seconds, record.UtcNanos,
					            ReadAt<uint32_t>(record.Bytes.data()), why.c_str(), TopOf(book.OrderBook.Bids, 10).c_str(), TopOf(book.VenueBook.Bids, 10).c_str(), TopOf(book.OrderBook.Asks, 10).c_str(), TopOf(book.VenueBook.Asks, 10).c_str());
			}
			closedList.clear();
			for (size_t i = 0; i < subscriptions.size(); ++i)
			{
				if (touched[i] == 0)
					continue;
				touched[i] = 0;
				const Mdp3::OrderBuiltBooks::Book& book = *orderBuiltBooks.Find(static_cast<int32_t>(i));
				InstrumentTally& instrumentTally = tally.Instruments[i];
				++instrumentTally.PublishedBatches;
				if (!book.ShowsOrders)
					continue;
				++instrumentTally.ShownBatches;
				if (instrumentTally.FirstShownSeconds < 0)
					instrumentTally.FirstShownSeconds = static_cast<double>(record.UtcNanos - firstNanos) / 1e9;
				if (!servers[i].Bids.IsEmpty() && !servers[i].Asks.IsEmpty() && servers[i].Bids.BestTicks() >= servers[i].Asks.BestTicks())
				{
					const bool toldAuction = Data::TradingStatuses::IsAuction(serverStatuses[i]) || serverStatuses[i] == Data::TradingStatus::Halted;
					++(toldAuction ? tally.CrossedInAuction : eventOpen[i] != 0 ? tally.CrossedOpen : tally.CrossedClosed);
					if (!toldAuction && differencesShown++ < 5)
						std::printf("  published crossed (event %s): %s at %.6f s\n    server bids:%s\n    server asks:%s\n", eventOpen[i] != 0 ? "open" : "closed", subscriptions[i].Symbol.c_str(), static_cast<double>(record.UtcNanos - firstNanos) / 1e9,
						            TopOf(servers[i].Bids, 5).c_str(), TopOf(servers[i].Asks, 5).c_str());
				}
				if (book.TradedBidsCount + book.TradedAsksCount > 0)
					continue;
				++tally.CopyChecks;
				if (!SameBook(servers[i], book.OrderBook))
				{
					++tally.CopyDiffers;
					if (differencesShown++ < 5)
						std::printf("  copy differs: %s at %.6f s\n    server bids:%s\n    orders bids:%s\n    server asks:%s\n    orders asks:%s\n", subscriptions[i].Symbol.c_str(), static_cast<double>(record.UtcNanos - firstNanos) / 1e9,
						            TopOf(servers[i].Bids, 12).c_str(), TopOf(book.OrderBook.Bids, 12).c_str(), TopOf(servers[i].Asks, 12).c_str(), TopOf(book.OrderBook.Asks, 12).c_str());
				}
				if (eventOpen[i] != 0)
					continue;
				if (Mdp3::OrderBuiltBooks::PreOpenMergePrice(book).has_value())
				{
					++tally.TopMerged;
					continue;
				}
				++tally.TopChecks;
				const int32_t depth = subscriptions[i].MarketDepth;
				tally.TopAgrees += TopAgrees(servers[i].Bids, book.VenueBook.Bids, depth, false) && TopAgrees(servers[i].Asks, book.VenueBook.Asks, depth, false) ? 1 : 0;
				const bool inWindow = TopAgrees(servers[i].Bids, book.VenueBook.Bids, depth, true) && TopAgrees(servers[i].Asks, book.VenueBook.Asks, depth, true);
				tally.TopAgreesInWindow += inWindow ? 1 : 0;
				if (!inWindow)
				{
					const double seconds = static_cast<double>(record.UtcNanos - firstNanos) / 1e9;
					++instrumentTally.TopDiffersInWindow;
					instrumentTally.FirstDiffersSeconds = instrumentTally.FirstDiffersSeconds < 0 ? seconds : instrumentTally.FirstDiffersSeconds;
					instrumentTally.LastDiffersSeconds = seconds;
				}
				if (!inWindow && differencesShown++ < 5)
					std::printf("  top differs inside the window: %s at %.6f s\n    server bids:%s\n    venue  bids:%s\n    server asks:%s\n    venue  asks:%s\n", subscriptions[i].Symbol.c_str(), static_cast<double>(record.UtcNanos - firstNanos) / 1e9,
					            TopOf(servers[i].Bids, depth).c_str(), TopOf(book.VenueBook.Bids, depth).c_str(), TopOf(servers[i].Asks, depth).c_str(), TopOf(book.VenueBook.Asks, depth).c_str());
			}
		}
	}

	// Step 4: The counters, before the builder and the books go.
	tally.Switches = orderBuiltBooks.Switches, tally.Disagreements = orderBuiltBooks.Disagreements, tally.PreOpenMerges = orderBuiltBooks.PreOpenMerges, tally.MergesWhileOpen = orderBuiltBooks.MergesWhileOpen, tally.Pins = orderBuiltBooks.Pins, tally.Restarts = orderBuiltBooks.Restarts, tally.WholeBooks = orderBuiltBooks.WholeBooks;
	tally.Seeds = books.OrderSnapshotSeeds, tally.Refusals = books.OrderSnapshotRefusals, tally.OrderResets = books.OrderResets, tally.Overflows = books.OrderTableOverflows, tally.Gaps = books.PacketGaps, tally.Resyncs = books.SnapshotResyncs;
	for (size_t i = 0; i < subscriptions.size() && mode == Mode::OrderBuilt; ++i)
	{
		tally.Instruments[i].Disagreements = orderBuiltBooks.Find(static_cast<int32_t>(i))->Disagreements;
		tally.Instruments[i].Pinned = orderBuiltBooks.Find(static_cast<int32_t>(i))->Pinned;
	}
}

// Time-stamp-counter ticks per nanosecond, measured against the steady clock.
double CyclesPerNanosecond()
{
	const auto wallStart = std::chrono::steady_clock::now();
	const uint64_t start = __rdtsc();
	while (std::chrono::steady_clock::now() - wallStart < std::chrono::milliseconds(300))
	{
	}
	const uint64_t end = __rdtsc();
	const double nanos = static_cast<double>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - wallStart).count());
	return static_cast<double>(end - start) / nanos;
}

// One percentile of sorted samples.
double Percentile(const std::vector<uint64_t>& sorted, double fraction)
{
	return static_cast<double>(sorted[std::min(sorted.size() - 1, static_cast<size_t>(fraction * static_cast<double>(sorted.size())))]);
}

// The instruments of the security definitions the recording names, by their tags: the conventional tick (969 x 9787), the display
// factor, the outright book's depth (the 264 under feed type GBX, as the server takes it), the group (1151) and the symbol (55).
std::map<int32_t, Subscription> ReadSubscriptions(const std::string& secdefPath, const std::map<int32_t, uint64_t>& entries)
{
	std::map<int32_t, Subscription> subscriptions;
	std::ifstream file(secdefPath);
	std::string line;
	while (std::getline(file, line))
	{
		Subscription subscription;
		double minPriceIncrement = 0;
		std::string feedType;
		size_t at = 0;
		while (at < line.size())
		{
			const size_t end = std::min(line.find('\x01', at), line.size());
			const std::string field = line.substr(at, end - at);
			const size_t equals = field.find('=');
			at = end + 1;
			if (equals == std::string::npos)
				continue;
			const std::string tag = field.substr(0, equals);
			const std::string value = field.substr(equals + 1);
			if (tag == "48")
				subscription.SecurityId = std::stoi(value);
			else if (tag == "55")
				subscription.Symbol = value;
			else if (tag == "969")
				minPriceIncrement = std::stod(value);
			else if (tag == "9787")
				subscription.DisplayFactor = std::stod(value);
			else if (tag == "1151")
				subscription.SecurityGroup = value;
			else if (tag == "1022")
				feedType = value;
			else if (tag == "264" && (feedType.empty() || feedType == "GBX"))
				subscription.MarketDepth = std::stoi(value);
		}
		const auto counted = entries.find(subscription.SecurityId);
		if (counted == entries.end())
			continue;
		subscription.DisplayFactor = subscription.DisplayFactor == 0 ? 1.0 : subscription.DisplayFactor;
		subscription.TickSize = minPriceIncrement * subscription.DisplayFactor;
		subscription.Entries = counted->second;
		subscriptions[subscription.SecurityId] = subscription;
	}
	return subscriptions;
}

// Count each instrument's book entries in the recording: the price levels (46) and the standalone orders (47).
std::map<int32_t, uint64_t> CountEntries(const std::vector<Record>& records)
{
	std::map<int32_t, uint64_t> entries;
	for (const Record& record : records)
	{
		if (record.Kind != 0)
			continue;
		const std::vector<uint8_t>& packet = record.Bytes;
		size_t at = 12;
		while (at + 10 <= packet.size())
		{
			const uint16_t size = ReadAt<uint16_t>(packet.data() + at);
			const uint16_t blockLength = ReadAt<uint16_t>(packet.data() + at + 2);
			const uint16_t templateId = ReadAt<uint16_t>(packet.data() + at + 4);
			if (size < 10)
				break;
			const size_t group = at + 10 + blockLength;
			if ((templateId == 46 || templateId == 47) && group + 3 <= packet.size())
			{
				const uint16_t entryLength = ReadAt<uint16_t>(packet.data() + group);
				const uint8_t count = packet[group + 2];
				const size_t securityIdOffset = templateId == 46 ? 12 : 28;
				for (uint8_t i = 0; i < count; ++i)
				{
					const size_t entry = group + 3 + static_cast<size_t>(i) * entryLength;
					if (entry + securityIdOffset + 4 > packet.size())
						break;
					++entries[ReadAt<int32_t>(packet.data() + entry + securityIdOffset)];
				}
			}
			at += size;
		}
	}
	return entries;
}

} // namespace

int main(int argc, char** argv)
{
	if (argc < 3)
	{
		std::cerr << "usage: MarketByOrderReplay <capture.bin>[,<capture.bin>...] <secdef.dat> [repetitions=3, 0 = the checks alone] [instruments=32, or ranks first-last] [orderSlots=262144] [width=131072] [overflow=65536]\n";
		return 2;
	}
	std::vector<std::string> capturePaths;
	std::stringstream pathList(argv[1]);
	for (std::string path; std::getline(pathList, path, ',');)
		capturePaths.push_back(path);
	const int32_t repetitions = argc > 3 ? std::stoi(argv[3]) : 3;
	const std::string instrumentRange = argc > 4 ? argv[4] : "32";   // the busiest N, or ranks first-last (1-based) to reach quieter instruments
	const size_t dash = instrumentRange.find('-');
	const size_t firstRank = dash == std::string::npos ? 0 : static_cast<size_t>(std::stoi(instrumentRange.substr(0, dash)) - 1);
	const size_t instrumentLimit = dash == std::string::npos ? static_cast<size_t>(std::stoi(instrumentRange)) : static_cast<size_t>(std::stoi(instrumentRange.substr(dash + 1))) - firstRank;
	const bool checksOnly = repetitions == 0;   // OrderBuilt's checking pass alone, untimed
	const int32_t orderSlots = argc > 5 ? std::stoi(argv[5]) : 1 << 18;
	const int32_t width = argc > 6 ? std::stoi(argv[6]) : Data::PriceLevelsByTicks::s_defaultWidth;
	const int32_t orderOverflow = argc > 7 ? std::stoi(argv[7]) : 1 << 16;

	// Step 1: The first recording, and its most active instruments as the security definitions describe them.
	const std::vector<Record> firstRecords = Capture::Load(capturePaths.front());
	if (firstRecords.empty())
		return 2;
	std::vector<Subscription> subscriptions;
	for (const auto& [securityId, subscription] : ReadSubscriptions(argv[2], CountEntries(firstRecords)))
		subscriptions.push_back(subscription);
	std::sort(subscriptions.begin(), subscriptions.end(), [](const Subscription& a, const Subscription& b) { return a.Entries > b.Entries; });
	const size_t defined = subscriptions.size();
	subscriptions.erase(subscriptions.begin(), subscriptions.begin() + static_cast<std::ptrdiff_t>(std::min(subscriptions.size(), firstRank)));
	subscriptions.resize(std::min(subscriptions.size(), instrumentLimit));
	if (subscriptions.empty())
	{
		std::cout << "nothing to check: " << defined << " instruments with book entries and a definition, none in ranks " << firstRank + 1 << "-" << firstRank + instrumentLimit << "\n";
		return 0;
	}
	std::cout << capturePaths.size() << " recordings, the first " << firstRecords.size() << " records over " << static_cast<double>(firstRecords.back().UtcNanos - firstRecords.front().UtcNanos) / 1e9 << " s; " << subscriptions.size()
	          << " instruments subscribed (ranks " << firstRank + 1 << "-" << firstRank + subscriptions.size() << " of " << defined << " with book entries and a definition), busiest " << subscriptions.front().Symbol << " (" << subscriptions.front().Entries << " book entries)\n";
	const double cyclesPerNanosecond = CyclesPerNanosecond();
	std::printf("time-stamp counter: %.3f GHz; %d repetitions per mode, the first discarded as warm-up when there are more; the order table has %d slots and %d overflow; full depth %d ticks wide\n\n", cyclesPerNanosecond, repetitions, orderSlots,
	            orderOverflow, width);

	// Step 2: Each mode, repeated; the first repetition checks and warms the caches, and is not counted when there are more.
	std::printf("%-12s %10s %10s | %8s %8s %8s %8s %9s | %8s %8s %8s\n", "mode", "packets", "publish", "mean", "p50", "p90", "p99", "p99.9", "pub.mean", "pub.p50", "pub.p99");
	double meanOf[2] = {};
	for (Mode mode : {Mode::PriceLevels, Mode::OrderBuilt})
	{
		if (checksOnly && mode == Mode::PriceLevels)
			continue;
		std::vector<uint64_t> all, publishing, cycles, publishingCycles;
		Tally tally, counted, diagnosed;
		for (int32_t repetition = 0; repetition < std::max(1, repetitions); ++repetition)
		{
			tally = Tally{};
			Replay(capturePaths, firstRecords, subscriptions, mode, orderSlots, orderOverflow, width, /*diagnose*/ repetition == 0, cycles, publishingCycles, tally);
			if (repetition == 0)
				diagnosed = tally;
			if (repetition == 0 && repetitions > 1)
				continue;
			all.insert(all.end(), cycles.begin(), cycles.end());
			publishing.insert(publishing.end(), publishingCycles.begin(), publishingCycles.end());
			counted = tally;
		}
		std::sort(all.begin(), all.end());
		std::sort(publishing.begin(), publishing.end());
		double sum = 0;
		for (uint64_t value : all)
			sum += static_cast<double>(value);
		double publishingSum = 0;
		for (uint64_t value : publishing)
			publishingSum += static_cast<double>(value);
		meanOf[static_cast<size_t>(mode)] = sum / static_cast<double>(all.size()) / cyclesPerNanosecond;
		std::printf("%-12s %10lu %10lu | %8.0f %8.0f %8.0f %8.0f %9.0f | %8.0f %8.0f %8.0f\n", NameOf(mode), counted.Packets, counted.PublishingPackets, meanOf[static_cast<size_t>(mode)], Percentile(all, 0.5) / cyclesPerNanosecond,
		            Percentile(all, 0.9) / cyclesPerNanosecond, Percentile(all, 0.99) / cyclesPerNanosecond, Percentile(all, 0.999) / cyclesPerNanosecond, publishingSum / static_cast<double>(publishing.size()) / cyclesPerNanosecond,
		            Percentile(publishing, 0.5) / cyclesPerNanosecond, Percentile(publishing, 0.99) / cyclesPerNanosecond);
		std::printf("  packet gaps %lu, venue books rebuilt %lu\n", diagnosed.Gaps, diagnosed.Resyncs);
		if (mode != Mode::OrderBuilt)
			continue;

		// Step 3: What the first pass of OrderBuilt saw: the hand-overs, the copy, the venue, and each instrument.
		std::printf("  order-built books: %lu switches to the order-built book, %lu disagreements, %lu closes crossed and merged by the venue (%lu of them after the server was told Open, shown as the venue's), %lu pinned, %lu channel restarts asked, %lu published whole\n", diagnosed.Switches,
		            diagnosed.Disagreements, diagnosed.PreOpenMerges, diagnosed.MergesWhileOpen, diagnosed.Pins, diagnosed.Restarts, diagnosed.WholeBooks);
		std::printf("  orders: %lu instruments seeded from a photo, %lu photos refused, %lu instrument resets, %lu table overflows; the overflow map held at most %d orders\n", diagnosed.Seeds, diagnosed.Refusals, diagnosed.OrderResets, diagnosed.Overflows, diagnosed.PeakOverflow);
		std::printf("  the server's copy after a batch, no trade awaiting its close: %lu of %lu exactly the order-built book\n", diagnosed.CopyChecks - diagnosed.CopyDiffers, diagnosed.CopyChecks);
		std::printf("  its top levels at a closed event: %lu of %lu exactly the venue's; %lu over the venue's levels inside the 64-tick window; %lu crossed orders the venue shows merged, not compared\n", diagnosed.TopAgrees, diagnosed.TopChecks, diagnosed.TopAgreesInWindow, diagnosed.TopMerged);
		std::printf("  published crossed: %lu in an auction or a halt the server was told of; outside one, %lu with the event still open, %lu at a close\n", diagnosed.CrossedInAuction, diagnosed.CrossedOpen, diagnosed.CrossedClosed);
		std::printf("  EXACT: full depth's best levels at a closed event, to the venue's depth: %lu of %lu exactly the venue's (%lu differ: %lu crossed and exact once merged at the indicative price, %lu unexplained); %lu closes not held (orders not whole, full depth invalid, or a venue book awaiting its snapshot)\n",
		            diagnosed.ExactChecks - diagnosed.ExactDiffers, diagnosed.ExactChecks, diagnosed.ExactDiffers, diagnosed.ExactMerged, diagnosed.ExactDiffers - diagnosed.ExactMerged, diagnosed.ExactSkipped);
		std::printf("  %-12s %12s %12s %10s\n", "instrument", "first shown", "published", "shown");
		for (size_t i = 0; i < subscriptions.size(); ++i)
		{
			const InstrumentTally& instrumentTally = diagnosed.Instruments[i];
			std::printf("  %-12s %11.1fs %12lu %9.1f%%%s%s\n", subscriptions[i].Symbol.c_str(), instrumentTally.FirstShownSeconds, instrumentTally.PublishedBatches,
			            instrumentTally.PublishedBatches == 0 ? 0.0 : 100.0 * static_cast<double>(instrumentTally.ShownBatches) / static_cast<double>(instrumentTally.PublishedBatches), instrumentTally.Pinned ? "  pinned" : "",
			            instrumentTally.Disagreements > 0 ? ("  disagreed " + std::to_string(instrumentTally.Disagreements)).c_str() : "");
			if (instrumentTally.TopDiffersInWindow > 0)
				std::printf("  %-12s %lu closed events differ inside the window, %.6f s to %.6f s\n", "", instrumentTally.TopDiffersInWindow, instrumentTally.FirstDiffersSeconds, instrumentTally.LastDiffersSeconds);
			if (instrumentTally.ExactDiffers > 0)
				std::printf("  %-12s EXACT: %lu of %lu closed events not exactly the venue's, %.6f s to %.6f s\n", "", instrumentTally.ExactDiffers, instrumentTally.ExactChecks, instrumentTally.FirstExactDiffersSeconds, instrumentTally.LastExactDiffersSeconds);
		}
	}
	if (!checksOnly)
		std::printf("\nadded per incremental packet (mean): %.0f ns building from orders over the venue's 10 levels (%.2fx)\n", meanOf[1] - meanOf[0], meanOf[1] / meanOf[0]);
	return 0;
}
