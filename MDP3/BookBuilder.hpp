#pragma once

// Turns a channel's incremental market-data messages into the trading server's book and trade
// ticks, for subscribed instruments. One builder per channel, driven by the segment's
// market-data thread; everything here is single-threaded. Book updates arrive as absolute level
// states grouped into match events that may span messages and packets; level changes gather per
// instrument and publish at the end of each batch of packets, never waiting for the next packet:
// CME finishes an instrument's 10-level change inside one packet, and what an open event still
// owes is mostly its empty closing message (measured on ES, equity index and grains, 2026-12-06).
// An open event's instrument is held back only while a trade's restated prices await their book
// message, or while its book looks crossed; the close still settles it either way. The published
// tick keys levels by price with absolute quantities, zero removing the level. Trades publish
// as the trade summary is read, ahead of the book message that tells the same change: one trade per
// instrument and aggressor, one level per price, and the trading server takes its lots off the book
// at once. A traded price the event's book message does not restate (an implied or hidden fill)
// is restated here at its pre-trade quantity, so the book never keeps a reduction the venue never made.
//
// Prices arrive as nine-decimal mantissas and leave as tick counts through the order path's
// per-instrument scale; instrument lookup is a binary search over a small sorted array, no
// hashing or allocation past subscription. Correctness comes from the snapshot feed: every
// instrument starts stale (incrementals dropped) until a snapshot rebuilds its book whole
// (through the same update path, with removals for levels it no longer shows) and hands over its
// update sequence. A packet-sequence gap or channel reset marks everything stale and reruns
// recovery; bulk window-edge deletes expand against the current book into per-level removals.
//
// An instrument subscribed with its book source set to Orders also has its resting orders kept (the channel's OrderTable)
// from the order-level entries CME sends beside the price levels (on the book message for the top of the book, on the
// standalone order-book message below it), and hands each match event's market-by-order events to the owner ahead of
// its market-by-price tick: the full-depth input the server aggregates into a deeper book. The 10-level
// market-by-price book keeps being built and published exactly as before, so the owner always has the venue's own
// book to check the deeper one against and to fall back to. A packet gap or channel reset forgets the orders and
// tells the owner, since what was lost cannot be replayed from the price levels. The orders already resting when the
// table began (at subscription, or after a gap or reset) come from CME's order-book snapshot feed: each instrument takes
// its photo once, as of a packet the table has followed every order change since, and the owner is told when its
// orders are whole; until then the deeper book misses the orders nobody has touched since we joined.

#include "PacketWalker.hpp"
#include "OrderTable.hpp"
#include "QueueTracker.hpp"
#include "Mdp3Sbe.hpp"
#include "TickDivision.hpp"
#include "Tick.hpp"        // Data::MarketByPrice / Trade / Level / TickHeader
#include "GenericTick.hpp" // Data::TradingStatus and the generic tick records (status, implied matching, session change, price limit)
#include "Timestamp.hpp"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <vector>

namespace Mdp3
{

// Where an instrument's published book comes from: CME's 10-level price book alone, or its orders as well (full depth, for a deeper book).
enum class BookSource : uint8_t
{
	PriceLevels = 0,
	Orders = 1,
};

class BookBuilder
{
	// The most price levels one match event can touch per side of one instrument (window shift or bulk delete).
	// One match event can span several packets — a fast-market sweep carries far more level changes
	// than any single datagram. Sized to the trading server's own apply buffer (128 per side): what
	// still does not fit forces a snapshot resync rather than silently corrupting the book.
	static constexpr int32_t MaxLevelsPerEvent = 128;

	// A snapshot rebuild can carry a full side plus removals for everything the book held.
	static constexpr int32_t MaxTickLevels = 80;

	// The most prices one published trade carries: the server's own limit for the book change a trade makes. More in one message start another trade.
	static constexpr int32_t MaxTradeLevels = Data::Trade::s_deltaLevelsCapacity;

	// One subscribed instrument: its exchange identity, the server's id, and the price scale.
	struct Instrument
	{
		int32_t SecurityID = 0;
		int32_t InstrumentId = 0;
		Schema::TickDivision TickDivider;   // exact price-mantissa -> tick conversion for this instrument
		int32_t MarketDepth = 10;         // the venue's book window (secdef tag 264); levels shifted past it are implicitly gone
		BookSource Source = BookSource::PriceLevels;   // Orders: its order table is kept and its orders published
		uint32_t LastRptSeq = 0;          // the instrument's own update sequence (resync anchor)
		bool Synced = false;              // false until a snapshot has rebuilt this book
		uint32_t BookPhotoFromPacketSeqNum = UINT32_MAX;   // the oldest packet a usable book photo may reflect, the one its book went stale in, as every change since is gathered; unset until the next packet walked
		Tools::String8 SecurityGroup;                                       // CME tag 1151: what a group-scoped status message names
		Data::TradingStatus TradingStatus = Data::TradingStatus::Unknown;   // last state published; only transitions go out
		uint32_t TradingStatusPacketSeqNum = 0;   // the channel packet the status applied is as of: a live status message's own packet, or the last one a snapshot reflects; an older one is refused
		bool IsImpliedMatching = false;           // last implied-matching state published (the server's header starts false); only a switch goes out
		int32_t UpperTicksBound = INT32_MAX;      // the daily price band last published, each side on its own (the server's header starts unbounded); only a side that moved goes out
		int32_t LowerTicksBound = INT32_MIN;
		uint32_t PriceLimitPacketSeqNum = 0;      // the channel packet the band applied is as of, refused when older, as the status is
		Tools::Timestamp LastExchangeTimestamp;   // the latest exchange time handed to the owner: its book silently refuses a book change or trade stamped older
		bool OrdersSeeded = false;                // kept by its orders: an order-book photo has filled in the orders resting before the table began
		uint32_t OrderPhotoFromPacketSeqNum = UINT32_MAX;   // the oldest packet a usable photo may reflect, as every order change since is in the table; unset until the next packet walked
		uint32_t OrderPhotoPacketSeqNum = 0;      // the photo being read: the packet it reflects, and the chunk expected next (0 = none)
		uint32_t OrderPhotoNextChunk = 0;
	};

	// One level state gathered while an instrument awaits its snapshot: the absolute state a live
	// change gave a price, and the change's own stream number, so seeding can tell whether the
	// snapshot photo already contains it.
	struct RecoveryLevel
	{
		int32_t Ticks = 0;
		int32_t Quantity = 0;
		uint32_t RptSeq = 0;
	};

	// Everything gathered for one instrument while it awaits its snapshot. The snapshot is a photo
	// of the book at one stream position; the changes that keep arriving while we wait are exactly
	// the messages a drop-and-reseed would otherwise lose forever, so they are held here (latest
	// state per price) and replayed over the photo at seeding. CoversFromRptSeq guards the seeding:
	// every book change at or after that number is held, so a photo older than it has a hole and is
	// refused in favour of the next cycle's.
	struct Recovery
	{
		RecoveryLevel Bids[MaxLevelsPerEvent];
		RecoveryLevel Asks[MaxLevelsPerEvent];
		int32_t BidsCount = 0;
		int32_t AsksCount = 0;
		uint32_t CoversFromRptSeq = 0;   // 0 = gathered from the moment the book went stale
		uint32_t HighestRptSeq = 0;      // the highest stream number seen while stale, any entry kind

		void Clear()
		{
			BidsCount = 0;
			AsksCount = 0;
			CoversFromRptSeq = 0;
			HighestRptSeq = 0;
		}
	};

	// The absolute level changes gathered for one instrument during the current match event (latest state per price wins).
	struct Pending
	{
		Data::Level Bids[MaxLevelsPerEvent];
		Data::Level Asks[MaxLevelsPerEvent];
		int32_t BidsCount = 0;
		int32_t AsksCount = 0;
		uint64_t TransactTime = 0;
		bool Dirty = false;       // on the dirty list: touched, and its event not yet closed and published
		bool Committed = false;   // every touch since then closed with an end-of-event flag, so the gathered state is whole
		bool AwaitingBook = false;     // a trade restated prices the event's book message has not followed yet: published now, the trade would look undone
		bool PublishedEarly = false;   // part of the open event already went out at an earlier batch end
		bool OrdersOpen = false;       // order events of this instrument already went to the owner as part of an update still open: the close owes it a closing call
		bool OrdersTraded = false;     // the event traded an instrument kept by its orders: the close owes the owner a closing call, to restate the traded prices on the book it built
		bool NewUntrimmed[2] = {false, false};   // [ask, bid]: a new level arrived since the side was last trimmed, so CME's book may have dropped its bottom

		// Forget the event: its gathered levels and every flag.
		void Clear()
		{
			BidsCount = 0;
			AsksCount = 0;
			NewUntrimmed[0] = false;
			NewUntrimmed[1] = false;
			Dirty = false;
			Committed = false;
			AwaitingBook = false;
			PublishedEarly = false;
			OrdersOpen = false;
			OrdersTraded = false;
		}
		Data::TradingStatus TradingStatus = Data::TradingStatus::Unknown;   // the instrument's state when the event closed; publishing waits for the packet end, and a status message later in the same packet must not judge it
	};

	std::vector<Instrument> _instruments;   // in subscription order — slots stay stable
	std::vector<Pending> _pending;          // parallel to _instruments
	std::vector<Recovery> _recovery;        // parallel to _instruments
	std::vector<std::unique_ptr<OrderEvents>> _orderEvents;   // parallel to _instruments; empty for a price-level-only instrument
	std::unique_ptr<OrderTable> _orderTable;   // the channel's resting orders (CME numbers them channel-wide), made with the first instrument kept by its orders
	int32_t _orderSubscriptions = 0;        // how many instruments keep their orders: the order entries are read only when some do (or the queue tracker wants them)
	// The subscription gate every packet entry passes through: a fixed-width id array compared in one
	// pass (two 512-bit compares at this width), so a miss — 99.7% of entries on a busy channel — costs
	// about a nanosecond and never mispredicts. Empty lanes hold an id no instrument can have.
	static constexpr int32_t MaxSubscriptions = 32;
	alignas(64) int32_t _securityIds[MaxSubscriptions];
	int32_t _slots[MaxSubscriptions];
	std::vector<int32_t> _dirty;            // which instruments the current batch touched
	Tools::Timestamp _batchSendingTimestamp;   // the last packet's times, stamped on what the batch publishes
	Tools::Timestamp _batchNicTimestamp;
	uint32_t _batchPackets = 0;             // packets walked since the last EndBatch

	// The published tick is assembled here — big enough for a snapshot rebuild on both sides.
	alignas(Data::MarketByPrice) uint8_t _tickBuffer[static_cast<size_t>(Data::MarketByPrice::SizeOf(MaxLevelsPerEvent, MaxLevelsPerEvent))]{};
	// The published trade is assembled here: the trade, then its levels.
	alignas(8) uint8_t _tradeBuffer[static_cast<size_t>(Data::Trade::SizeOf(MaxTradeLevels))]{};

	// Recovery state: the channel's packet sequence, and how many instruments await a snapshot.
	uint32_t _lastPacketSeqNum = 0;
	uint64_t _lastPacketSendingTime = 0;   // its send time: a lower number sent later is the channel restarting, not a late copy
	int32_t _staleCount = 0;
	int32_t _unseededCount = 0;              // instruments kept by their orders still awaiting their order-book photo
	bool _photoAnchorPending = false;        // a book went stale, or orders were forgotten or first kept: the packet being walked anchors their photos

public:
	// Every gate lane starts holding an id the exchange never issues, so an unsubscribed entry can only ever miss.
	BookBuilder()
	{
		std::fill(_securityIds, _securityIds + MaxSubscriptions, INT32_MIN);
		std::fill(_slots, _slots + MaxSubscriptions, -1);
	}

	// Each finished book update and each trade (the whole message as bytes); the owner wires these to the server for broadcast.
	std::function<void(Data::MarketByPrice&, std::span<uint8_t>)> OnMarketByPrice;
	std::function<void(const Data::Trade&, std::span<const uint8_t>)> OnTrade;
	// Each exchange status of a subscribed instrument as a generic tick: a trading-status transition, implied matching switched, a new
	// session, a price limit that moved. The owner wires it to the server's OnGenericTick.
	std::function<void(const Data::Tick&)> OnGenericTick;
	// Each match event's order events for an instrument kept by its orders, per side, ahead of the event's market-by-price tick
	// (handed over in place, for the owner to apply straight to its book); `isPartial` marks a piece of an event too large to
	// gather whole or still open at a batch end, and a later call closes it: an event that went out in part, or traded, always ends
	// with a closing call, even one carrying no events.
	std::function<void(int32_t instrumentId, bool isPartial, Tools::Timestamp exchangeTimestamp, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp, std::span<const Data::Order> bids, std::span<const Data::Order> asks)> OnOrders;
	// An instrument's orders were forgotten (a packet gap or channel reset): whatever the owner built from them is void until a snapshot seeds it again.
	std::function<void(int32_t instrumentId)> OnMarketByOrderReset;
	// An instrument's orders are whole: its order-book photo was taken, and the owner's book built from its orders holds every resting order from here.
	std::function<void(int32_t instrumentId)> OnMarketByOrderSeeded;

	// Queue positions of our own working orders, fed from the same walk and settled after each book flush.
	QueueTracker Queue;

	// Wired by the owner: the authoritative book's current levels for one side (best first), for expanding bulk deletes and emitting removals.
	std::function<int32_t(int32_t instrumentId, bool isBid, Data::Level* levels, int32_t capacity)> ReadSide;
	// Wired by the owner: the same book's quantity at one price, for restating a traded price at what it held before the trade.
	std::function<int32_t(int32_t instrumentId, bool isBid, int32_t ticks)> ReadQuantity;

	// Counters for judgement: how the recovery machinery has been exercised.
	uint64_t PacketGaps = 0;        // channel packet-sequence gaps (each marks everything stale)
	uint64_t NumberingRestarts = 0; // the channel numbering from 1 again (each starts the channel over)
	uint64_t SnapshotResyncs = 0;   // books rebuilt from the snapshot feed
	uint64_t StaleGathered = 0;     // book changes gathered while awaiting a snapshot, replayed over it
	uint64_t GapResyncs = 0;        // books resynced because an instrument's update numbers jumped — something it needed never arrived
	uint64_t BulkDeletes = 0;       // window-edge bulk deletes expanded and applied
	uint64_t StatusChanges = 0;     // trading-status messages seen (instrument- or group-scoped)
	uint64_t StatusTransitions = 0; // trading-status transitions actually published
	uint64_t OverflowResyncs = 0;   // books resynced because one event carried more levels than Pending holds
	uint64_t CrossedResyncs = 0;    // books resynced because bid and ask crossed — a phantom at the touch, whatever put it there
	uint64_t UnrepresentablePrices = 0;   // levels, orders and trades left out because their price is too far from zero for a 32-bit tick count
	uint64_t OrderResets = 0;       // order tables forgotten after a gap or channel reset
	uint64_t OrderRestarts = 0;     // the channel's orders started over at the owner's request (a book built from them disagreed with the venue's)
	uint64_t OrderTableOverflows = 0;   // the order table's overflow map filled (the channel's orders start over)
	uint64_t OrderSnapshotSeeds = 0;    // instruments whose orders an order-book photo made whole
	uint64_t OrderSnapshotRefusals = 0; // order-book photos refused: older than the table, ahead of the live feed, or a chunk out of order
	uint64_t EarlyPublishes = 0;    // books published at a batch end while their event was still open
	uint64_t EarlyFollowUps = 0;    // of those, events whose close still changed price levels: the early book was not the final one

	// Register an instrument (cold, between packets); slots stay stable so a new subscription never disturbs existing pending events.
	void Subscribe(int32_t securityId, int32_t instrumentId, double tickSize, double displayFactor, int32_t marketDepth = 10, const std::string& securityGroup = "", BookSource source = BookSource::PriceLevels, int32_t orderSlots = 1 << 18, int32_t orderOverflowCapacity = 1 << 16)
	{
		if (_instruments.size() == static_cast<size_t>(MaxSubscriptions))
			throw std::runtime_error("BookBuilder: channel already holds " + std::to_string(MaxSubscriptions) + " subscriptions (raise MaxSubscriptions)");
		Instrument instrument;
		instrument.SecurityID = securityId;
		instrument.InstrumentId = instrumentId;
		instrument.TickDivider = Schema::TickDivision::FromDisplayTick(tickSize, displayFactor);
		instrument.MarketDepth = marketDepth;
		instrument.SecurityGroup = Tools::String8(securityGroup);
		instrument.Source = source;
		_instruments.push_back(instrument);
		_orderEvents.push_back(source == BookSource::Orders ? std::make_unique<OrderEvents>() : nullptr);
		if (source == BookSource::Orders && _orderTable == nullptr)
			_orderTable = std::make_unique<OrderTable>(orderSlots, orderOverflowCapacity);   // the first kept instrument sizes the channel's table
		_orderSubscriptions += source == BookSource::Orders ? 1 : 0;
		if (source == BookSource::Orders)
		{
			++_unseededCount;   // its resting orders unknown until its order-book photo
			_orderTable->SetTombstoning(true);
		}
		++_staleCount;   // stale until its first snapshot
		_photoAnchorPending = true;
		_pending.push_back(Pending{});
		_recovery.push_back(Recovery{});
		const int32_t slot = static_cast<int32_t>(_instruments.size()) - 1;
		_securityIds[slot] = securityId;
		_slots[slot] = slot;
		_dirty.reserve(_instruments.size());
	}

	// Consume one datagram: gather book changes, publish trades, flush the book at each end of event (`nicTimestamp` = wire arrival on our side).
	void OnPacket(std::span<const uint8_t> datagram, Tools::Timestamp nicTimestamp)
	{
		// Step 1: Frame the packet and police the sequence; a gap marks every book stale, late or repeated packets are dropped. A lower
		// number sent later is the channel numbering from 1 again (CME's weekly and Saturday restarts): every book and update number
		// before it is void, exactly as a channel-reset message says — and that message, when CME sends one, is inside a packet the
		// old numbering would have thrown away — so it starts the channel over and counting begins again here.
		PacketWalker walker(datagram);
		if (!walker.Valid())
			return;
		const uint32_t sequenceNumber = walker.Header().MsgSeqNum;
		const uint64_t sendingTime = walker.Header().SendingTime;
		const Tools::Timestamp sendingTimestamp(static_cast<int64_t>(sendingTime));
		if (IsNumberingRestart(_lastPacketSeqNum, _lastPacketSendingTime, sequenceNumber, sendingTime))
		{
			++NumberingRestarts;
			std::cout << "BookBuilder: packet numbering restarted (" << sequenceNumber << " after " << _lastPacketSeqNum << ") — clearing books.\n";
			ResetChannel(sendingTimestamp, nicTimestamp);
			_lastPacketSeqNum = 0;
		}
		if (_lastPacketSeqNum != 0 && sequenceNumber <= _lastPacketSeqNum)
			return;
		if (_lastPacketSeqNum != 0 && sequenceNumber != _lastPacketSeqNum + 1)
		{
			++PacketGaps;
			StaleAll();
		}
		_lastPacketSeqNum = sequenceNumber;
		_lastPacketSendingTime = sendingTime;

		// Step 2: Walk the messages; any kind can carry the end-of-event flag, which commits the books the
		// event touched. Publishing waits for the packet end so a packet carrying several events on one
		// instrument yields one tick with the final state: everything in the buffer is already history,
		// and a strategy woken twice in the same microsecond only wastes the first reaction.
		auto endEvent = [&]
		{
			for (const int32_t slot : _dirty)
			{
				Pending& pending = _pending[static_cast<size_t>(slot)];
				if (pending.Committed)
					continue;   // closed by an earlier event; a status since then is not this event's
				EarlyFollowUps += pending.PublishedEarly && pending.BidsCount + pending.AsksCount > 0 ? 1 : 0;   // levels between the early publish and this close
				pending.Committed = true;
				pending.TradingStatus = _instruments[static_cast<size_t>(slot)].TradingStatus;
			}
		};
		MessageView message;
		while (walker.TryNext(message))
		{
			switch (message.TemplateId)
			{
				case MDIncrementalRefreshBook::TemplateId:
				{
					const MDIncrementalRefreshBook& book = *message.As<MDIncrementalRefreshBook>();
					MDIncrementalRefreshBookGroups groups = MDIncrementalRefreshBookGroups::Of(book);
					Sbe::GroupReader<MDIncrementalRefreshBook_NoMDEntries> entries = groups.NoMDEntries();
					for (uint16_t i = 0; i < entries.Count(); ++i)
						GatherLevel(entries[i], book.TransactTime);
					if (Queue.HasOrders() || _orderSubscriptions > 0)
						FeedOrderEntries(groups, entries, book.TransactTime, sendingTimestamp, nicTimestamp);
					if (book.MatchEventIndicator.EndOfEvent())
						endEvent();
					break;
				}
				case MDIncrementalRefreshOrderBook::TemplateId:
				{
					const MDIncrementalRefreshOrderBook& orderBook = *message.As<MDIncrementalRefreshOrderBook>();
					if (Queue.HasOrders() || _orderSubscriptions > 0)
						FeedStandaloneOrderEntries(orderBook, sendingTimestamp, nicTimestamp);
					if (orderBook.MatchEventIndicator.EndOfEvent())
						endEvent();
					break;
				}
				case MDIncrementalRefreshTradeSummary::TemplateId:
				{
					const MDIncrementalRefreshTradeSummary& summary = *message.As<MDIncrementalRefreshTradeSummary>();
					PublishTrades(summary, sendingTimestamp, nicTimestamp);
					if (summary.MatchEventIndicator.EndOfEvent())
						endEvent();
					break;
				}
				case ChannelReset::TemplateId:
				{
					std::cout << "BookBuilder: channel reset — clearing books.\n";
					ResetChannel(sendingTimestamp, nicTimestamp);
					break;
				}
				case SecurityStatus::TemplateId:
				{
					const SecurityStatus& status = *message.As<SecurityStatus>();
					++StatusChanges;
					// CME's no-cancel window before an open arrives as an event on a pre-open status; it is a state of its own.
					const Data::TradingStatus tradingStatus = status.SecurityTradingEvent == SecurityTradingEvent::NoCancel ? Data::TradingStatus::AuctionNoCancel : ToTradingStatus(status.SecurityTradingStatus);
					const Tools::Timestamp exchangeTimestamp(static_cast<int64_t>(status.TransactTime));

					// A named instrument governs only itself; a null id governs every subscribed instrument of its group on this channel — which is how the daily pre-open, open and close transitions arrive.
					if (status.SecurityID != INT32_MAX)
					{
						const int32_t slot = Get(status.SecurityID);
						if (slot >= 0)
							ApplyStatus(slot, tradingStatus, status.SecurityTradingEvent, exchangeTimestamp, sendingTimestamp, nicTimestamp);
						break;
					}
					const Tools::String8 securityGroup(status.SecurityGroup.ToString());
					for (int32_t slot = 0; slot < static_cast<int32_t>(_instruments.size()); ++slot)
						if (_instruments[static_cast<size_t>(slot)].SecurityGroup == securityGroup)
							ApplyStatus(slot, tradingStatus, status.SecurityTradingEvent, exchangeTimestamp, sendingTimestamp, nicTimestamp);
					break;
				}
				case MDIncrementalRefreshVolume::TemplateId:
				{
					const MDIncrementalRefreshVolume& volume = *message.As<MDIncrementalRefreshVolume>();
					for (const MDIncrementalRefreshVolume_NoMDEntries& entry : MDIncrementalRefreshVolumeGroups::Of(volume).NoMDEntries())
						AccountRptSeq(entry.SecurityID, entry.RptSeq);
					if (volume.MatchEventIndicator.EndOfEvent())
						endEvent();
					break;
				}
				case MDIncrementalRefreshDailyStatistics::TemplateId:
				{
					const MDIncrementalRefreshDailyStatistics& statistics = *message.As<MDIncrementalRefreshDailyStatistics>();
					for (const MDIncrementalRefreshDailyStatistics_NoMDEntries& entry : MDIncrementalRefreshDailyStatisticsGroups::Of(statistics).NoMDEntries())
						AccountRptSeq(entry.SecurityID, entry.RptSeq);
					if (statistics.MatchEventIndicator.EndOfEvent())
						endEvent();
					break;
				}
				case MDIncrementalRefreshLimitsBanding::TemplateId:
				{
					const MDIncrementalRefreshLimitsBanding& banding = *message.As<MDIncrementalRefreshLimitsBanding>();
					for (const MDIncrementalRefreshLimitsBanding_NoMDEntries& entry : MDIncrementalRefreshLimitsBandingGroups::Of(banding).NoMDEntries())
					{
						AccountRptSeq(entry.SecurityID, entry.RptSeq);
						const int32_t slot = Get(entry.SecurityID);
						if (slot >= 0)   // the message names no trading date
							PublishPriceLimits(slot, entry.HighLimitPrice, entry.LowLimitPrice, Tools::Timestamp(0), Tools::Timestamp(static_cast<int64_t>(banding.TransactTime)), sendingTimestamp, nicTimestamp, _lastPacketSeqNum);
					}
					if (banding.MatchEventIndicator.EndOfEvent())
						endEvent();
					break;
				}
				case MDIncrementalRefreshSessionStatistics::TemplateId:
				{
					const MDIncrementalRefreshSessionStatistics& statistics = *message.As<MDIncrementalRefreshSessionStatistics>();
					for (const MDIncrementalRefreshSessionStatistics_NoMDEntries& entry : MDIncrementalRefreshSessionStatisticsGroups::Of(statistics).NoMDEntries())
						AccountRptSeq(entry.SecurityID, entry.RptSeq);
					if (statistics.MatchEventIndicator.EndOfEvent())
						endEvent();
					break;
				}
				default:
					break;   // long-quantity variants (fixed income only) and administrative messages
			}
		}

		// Step 3: Books gone stale and orders forgotten or first kept during or before this packet are followed from it on, so a photo of this packet or a later one misses nothing.
		if (_photoAnchorPending)
			AnchorPhotos(sequenceNumber);

		// Step 4: Nothing is published here. The owner drains every packet the adapter has queued and then
		// calls EndBatch once, so a burst of packets yields one tick per instrument: every state but the
		// last is already history by the time it could be read.
		_batchSendingTimestamp = sendingTimestamp;
		_batchNicTimestamp = nicTimestamp;
		++_batchPackets;
	}

	// Close a batch of packets: publish every touched book once, stamped with the last packet's times, then settle the
	// queue tracker against the books whose events closed. An instrument still inside an event that straddles into the
	// next packet publishes what it has now but stays carried, so the queue tracker settles it only at the close.
	void EndBatch()
	{
		if (_batchPackets == 0)
			return;
		_batchPackets = 0;
		Flush(_batchSendingTimestamp, _batchNicTimestamp);
		if (!Queue.HasOrders())
			return;
		int32_t withheld[MaxSubscriptions];   // the instruments Flush carried: their events are still open
		int32_t withheldCount = 0;
		for (const int32_t slot : _dirty)
			withheld[withheldCount++] = _instruments[static_cast<size_t>(slot)].SecurityID;
		Queue.OnEndOfEvent(std::span<const int32_t>(withheld, static_cast<size_t>(withheldCount)));
	}

	// How many subscribed instruments still await a snapshot rebuild.
	int32_t StaleCount() const { return _staleCount; }

	// How many instruments kept by their orders still await their order-book photo: the owner reads the order-book snapshot feed while any do.
	int32_t UnseededCount() const { return _unseededCount; }

	// How many long-lived orders (and tombstones) the order table's overflow map holds now: its fill against the capacity subscribed.
	int32_t OrderOverflowCount() const { return _orderTable == nullptr ? 0 : _orderTable->OverflowCount(); }

	// Start the channel's orders over at the owner's request, between batches: every kept instrument is told its orders are void and awaits its order-book photo again.
	void RestartOrders()
	{
		++OrderRestarts;
		ForgetOrders();
	}

	// Consume one datagram of the book snapshot feed: rebuild any still-stale instrument whose full refresh appears (cheap when none is stale).
	void OnSnapshotPacket(std::span<const uint8_t> datagram, Tools::Timestamp nicTimestamp)
	{
		if (_staleCount > 0)
			TakePhotos<SnapshotFullRefresh>(datagram, nicTimestamp, &BookBuilder::RebuildFromSnapshot);
	}

	// Consume one datagram of the order-book snapshot feed: seed any instrument still awaiting its orders whose order-book photo appears (cheap when none awaits).
	// That feed's full refreshes show the top level only (every one of 124 thousand sides on 318, 2026-12-07 05:00 CT), so they never rebuild a book.
	void OnOrderBookSnapshotPacket(std::span<const uint8_t> datagram, Tools::Timestamp nicTimestamp)
	{
		if (_unseededCount > 0)
			TakePhotos<SnapshotFullRefreshOrderBook>(datagram, nicTimestamp, &BookBuilder::SeedFromOrderSnapshot);
	}

private:
	// Hand every photo of one kind in a snapshot datagram to its handler, which takes only the instruments still awaiting it.
	template <typename Photo>
	void TakePhotos(std::span<const uint8_t> datagram, Tools::Timestamp nicTimestamp, void (BookBuilder::*take)(const Photo&, Tools::Timestamp, Tools::Timestamp))
	{
		PacketWalker walker(datagram);
		if (!walker.Valid())
			return;
		const Tools::Timestamp sendingTimestamp(static_cast<int64_t>(walker.Header().SendingTime));
		MessageView message;
		while (walker.TryNext(message))
			if (message.TemplateId == Photo::TemplateId)
				(this->*take)(*message.As<Photo>(), sendingTimestamp, nicTimestamp);
	}

	// The subscription slot for an exchange id, or -1 if not subscribed: every lane is compared and the hit selected, no branch and no chase.
	int32_t Get(int32_t securityId) const
	{
		int32_t slot = -1;
		for (int32_t lane = 0; lane < MaxSubscriptions; ++lane)
			slot = (_securityIds[lane] == securityId) ? _slots[lane] : slot;
		return slot;
	}

	// A price's tick count, or none when it lies too far from zero for a 32-bit count (a resting order no book can hold: Micro EUR/USD's ask at 30,000,000
	// on 2025-03-09). Every such level, order and trade is left out and counted, as the backtest's converter leaves it out (agreed with the Databento session).
	std::optional<int32_t> TicksOf(const Instrument& instrument, int64_t priceMantissa)
	{
		const int64_t ticks = instrument.TickDivider.ToTicks(priceMantissa);
		if (ticks == static_cast<int32_t>(ticks))
			return static_cast<int32_t>(ticks);
		if (++UnrepresentablePrices == 1)
			std::cout << "BookBuilder: SecurityID " << instrument.SecurityID << " named a price too far from zero for a 32-bit tick count (mantissa " << priceMantissa << "); such levels, orders and trades are left out.\n";
		return std::nullopt;
	}

	// Gather one book-level change into its instrument's pending event state.
	void GatherLevel(const MDIncrementalRefreshBook_NoMDEntries& entry, uint64_t transactTime)
	{
		const int32_t slot = Get(entry.SecurityID);
		if (slot < 0)
			return;
		Instrument& instrument = _instruments[static_cast<size_t>(slot)];
		Pending& pending = _pending[static_cast<size_t>(slot)];
		Recovery& recovery = _recovery[static_cast<size_t>(slot)];

		// Step 1: Real bid/offer levels build the book; every other entry kind (implied levels, resets)
		// still consumes the instrument's stream numbers, so it is accounted before being skipped.
		const bool isBid = entry.MDEntryType == MDEntryTypeBook::Bid;
		if (!isBid && entry.MDEntryType != MDEntryTypeBook::Offer)
		{
			BumpRptSeq(instrument, recovery, entry.RptSeq);
			return;
		}

		const bool isBulkDelete = entry.MDUpdateAction == MDUpdateAction::DeleteThru || entry.MDUpdateAction == MDUpdateAction::DeleteFrom;
		const std::optional<int32_t> priceTicks = isBulkDelete ? std::optional<int32_t>(static_cast<int32_t>(instrument.TickDivider.ToTicks(entry.MDEntryPx.Mantissa))) : TicksOf(instrument, entry.MDEntryPx.Mantissa);
		if (!priceTicks.has_value())
		{
			BumpRptSeq(instrument, recovery, entry.RptSeq);
			return;   // a level no book can hold is left out; its update number is still consumed
		}
		const int32_t ticks = *priceTicks;

		// Step 2: While the book awaits its snapshot, gather instead of dropping: the snapshot is a photo
		// at one stream position, and the changes arriving now are exactly what the photo will not hold.
		// A bulk delete cannot be gathered faithfully (a range over a book we do not trust), so the
		// gathered range restarts after it and only a photo that already contains it may seed.
		if (!instrument.Synced)
		{
			++StaleGathered;
			recovery.HighestRptSeq = std::max(recovery.HighestRptSeq, entry.RptSeq);
			if (isBulkDelete)
			{
				recovery.BidsCount = 0;
				recovery.AsksCount = 0;
				recovery.CoversFromRptSeq = entry.RptSeq + 1;
				return;
			}
			FoldRecovery(recovery, isBid, ticks, entry.MDUpdateAction == MDUpdateAction::Delete ? 0 : entry.MDEntrySize, entry.RptSeq);
			return;
		}

		// Step 3: The continuity audit. A duplicate is skipped; a jump past the expected number means
		// messages this instrument needed never arrived — the book cannot be trusted, so this change
		// starts the gathered range and the snapshot re-seeds from under it.
		if (entry.RptSeq <= instrument.LastRptSeq)
			return;
		if (entry.RptSeq != instrument.LastRptSeq + 1)
		{
			MarkStale(instrument, GapResyncs, "update numbers jumped");
			++StaleGathered;
			recovery.HighestRptSeq = entry.RptSeq;
			if (isBulkDelete)
			{
				recovery.CoversFromRptSeq = entry.RptSeq + 1;
				return;
			}
			recovery.CoversFromRptSeq = entry.RptSeq;
			FoldRecovery(recovery, isBid, ticks, entry.MDUpdateAction == MDUpdateAction::Delete ? 0 : entry.MDEntrySize, entry.RptSeq);
			return;
		}
		instrument.LastRptSeq = entry.RptSeq;

		// Step 4: A bulk delete clears everything at or beyond one price toward the top (delete-thru) or bottom (delete-from); expand against pending and current book into per-level removals.
		if (entry.MDUpdateAction == MDUpdateAction::DeleteThru || entry.MDUpdateAction == MDUpdateAction::DeleteFrom)
		{
			++BulkDeletes;
			if (!TrimBeforeRemoval(instrument, pending, isBid))
				return;
			const bool towardTop = entry.MDUpdateAction == MDUpdateAction::DeleteThru;
			auto inRange = [&](int32_t levelTicks)
			{
				const bool better = isBid ? levelTicks >= ticks : levelTicks <= ticks;
				return towardTop ? better : !better || levelTicks == ticks;
			};
			Data::Level* pendingLevels = isBid ? pending.Bids : pending.Asks;
			int32_t& pendingCount = isBid ? pending.BidsCount : pending.AsksCount;
			for (int32_t i = 0; i < pendingCount; ++i)
				if (inRange(pendingLevels[i].Ticks))
					pendingLevels[i].Quantity = 0;
			if (ReadSide)
			{
				Data::Level current[MaxTickLevels];
				const int32_t currentCount = ReadSide(instrument.InstrumentId, isBid, current, MaxTickLevels);
				for (int32_t i = 0; i < currentCount; ++i)
					if (inRange(current[i].Ticks) && !FoldPending(pending, isBid, current[i].Ticks, 0))
					{
						MarkStale(instrument, OverflowResyncs, "bulk delete overflowed the event");
						return;
					}
			}
			MarkDirty(slot, pending, transactTime);
			pending.AwaitingBook = false;
			return;
		}

		// Step 5: The level's new absolute state (zero when deleted) folded into the pending side; an
		// event too large to gather is not applied piecemeal — the snapshot rebuilds the whole book.
		const int32_t quantity = entry.MDUpdateAction == MDUpdateAction::Delete ? 0 : entry.MDEntrySize;
		if (entry.MDUpdateAction == MDUpdateAction::Delete && !TrimBeforeRemoval(instrument, pending, isBid))
			return;
		if (!FoldPending(pending, isBid, ticks, quantity))
		{
			MarkStale(instrument, OverflowResyncs, "the event overflowed the pending side");
			return;
		}
		MarkDirty(slot, pending, transactTime);
		pending.AwaitingBook = false;   // the venue's own state for this instrument has arrived; any restatement left is the event's final word
		pending.NewUntrimmed[isBid ? 1 : 0] |= entry.MDUpdateAction == MDUpdateAction::New;
	}

	// CME's book is positional: a new level in a full side pushed its bottom off the moment it arrived, and CME never mentions that level again. Before a
	// removal could make room for it, the side is trimmed to the venue's depth as it stands (the best prices after several new levels are the same however
	// often it is trimmed between them); the event's end trims the rest (NQH7 2026-12-08, a 1-lot at 107505). False when the trim sent the book to its snapshot.
	bool TrimBeforeRemoval(Instrument& instrument, Pending& pending, bool isBid)
	{
		bool& newUntrimmed = pending.NewUntrimmed[isBid ? 1 : 0];
		if (!newUntrimmed)
			return true;
		newUntrimmed = false;
		int32_t bestTicks = 0;
		bool hasBest = false;
		TrimBeyondDepth(instrument, pending, isBid, bestTicks, hasBest);
		return instrument.Synced;
	}

	// Fold one absolute level state into the pending side (the latest state per price wins). False when
	// the side is full: a fold that cannot land MUST NOT be dropped silently — a lost removal is a
	// phantom level for the rest of the session — so the caller sends the book back to its snapshot.
	bool FoldPending(Pending& pending, bool isBid, int32_t ticks, int32_t quantity)
	{
		Data::Level* levels = isBid ? pending.Bids : pending.Asks;
		int32_t& count = isBid ? pending.BidsCount : pending.AsksCount;
		for (int32_t i = 0; i < count; ++i)
		{
			if (levels[i].Ticks == ticks)
			{
				levels[i].Quantity = quantity;
				return true;
			}
		}
		if (count >= MaxLevelsPerEvent)
			return false;
		levels[count++] = Data::Level{ticks, quantity};
		return true;
	}

	// Send one instrument back to its snapshot: the book can no longer be trusted, and the snapshot
	// feed rebuilds it within its cycle — a few seconds of a held book instead of a corrupt one.
	void MarkStale(Instrument& instrument, uint64_t& reasonCounter, const char* reason)
	{
		if (!instrument.Synced)
			return;
		instrument.Synced = false;
		instrument.BookPhotoFromPacketSeqNum = UINT32_MAX;
		_photoAnchorPending = true;
		++_staleCount;
		++reasonCounter;
		Queue.OnStale(instrument.SecurityID);
		std::cout << "BookBuilder: SecurityID " << instrument.SecurityID << " resyncing from snapshot (" << reason << ").\n";
	}

	// Hold the absolute state one live change gave one price while its book awaits a snapshot; the
	// latest state per price wins. On overflow the gathered range restarts at this change — the
	// seeding guard then refuses any photo from before the restart, so nothing is silently skipped.
	void FoldRecovery(Recovery& recovery, bool isBid, int32_t ticks, int32_t quantity, uint32_t rptSeq)
	{
		RecoveryLevel* levels = isBid ? recovery.Bids : recovery.Asks;
		int32_t& count = isBid ? recovery.BidsCount : recovery.AsksCount;
		for (int32_t i = 0; i < count; ++i)
		{
			if (levels[i].Ticks == ticks)
			{
				levels[i].Quantity = quantity;
				levels[i].RptSeq = rptSeq;
				return;
			}
		}
		if (count >= MaxLevelsPerEvent)
		{
			recovery.BidsCount = 0;
			recovery.AsksCount = 0;
			recovery.CoversFromRptSeq = rptSeq;
		}
		RecoveryLevel* side = isBid ? recovery.Bids : recovery.Asks;
		int32_t& sideCount = isBid ? recovery.BidsCount : recovery.AsksCount;
		side[sideCount++] = RecoveryLevel{ticks, quantity, rptSeq};
	}

	// Account one stream number that carries no book state to fold — a trade, a statistic, an entry
	// kind we do not build. These consume the same per-instrument numbering as book changes, so the
	// continuity audit must see them or it would mistake a settlement update for loss. False when
	// the number was already seen; a jump past the expected number means messages this instrument
	// needed never arrived, and its book goes back to the snapshot.
	bool BumpRptSeq(Instrument& instrument, Recovery& recovery, uint32_t rptSeq)
	{
		if (!instrument.Synced)
		{
			recovery.HighestRptSeq = std::max(recovery.HighestRptSeq, rptSeq);
			return true;   // an event is still real while the book recovers; only the dedupe is suspended
		}
		if (rptSeq <= instrument.LastRptSeq)
			return false;
		if (rptSeq != instrument.LastRptSeq + 1)
		{
			MarkStale(instrument, GapResyncs, "update numbers jumped");
			recovery.CoversFromRptSeq = rptSeq + 1;   // book changes from the next number onward are gathered; this one held no book state
			recovery.HighestRptSeq = rptSeq;
			return true;
		}
		instrument.LastRptSeq = rptSeq;
		return true;
	}

	// The stream accounting for a statistics entry: resolve the instrument and bump.
	void AccountRptSeq(int32_t securityId, uint32_t rptSeq)
	{
		const int32_t slot = Get(securityId);
		if (slot < 0)
			return;
		BumpRptSeq(_instruments[static_cast<size_t>(slot)], _recovery[static_cast<size_t>(slot)], rptSeq);
	}

	// Note the instrument as touched by the current match event.
	void MarkDirty(int32_t slot, Pending& pending, uint64_t transactTime)
	{
		pending.TransactTime = transactTime;
		pending.PublishedEarly = pending.PublishedEarly && !pending.Committed;   // a touch after a close starts a new event: what went out early was the last one's
		pending.Committed = false;   // a new touch reopens the instrument until its event closes
		if (!pending.Dirty)
		{
			pending.Dirty = true;
			_dirty.push_back(slot);
		}
	}

	// Mark every instrument stale: their books take nothing until snapshots rebuild them.
	// Start the channel over: empty every book (removals through the same update path), mark every book stale so each is rebuilt from the snapshot feed, and forget any gathered recovery — the update numbers restart with the channel, so the old range means nothing.
	void ResetChannel(Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp)
	{
		for (size_t slot = 0; slot < _instruments.size(); ++slot)
			EmitRemovalsOnly(static_cast<int32_t>(slot), sendingTimestamp, nicTimestamp);
		StaleAll();
		for (Recovery& recovery : _recovery)
			recovery.Clear();
		for (Instrument& instrument : _instruments)
			instrument.TradingStatusPacketSeqNum = 0;   // the numbering starts over, and the next snapshot's packets are counted in the new one
	}

	void StaleAll()
	{
		ForgetOrders();
		for (Instrument& instrument : _instruments)
		{
			_staleCount += instrument.Synced ? 1 : 0;
			instrument.Synced = false;
			instrument.BookPhotoFromPacketSeqNum = UINT32_MAX;   // a book already awaiting its photo lost changes too: only a photo from here on holds them
		}
		_photoAnchorPending = true;
		Queue.OnStaleAll();
	}

	// The exchange's session state as the library's full list names it (the C# report's P79 table). Unknown is never published: NoChange (103) marks a message
	// carrying only an event, and CME's workup states (201, 202) have no state of ours, so the instrument keeps what it had.
	static Data::TradingStatus ToTradingStatus(Mdp3::SecurityTradingStatus securityTradingStatus)
	{
		switch (securityTradingStatus)
		{
			case Mdp3::SecurityTradingStatus::ReadyToTrade:            return Data::TradingStatus::Open;
			case Mdp3::SecurityTradingStatus::Close:                   return Data::TradingStatus::Closed;
			case Mdp3::SecurityTradingStatus::NotAvailableForTrading:  return Data::TradingStatus::NotAvailableForTrading;
			case Mdp3::SecurityTradingStatus::PostClose:               return Data::TradingStatus::PostClose;
			case Mdp3::SecurityTradingStatus::PreOpen:                 return Data::TradingStatus::PreOpen;
			case Mdp3::SecurityTradingStatus::NewPriceIndication:      return Data::TradingStatus::NewPriceIndication;
			case Mdp3::SecurityTradingStatus::PreCross:                return Data::TradingStatus::PreCross;
			case Mdp3::SecurityTradingStatus::Cross:                   return Data::TradingStatus::Cross;
			case Mdp3::SecurityTradingStatus::TradingHalt:             return Data::TradingStatus::Halted;
			default:                                                   return Data::TradingStatus::Unknown;
		}
	}

	// Hand one generic tick record to the owner, through the tick view every record shares.
	template <typename GenericTickRecord>
	void PublishGenericTick(const GenericTickRecord& genericTickRecord)
	{
		static_assert(sizeof(GenericTickRecord) == sizeof(Data::Tick));
		if (OnGenericTick)
			OnGenericTick(*reinterpret_cast<const Data::Tick*>(&genericTickRecord));
	}

	// One instrument's status message: its state, then the event it carried. A new session restarts the statistics; implied matching goes out only when it switches.
	void ApplyStatus(int32_t slot, Data::TradingStatus tradingStatus, SecurityTradingEvent securityTradingEvent, Tools::Timestamp exchangeTimestamp, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp)
	{
		// Step 1: The state, as of this packet.
		PublishTradingStatus(slot, tradingStatus, exchangeTimestamp, sendingTimestamp, nicTimestamp, _lastPacketSeqNum);

		// Step 2: The event.
		Instrument& instrument = _instruments[static_cast<size_t>(slot)];
		if (securityTradingEvent == SecurityTradingEvent::ResetStatistics)
		{
			PublishGenericTick(Data::TradingSessionChangeUpdate{.TickHeader = Data::TickHeader::NewGenericTick(Data::GenericTickType::TradingSessionChange, instrument.InstrumentId, exchangeTimestamp, sendingTimestamp, nicTimestamp)});
			return;
		}
		const bool isImpliedMatching = securityTradingEvent == SecurityTradingEvent::ImpliedMatchingON;
		if ((isImpliedMatching || securityTradingEvent == SecurityTradingEvent::ImpliedMatchingOFF) && isImpliedMatching != instrument.IsImpliedMatching)
		{
			instrument.IsImpliedMatching = isImpliedMatching;
			PublishGenericTick(Data::ImpliedMatchingStatusUpdate{.TickHeader = Data::TickHeader::NewGenericTick(Data::GenericTickType::ImpliedMatchingStatus, instrument.InstrumentId, exchangeTimestamp, sendingTimestamp, nicTimestamp), .IsImpliedMatching = isImpliedMatching});
		}
	}

	// Publish one slot's trading status, only when it moved: the owner writes a shared-memory byte and a broadcast tick per call, and a strategy waiting on a transition must not wake for a restatement.
	// A status as of an older channel packet than the one applied is refused: the snapshot feed cycles behind the live one, so a photo taken in pre-open can arrive
	// after the open and would otherwise put the instrument back into an auction nothing will ever end. Packets, not times: a snapshot's own time is the
	// instrument's last book event, which for a quiet contract can predate a status change the photo already shows. Equal packets are accepted, since one
	// packet can carry two transitions and its own order is the truth, and a snapshot that reflects the status's packet already contains it.
	void PublishTradingStatus(int32_t slot, Data::TradingStatus tradingStatus, Tools::Timestamp exchangeTimestamp, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp, uint32_t asOfPacketSeqNum)
	{
		Instrument& instrument = _instruments[static_cast<size_t>(slot)];
		if (tradingStatus == Data::TradingStatus::Unknown || asOfPacketSeqNum < instrument.TradingStatusPacketSeqNum)
			return;
		instrument.TradingStatusPacketSeqNum = asOfPacketSeqNum;
		if (tradingStatus == instrument.TradingStatus)
			return;
		instrument.TradingStatus = tradingStatus;
		++StatusTransitions;
		PublishGenericTick(Data::TradingStatusUpdate{.TickHeader = Data::TickHeader::NewGenericTick(Data::GenericTickType::TradingStatus, instrument.InstrumentId, exchangeTimestamp, sendingTimestamp, nicTimestamp), .TradingStatus = tradingStatus});
	}

	// Publish one slot's daily price band, each side that moved as its own record (Buy the upper limit, Sell the lower), a side CME sends empty, or at a price no
	// 32-bit tick count holds, as no bound. A band as of an older channel packet than the one applied is refused, as the status is: the snapshot feed cycles behind.
	void PublishPriceLimits(int32_t slot, Mdp3::PRICENULL9 highLimitPrice, Mdp3::PRICENULL9 lowLimitPrice, Tools::Timestamp tradingDate, Tools::Timestamp exchangeTimestamp, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp, uint32_t asOfPacketSeqNum)
	{
		// Step 1: Only the newest band.
		Instrument& instrument = _instruments[static_cast<size_t>(slot)];
		if (asOfPacketSeqNum < instrument.PriceLimitPacketSeqNum)
			return;
		instrument.PriceLimitPacketSeqNum = asOfPacketSeqNum;

		// Step 2: Each side that moved, in grid ticks.
		const auto publishSide = [&](Mdp3::PRICENULL9 limitPrice, int32_t noBoundTicks, Data::Side side, int32_t& publishedTicks)
		{
			const int32_t ticks = limitPrice.Mantissa == INT64_MAX ? noBoundTicks : TicksOf(instrument, limitPrice.Mantissa).value_or(noBoundTicks);
			if (ticks == publishedTicks)
				return;
			publishedTicks = ticks;
			Data::PriceLimitUpdate priceLimitUpdate{.StatisticHeader = Data::StatisticHeader{.TickHeader = Data::TickHeader::NewGenericTick(Data::GenericTickType::PriceLimit, instrument.InstrumentId, exchangeTimestamp, sendingTimestamp, nicTimestamp), .TradingDate = tradingDate}, .Ticks = ticks, .Side = side};
			PublishGenericTick(priceLimitUpdate);
		};
		publishSide(highLimitPrice, INT32_MAX, Data::Side::Buy, instrument.UpperTicksBound);
		publishSide(lowLimitPrice, INT32_MIN, Data::Side::Sell, instrument.LowerTicksBound);
	}

	// Rebuild one stale instrument's book from its full refresh (snapshot levels plus removals for what it no longer shows), then sync at its update sequence.
	void RebuildFromSnapshot(const SnapshotFullRefresh& snapshot, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp)
	{
		// Step 1: Only subscribed instruments still awaiting their snapshot.
		const int32_t slot = Get(snapshot.SecurityID);
		if (slot < 0)
			return;
		Instrument& instrument = _instruments[static_cast<size_t>(slot)];
		if (instrument.Synced)
			return;

		// Step 1b: The photo also states the instrument's session state — the right answer for a late joiner, and free, since the message is already in hand.
		// It is as of the last incremental packet the photo reflects: a pre-open photo sent after the open reflects an earlier packet than the open's, and PublishTradingStatus refuses it.
		// The photo cannot show the no-cancel window (an event on a pre-open status, not a state), so a pre-open photo leaves that window standing.
		// Its price band likewise, with the trading date it names (days since 1970, at UTC midnight).
		const Tools::Timestamp snapshotTimestamp(static_cast<int64_t>(snapshot.TransactTime));
		const Data::TradingStatus snapshotStatus = ToTradingStatus(snapshot.MDSecurityTradingStatus);
		const bool keepsNoCancel = snapshotStatus == Data::TradingStatus::PreOpen && instrument.TradingStatus == Data::TradingStatus::AuctionNoCancel;
		PublishTradingStatus(slot, keepsNoCancel ? Data::TradingStatus::AuctionNoCancel : snapshotStatus, snapshotTimestamp, sendingTimestamp, nicTimestamp, snapshot.LastMsgSeqNumProcessed);
		const Tools::Timestamp tradingDate(snapshot.TradeDate == UINT16_MAX ? int64_t{0} : int64_t{snapshot.TradeDate} * 86'400'000'000'000);
		PublishPriceLimits(slot, snapshot.HighLimitPrice, snapshot.LowLimitPrice, tradingDate, snapshotTimestamp, sendingTimestamp, nicTimestamp, snapshot.LastMsgSeqNumProcessed);

		// Step 2: Gather the snapshot's book levels (the order path's tick scale) per side.
		Data::Level bidLevels[MaxTickLevels];
		Data::Level askLevels[MaxTickLevels];
		int32_t bidsCount = 0;
		int32_t asksCount = 0;
		for (const SnapshotFullRefresh_NoMDEntries& entry : SnapshotFullRefreshGroups::Of(snapshot).NoMDEntries())
		{
			const bool isBid = entry.MDEntryType == MDEntryType::Bid;
			if (!isBid && entry.MDEntryType != MDEntryType::Offer)
				continue;
			Data::Level* side = isBid ? bidLevels : askLevels;
			int32_t& count = isBid ? bidsCount : asksCount;
			const std::optional<int32_t> ticks = TicksOf(instrument, entry.MDEntryPx.Mantissa);
			if (ticks.has_value() && count < MaxTickLevels / 2)
				side[count++] = Data::Level{*ticks, entry.MDEntrySize};
		}

		// Step 3: The photo was taken at stream position RptSeq; replay the gathered live changes the
		// photo cannot contain. A photo older than the gathered range has a hole between the two —
		// refuse it and take a later cycle's. States are absolute, so replay is overwrite-by-price.
		// The range starts at the packet the book went stale in (a gap, an overflowed event, the first
		// packet walked), or later at a jumped update number: a photo from before either is refused.
		Recovery& recovery = _recovery[static_cast<size_t>(slot)];
		if (snapshot.LastMsgSeqNumProcessed < instrument.BookPhotoFromPacketSeqNum || recovery.CoversFromRptSeq > snapshot.RptSeq + 1)
			return;
		for (const bool isBid : {true, false})
		{
			const RecoveryLevel* gathered = isBid ? recovery.Bids : recovery.Asks;
			const int32_t gatheredCount = isBid ? recovery.BidsCount : recovery.AsksCount;
			Data::Level* side = isBid ? bidLevels : askLevels;
			int32_t& count = isBid ? bidsCount : asksCount;
			for (int32_t g = 0; g < gatheredCount; ++g)
			{
				if (gathered[g].RptSeq <= snapshot.RptSeq)
					continue;   // the photo already contains this state
				bool found = false;
				for (int32_t k = 0; k < count && !found; ++k)
					if (side[k].Ticks == gathered[g].Ticks)
					{
						side[k].Quantity = gathered[g].Quantity;
						found = true;
					}
				if (found)
					continue;
				if (count >= MaxTickLevels)
					return;   // no room to replay faithfully; keep gathering and take the next cycle's photo
				side[count++] = Data::Level{gathered[g].Ticks, gathered[g].Quantity};
			}
		}

		// Step 4: Removals: whatever the book holds that the snapshot no longer shows.
		if (ReadSide)
		{
			for (const bool isBid : {true, false})
			{
				Data::Level current[MaxTickLevels];
				const int32_t currentCount = ReadSide(instrument.InstrumentId, isBid, current, MaxTickLevels);
				Data::Level* side = isBid ? bidLevels : askLevels;
				int32_t& count = isBid ? bidsCount : asksCount;
				for (int32_t i = 0; i < currentCount; ++i)
				{
					bool inSnapshot = false;
					for (int32_t k = 0; k < count && !inSnapshot; ++k)
						inSnapshot = side[k].Ticks == current[i].Ticks;
					if (!inSnapshot && count < MaxTickLevels)
						side[count++] = Data::Level{current[i].Ticks, 0};
				}
			}
		}

		// Step 5: Lay the tick out and publish it (an all-zero-level snapshot publishes nothing), stamped with the photo's own time: the snapshot packet's
		// send time is later than the live events that follow the photo, and the owner's book would refuse every one of them as older.
		EmitTick(instrument, Tools::Timestamp(static_cast<int64_t>(snapshot.TransactTime)), sendingTimestamp, nicTimestamp, bidLevels, bidsCount, askLevels, asksCount, /*allowEmpty*/ false);

		// Step 6: Drop any half-gathered stale event and sync — at the photo's position or the highest
		// gathered number, whichever the book now actually reflects.
		Pending& pending = _pending[static_cast<size_t>(slot)];
		pending.BidsCount = 0;
		pending.AsksCount = 0;
		instrument.LastRptSeq = std::max(snapshot.RptSeq, recovery.HighestRptSeq);
		recovery.Clear();
		instrument.Synced = true;
		--_staleCount;
		++SnapshotResyncs;
	}

	// The exchange time to stamp on what goes to the owner for one instrument: never older than the last one handed over. The owner's book refuses an
	// older book change or trade without a word, so a book change gathered before a trade published mid-packet, or a live event after a snapshot photo, would be lost.
	static Tools::Timestamp Stamp(Instrument& instrument, Tools::Timestamp exchangeTimestamp)
	{
		instrument.LastExchangeTimestamp = std::max(instrument.LastExchangeTimestamp, exchangeTimestamp);
		return instrument.LastExchangeTimestamp;
	}

	// Lay one market-by-price tick out in the shared buffer (header, bids, asks) and hand it to the owner; the sole publish funnel, `allowEmpty` true lets a dirty zero-level slot still close an event.
	void EmitTick(Instrument& instrument, Tools::Timestamp exchangeTimestamp, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp, const Data::Level* bids, int32_t bidsCount, const Data::Level* asks, int32_t asksCount, bool allowEmpty)
	{
		Data::MarketByPrice& tick = *reinterpret_cast<Data::MarketByPrice*>(_tickBuffer);
		tick.TickHeader = Data::TickHeader
		{
			.TickType = Data::TickType::MarketByPriceUpdate, .InstrumentId = instrument.InstrumentId, .ExchangeTimestamp = Stamp(instrument, exchangeTimestamp), .SendingTimestamp = sendingTimestamp, .NicTimestamp = nicTimestamp,
		};
		tick.BidsCount = bidsCount;
		tick.AsksCount = asksCount;
		std::memcpy(Data::MarketByPrice::GetBidsPtr(&tick), bids, sizeof(Data::Level) * static_cast<size_t>(bidsCount));
		std::memcpy(Data::MarketByPrice::GetAsksPtr(&tick), asks, sizeof(Data::Level) * static_cast<size_t>(asksCount));
		if (OnMarketByPrice && (allowEmpty || bidsCount + asksCount > 0))
			OnMarketByPrice(tick, std::span<uint8_t>(_tickBuffer, static_cast<size_t>(tick.SizeOf())));
	}

	// Publish removals for everything an instrument's book currently holds (a channel reset).
	void EmitRemovalsOnly(int32_t slot, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp)
	{
		Instrument& instrument = _instruments[static_cast<size_t>(slot)];
		if (!ReadSide)
			return;
		Data::Level current[MaxTickLevels];
		Data::Level askRemovals[MaxTickLevels];
		const int32_t bidsCount = ReadSide(instrument.InstrumentId, true, current, MaxTickLevels);
		for (int32_t i = 0; i < bidsCount; ++i)
			current[i].Quantity = 0;
		const int32_t asksCount = ReadSide(instrument.InstrumentId, false, askRemovals, MaxTickLevels);
		for (int32_t i = 0; i < asksCount; ++i)
			askRemovals[i].Quantity = 0;
		EmitTick(instrument, sendingTimestamp, sendingTimestamp, nicTimestamp, current, bidsCount, askRemovals, asksCount, /*allowEmpty*/ false);
		instrument.LastRptSeq = 0;
	}

	// Publish every touched instrument and clear what it published. One whose event closed resets; one whose event is still open
	// publishes what it has now and stays dirty for the close, unless its trade restatements await the book message or its book
	// looks crossed, in which case it waits whole for the close.
	void Flush(Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp)
	{
		size_t carried = 0;
		for (const int32_t slot : _dirty)
		{
			Instrument& instrument = _instruments[static_cast<size_t>(slot)];
			Pending& pending = _pending[static_cast<size_t>(slot)];
			const bool closed = pending.Committed;

			// Step 1: An open event whose trade has restated prices waits for its book message: the server already took the trade's lots,
			// and publishing the restatement now would put them back until the next packet.
			if (!closed && pending.AwaitingBook)
			{
				_dirty[carried++] = slot;
				continue;
			}

			// Step 2: The order events go first, so the owner holds both books when the price tick arrives; an open event's are partial. A close
			// with no events left still goes out when part of the event went before it or the event traded, so the owner always sees the close.
			OrderEvents* orderEvents = _orderEvents[static_cast<size_t>(slot)].get();
			if (orderEvents != nullptr && (orderEvents->Any() || (closed && (pending.OrdersOpen || pending.OrdersTraded))))
				EmitOrders(slot, /*isPartial*/ !closed, Tools::Timestamp(static_cast<int64_t>(pending.TransactTime)), sendingTimestamp, nicTimestamp);

			// Step 3: Enforce the venue's window. An insert that pushes the bottom level out carries no
			// delete for it — the shift is the removal — so any merged level past the window is emitted as one.
			int32_t bestBidTicks = 0;
			int32_t bestAskTicks = 0;
			bool hasBid = false;
			bool hasAsk = false;
			TrimBeyondDepth(instrument, pending, true, bestBidTicks, hasBid);
			TrimBeyondDepth(instrument, pending, false, bestAskTicks, hasAsk);

			// Step 4: Only continuous trading matches every cross the moment it forms, so only there is a crossed or
			// locked book a phantom at the touch — whatever caused it, publishing it would hand the strategy an
			// arbitrage that does not exist: hold the last good book and resync. In pre-open, a halt, or a state not
			// yet known, orders rest unmatched and a crossed book is the real one, so it publishes. An open event
			// crossed so far is judged at its close instead: the rest of the event may still uncross it.
			const Data::TradingStatus tradingStatus = closed ? pending.TradingStatus : instrument.TradingStatus;
			if (tradingStatus == Data::TradingStatus::Open && hasBid && hasAsk && bestBidTicks >= bestAskTicks)
			{
				if (!closed)
				{
					_dirty[carried++] = slot;
					continue;
				}
				MarkStale(instrument, CrossedResyncs, "bid and ask crossed");
				pending.Clear();
				continue;
			}

			// Step 5: Assemble and publish the update tick. A closed event publishes even with no levels, since the tick closes it, unless
			// its book already went out early or it only moved orders below the venue's levels (its market-by-order message closed it,
			// and an empty price tick would only wake the owner for nothing). An open event publishes only levels.
			EmitTick(instrument, Tools::Timestamp(static_cast<int64_t>(pending.TransactTime)), sendingTimestamp, nicTimestamp, pending.Bids, pending.BidsCount, pending.Asks, pending.AsksCount,
			         /*allowEmpty*/ closed && orderEvents == nullptr && !pending.PublishedEarly);

			// Step 6: A closed event resets the slot; an open one forgets what it published and stays carried for its close.
			if (closed)
			{
				pending.Clear();
				continue;
			}
			if (pending.BidsCount + pending.AsksCount > 0)
			{
				EarlyPublishes += pending.PublishedEarly ? 0 : 1;
				pending.PublishedEarly = true;
			}
			pending.BidsCount = 0;
			pending.AsksCount = 0;
			_dirty[carried++] = slot;
		}
		_dirty.resize(carried);
	}

	// Fold removals into the pending side for every level the finished event leaves beyond the venue's
	// window. CME's market-by-price book is a fixed-depth window with positional semantics: an insert
	// shifts the bottom level off the book without a delete of its own, so a price-keyed book that only
	// applies explicit changes accumulates a tail of dead levels below the window — dead exactly because
	// the venue will never mention them again. Runs before a removal that follows a new level (CME's book
	// dropped its bottom then) and once per dirty instrument per event; the sides are tens of levels, so the quadratic scans
	// are cheaper than any structure they would replace. A removal beyond what the pending side can hold
	// sends the book back to its snapshot.
	void TrimBeyondDepth(Instrument& instrument, Pending& pending, bool isBid, int32_t& bestSurvivorTicks, bool& hasSurvivor)
	{
		bestSurvivorTicks = 0;
		hasSurvivor = false;
		if (!ReadSide)
			return;

		// Step 1: The authoritative side overlaid with this event's pending states — the book as it will
		// stand once this event publishes.
		Data::Level merged[MaxTickLevels + MaxLevelsPerEvent];
		int32_t mergedCount = ReadSide(instrument.InstrumentId, isBid, merged, MaxTickLevels);
		const Data::Level* pendingLevels = isBid ? pending.Bids : pending.Asks;
		const int32_t pendingCount = isBid ? pending.BidsCount : pending.AsksCount;
		for (int32_t p = 0; p < pendingCount; ++p)
		{
			bool found = false;
			for (int32_t m = 0; m < mergedCount && !found; ++m)
				if (merged[m].Ticks == pendingLevels[p].Ticks)
				{
					merged[m].Quantity = pendingLevels[p].Quantity;
					found = true;
				}
			if (!found)
				merged[mergedCount++] = pendingLevels[p];
		}

		// Step 2: Find the worst price still inside the window among the surviving levels.
		int32_t survivorTicks[MaxTickLevels + MaxLevelsPerEvent];
		int32_t survivors = 0;
		for (int32_t m = 0; m < mergedCount; ++m)
			if (merged[m].Quantity > 0)
			{
				survivorTicks[survivors++] = merged[m].Ticks;
				if (!hasSurvivor || (isBid ? merged[m].Ticks > bestSurvivorTicks : merged[m].Ticks < bestSurvivorTicks))
				{
					bestSurvivorTicks = merged[m].Ticks;
					hasSurvivor = true;
				}
			}
		if (survivors <= instrument.MarketDepth)
			return;
		std::nth_element(survivorTicks, survivorTicks + (instrument.MarketDepth - 1), survivorTicks + survivors,
			[isBid](int32_t a, int32_t b) { return isBid ? a > b : a < b; });
		const int32_t worstShownTicks = survivorTicks[instrument.MarketDepth - 1];

		// Step 3: Everything surviving beyond it is the venue's implicit removal.
		for (int32_t m = 0; m < mergedCount; ++m)
			if (merged[m].Quantity > 0 && (isBid ? merged[m].Ticks < worstShownTicks : merged[m].Ticks > worstShownTicks) && !FoldPending(pending, isBid, merged[m].Ticks, 0))
			{
				MarkStale(instrument, OverflowResyncs, "window removals overflowed the event");
				return;
			}
	}

	// Feed the order events piggybacked on a book message to the queue tracker and the instrument's order table; each references the level entry naming its instrument, side, and price.
	void FeedOrderEntries(MDIncrementalRefreshBookGroups& groups, Sbe::GroupReader<MDIncrementalRefreshBook_NoMDEntries>& entries, uint64_t transactTime, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp)
	{
		for (const MDIncrementalRefreshBook_NoOrderIDEntries& orderEntry : groups.NoOrderIDEntries())
		{
			// Step 1: Resolve the referenced level entry (one-based; zero means unreferenced).
			if (orderEntry.ReferenceID == 0 || orderEntry.ReferenceID > entries.Count())
				continue;
			const MDIncrementalRefreshBook_NoMDEntries& level = entries[static_cast<uint16_t>(orderEntry.ReferenceID - 1)];
			const bool isBid = level.MDEntryType == MDEntryTypeBook::Bid;
			if (!isBid && level.MDEntryType != MDEntryTypeBook::Offer)
				continue;
			const int32_t slot = Get(level.SecurityID);
			if (slot < 0)
				continue;

			// Step 2: Hand it over in the order path's tick scale; an order at a price no book can hold leaves the books (a delete of an order never held changes nothing).
			Instrument& instrument = _instruments[static_cast<size_t>(slot)];
			const std::optional<int32_t> orderTicks = TicksOf(instrument, level.MDEntryPx.Mantissa);
			const int32_t ticks = orderTicks.value_or(0);
			const OrderUpdateAction action = orderTicks.has_value() ? orderEntry.OrderUpdateAction : OrderUpdateAction::Delete;
			if (Queue.HasOrders())
				Queue.OnOrderEvent(level.SecurityID, isBid, ticks, orderEntry.OrderID, orderEntry.MDOrderPriority, orderEntry.MDDisplayQty, action, transactTime);
			if (instrument.Source == BookSource::Orders)
				GatherOrder(slot, isBid, ticks, orderEntry.OrderID, orderEntry.MDOrderPriority, orderEntry.MDDisplayQty, action, transactTime, sendingTimestamp, nicTimestamp);
		}
	}

	// Feed the standalone order events to the queue tracker and the instrument's order table (the full-depth stream: changes below the visible window arrive only here).
	void FeedStandaloneOrderEntries(const MDIncrementalRefreshOrderBook& orderBook, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp)
	{
		for (const MDIncrementalRefreshOrderBook_NoMDEntries& entry : MDIncrementalRefreshOrderBookGroups::Of(orderBook).NoMDEntries())
		{
			const bool isBid = entry.MDEntryType == MDEntryTypeBook::Bid;
			if (!isBid && entry.MDEntryType != MDEntryTypeBook::Offer)
				continue;
			if (entry.MDEntryPx.Mantissa == INT64_MAX)
				continue;   // price not present
			const int32_t slot = Get(entry.SecurityID);
			if (slot < 0)
				continue;
			Instrument& instrument = _instruments[static_cast<size_t>(slot)];
			const std::optional<int32_t> orderTicks = TicksOf(instrument, entry.MDEntryPx.Mantissa);
			const int32_t ticks = orderTicks.value_or(0);

			// This message speaks in level actions; translate to order actions (bulk window-shift actions carry no order detail and do not occur here). An order
			// at a price no book can hold leaves the books (a delete of an order never held changes nothing).
			OrderUpdateAction action;
			switch (entry.MDUpdateAction)
			{
				case MDUpdateAction::New:    action = OrderUpdateAction::New; break;
				case MDUpdateAction::Change: action = OrderUpdateAction::Update; break;
				case MDUpdateAction::Delete: action = OrderUpdateAction::Delete; break;
				default: continue;
			}
			action = orderTicks.has_value() ? action : OrderUpdateAction::Delete;
			if (Queue.HasOrders())
				Queue.OnOrderEvent(entry.SecurityID, isBid, ticks, entry.OrderID, entry.MDOrderPriority, entry.MDDisplayQty, action, orderBook.TransactTime);
			if (instrument.Source == BookSource::Orders)
				GatherOrder(slot, isBid, ticks, entry.OrderID, entry.MDOrderPriority, entry.MDDisplayQty, action, orderBook.TransactTime, sendingTimestamp, nicTimestamp);
		}
	}

	// Apply one order state to the channel's table, gathering its events for the instrument, and note the instrument as touched by the
	// event; a side that cannot take another order state goes out now as a partial update, and a full table starts the channel's orders over.
	void GatherOrder(int32_t slot, bool isBid, int32_t ticks, uint64_t orderId, uint64_t priority, int32_t quantity, OrderUpdateAction action, uint64_t transactTime, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp)
	{
		OrderEvents& orderEvents = *_orderEvents[static_cast<size_t>(slot)];
		if (!_orderTable->Apply(isBid, ticks, orderId, priority, quantity, action, orderEvents))
		{
			OverflowOrders();
			return;
		}
		MarkDirty(slot, _pending[static_cast<size_t>(slot)], transactTime);
		if (orderEvents.Full())
			EmitOrders(slot, /*isPartial*/ true, Tools::Timestamp(static_cast<int64_t>(transactTime)), sendingTimestamp, nicTimestamp);
	}

	// Hand the instrument's gathered order events to the owner in place, and clear them; a partial hand-over leaves the close owing a closing call.
	void EmitOrders(int32_t slot, bool isPartial, Tools::Timestamp exchangeTimestamp, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp)
	{
		OrderEvents& orderEvents = *_orderEvents[static_cast<size_t>(slot)];
		_pending[static_cast<size_t>(slot)].OrdersOpen |= isPartial;
		if (OnOrders)
			OnOrders(_instruments[static_cast<size_t>(slot)].InstrumentId, isPartial, exchangeTimestamp, sendingTimestamp, nicTimestamp, std::span<const Data::Order>(orderEvents.Bids, static_cast<size_t>(orderEvents.BidsCount)),
			         std::span<const Data::Order>(orderEvents.Asks, static_cast<size_t>(orderEvents.AsksCount)));
		orderEvents.Clear();
	}

	// Start the channel's orders over because the order table's overflow map is full: it can no longer say which orders rest.
	void OverflowOrders()
	{
		++OrderTableOverflows;
		std::cout << "BookBuilder: the order table's overflow holds " << _orderTable->OverflowCount() << " orders and is full — the channel's orders start over.\n";
		ForgetOrders();
	}

	// Forget the channel's orders and every gathered event, and tell the owner for each kept instrument: a packet gap or channel
	// reset lost events the price levels cannot give back, and a full table can no longer say which orders rest. Every kept
	// instrument awaits its order-book photo again, from the packet being walked on, and removals leave tombstones until then.
	void ForgetOrders()
	{
		if (_orderTable == nullptr)
			return;
		_orderTable->Clear();
		_orderTable->SetTombstoning(true);
		_photoAnchorPending = true;
		for (int32_t slot = 0; slot < static_cast<int32_t>(_orderEvents.size()); ++slot)
		{
			if (_orderEvents[static_cast<size_t>(slot)] == nullptr)
				continue;
			Instrument& instrument = _instruments[static_cast<size_t>(slot)];
			_unseededCount += instrument.OrdersSeeded ? 1 : 0;
			instrument.OrdersSeeded = false;
			instrument.OrderPhotoFromPacketSeqNum = UINT32_MAX;
			instrument.OrderPhotoNextChunk = 0;
			_orderEvents[static_cast<size_t>(slot)]->Clear();
			++OrderResets;
			if (OnMarketByOrderReset)
				OnMarketByOrderReset(instrument.InstrumentId);
		}
	}

	// Anchor the photos of the books gone stale and of the instruments whose orders were forgotten or first kept: a photo of this packet or a later one is usable.
	void AnchorPhotos(uint32_t packetSeqNum)
	{
		_photoAnchorPending = false;
		for (Instrument& instrument : _instruments)
		{
			if (instrument.BookPhotoFromPacketSeqNum == UINT32_MAX)
				instrument.BookPhotoFromPacketSeqNum = packetSeqNum;
			if (instrument.Source == BookSource::Orders && instrument.OrderPhotoFromPacketSeqNum == UINT32_MAX)
				instrument.OrderPhotoFromPacketSeqNum = packetSeqNum;
		}
	}

	// Fill in one instrument's orders from one chunk of its order-book photo, the last chunk making them whole. The photo reflects one
	// incremental packet, the same for all its chunks: one older than the table's anchor could show orders the table saw removed before
	// it began, and one the live feed has not reached could show orders that will arrive again, so either is refused for the next cycle's.
	// The chunks are taken in order from the first; what a broken photo already added stays, since each such order was resting at the
	// photo's packet and untouched since, and the next cycle's photo finds it known.
	void SeedFromOrderSnapshot(const SnapshotFullRefreshOrderBook& photo, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp)
	{
		// Step 1: Only an instrument kept by its orders and still awaiting them.
		const int32_t slot = Get(photo.SecurityID);
		if (slot < 0)
			return;
		Instrument& instrument = _instruments[static_cast<size_t>(slot)];
		if (instrument.Source != BookSource::Orders || instrument.OrdersSeeded)
			return;

		// Step 2: A first chunk opens the photo if its packet is usable; any other chunk must be the next one of the open photo.
		if (photo.CurrentChunk == 1)
		{
			const bool usable = photo.LastMsgSeqNumProcessed >= instrument.OrderPhotoFromPacketSeqNum && photo.LastMsgSeqNumProcessed <= _lastPacketSeqNum;
			OrderSnapshotRefusals += usable ? 0 : 1;
			instrument.OrderPhotoPacketSeqNum = photo.LastMsgSeqNumProcessed;
			instrument.OrderPhotoNextChunk = usable ? 1 : 0;
		}
		if (instrument.OrderPhotoNextChunk == 0)
			return;
		if (photo.CurrentChunk != instrument.OrderPhotoNextChunk || photo.LastMsgSeqNumProcessed != instrument.OrderPhotoPacketSeqNum)
		{
			++OrderSnapshotRefusals;
			instrument.OrderPhotoNextChunk = 0;
			return;
		}

		// Step 3: Every order the table has never seen goes in as an arrival, in the order path's tick scale.
		OrderEvents& orderEvents = *_orderEvents[static_cast<size_t>(slot)];
		const Tools::Timestamp exchangeTimestamp = std::max(instrument.LastExchangeTimestamp, Tools::Timestamp(static_cast<int64_t>(photo.TransactTime)));
		for (const SnapshotFullRefreshOrderBook_NoMDEntries& entry : SnapshotFullRefreshOrderBookGroups::Of(photo).NoMDEntries())
		{
			const bool isBid = entry.MDEntryType == MDEntryTypeBook::Bid;
			if ((!isBid && entry.MDEntryType != MDEntryTypeBook::Offer) || entry.MDEntryPx.Mantissa == INT64_MAX || entry.MDDisplayQty <= 0)
				continue;
			const std::optional<int32_t> ticks = TicksOf(instrument, entry.MDEntryPx.Mantissa);
			if (!ticks.has_value())
				continue;   // an order at a price no book can hold is left out
			if (!_orderTable->Seed(isBid, *ticks, entry.OrderID, entry.MDOrderPriority, entry.MDDisplayQty, orderEvents))
			{
				OverflowOrders();
				return;
			}
			if (orderEvents.Full())
				EmitOrders(slot, /*isPartial*/ true, exchangeTimestamp, sendingTimestamp, nicTimestamp);
		}

		// Step 4: The chunk's arrivals go out as part of an update the seeding closes; the last chunk makes the orders whole and tells the owner.
		if (orderEvents.Any())
			EmitOrders(slot, /*isPartial*/ true, exchangeTimestamp, sendingTimestamp, nicTimestamp);
		if (photo.CurrentChunk < photo.NoChunks)
		{
			++instrument.OrderPhotoNextChunk;
			return;
		}
		instrument.OrdersSeeded = true;
		instrument.OrderPhotoNextChunk = 0;
		++OrderSnapshotSeeds;
		if (--_unseededCount == 0)
			_orderTable->SetTombstoning(false);
		if (OnMarketByOrderSeeded)
			OnMarketByOrderSeeded(instrument.InstrumentId);
	}

	// Publish a trade summary as the server's trades: one per instrument and aggressor, one level per price, the lots at a price summed. Entries
	// of one instrument and aggressor arrive together; should another instrument's come between them, the trade is sent in two parts.
	void PublishTrades(const MDIncrementalRefreshTradeSummary& summary, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp)
	{
		const Tools::Timestamp exchangeTimestamp(static_cast<int64_t>(summary.TransactTime));
		Data::Level* levels = reinterpret_cast<Data::Level*>(_tradeBuffer + sizeof(Data::Trade));
		int32_t openSlot = -1;
		int8_t openDirection = 0;
		int32_t levelsCount = 0;
		for (const MDIncrementalRefreshTradeSummary_NoMDEntries& entry : MDIncrementalRefreshTradeSummaryGroups::Of(summary).NoMDEntries())
		{
			// Step 1: A subscribed instrument's trade, once: a duplicate's stream number was seen, and a busted trade consumes its number but moved no book.
			const int32_t slot = Get(entry.SecurityID);
			if (slot < 0)
				continue;
			Instrument& instrument = _instruments[static_cast<size_t>(slot)];
			if (!BumpRptSeq(instrument, _recovery[static_cast<size_t>(slot)], entry.RptSeq) || entry.MDUpdateAction != MDUpdateAction::New)
				continue;
			const std::optional<int32_t> ticks = TicksOf(instrument, entry.MDEntryPx.Mantissa);
			if (!ticks.has_value())
				continue;   // a price no book can hold: left out, counted (the backtest stops on it)
			const int8_t direction = entry.AggressorSide == AggressorSide::Buy ? int8_t(1) : entry.AggressorSide == AggressorSide::Sell ? int8_t(-1) : int8_t(0);

			// Step 2: Another instrument or aggressor, or a full trade, sends the open one first.
			if (openSlot >= 0 && (slot != openSlot || direction != openDirection || levelsCount == MaxTradeLevels))
			{
				EmitTrade(openSlot, openDirection, levelsCount, exchangeTimestamp, sendingTimestamp, nicTimestamp);
				levelsCount = 0;
			}
			openSlot = slot;
			openDirection = direction;

			// Step 3: The price's lots, added to its level if the trade already holds it.
			int32_t i = 0;
			while (i < levelsCount && levels[i].Ticks != *ticks)
				++i;
			if (i < levelsCount)
				levels[i].Quantity += entry.MDEntrySize;
			else
				levels[levelsCount++] = Data::Level{*ticks, entry.MDEntrySize};
		}
		if (openSlot >= 0)
			EmitTrade(openSlot, openDirection, levelsCount, exchangeTimestamp, sendingTimestamp, nicTimestamp);
	}

	// Send the trade assembled in the trade buffer. The server takes its lots off the book at once, so first every traded price the event has not
	// restated is restated at its pre-trade quantity: the event's book message overwrites it with the venue's own state, and a price that message
	// leaves out (an implied or hidden fill took the lots) keeps what it had instead of the server's reduction.
	void EmitTrade(int32_t slot, int8_t direction, int32_t levelsCount, Tools::Timestamp exchangeTimestamp, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp)
	{
		Instrument& instrument = _instruments[static_cast<size_t>(slot)];
		Data::Trade& trade = *reinterpret_cast<Data::Trade*>(_tradeBuffer);
		trade = Data::Trade(instrument.InstrumentId, Stamp(instrument, exchangeTimestamp), sendingTimestamp, nicTimestamp, static_cast<Data::AggressorSide>(direction), levelsCount);   // the library keeps the direction's +1, -1 and 0
		const std::span<const uint8_t> src(_tradeBuffer, static_cast<size_t>(trade.SizeOf()));

		// Step 1: The restatement, on the side the aggressor traded against: a book still awaiting its snapshot is rebuilt whole, and a trade with no aggressor moves no book.
		if (instrument.Synced && direction != 0 && ReadQuantity)
		{
			const bool restingIsBid = direction < 0;
			Pending& pending = _pending[static_cast<size_t>(slot)];
			for (const Data::Level& level : trade.LevelsAsSpan(src))
			{
				const int32_t restingQuantity = ReadQuantity(instrument.InstrumentId, restingIsBid, level.Ticks);
				if (restingQuantity == 0)
					continue;   // the server leaves a price it does not hold alone
				if (!RestatePending(pending, restingIsBid, level.Ticks, restingQuantity))
				{
					MarkStale(instrument, OverflowResyncs, "a trade's restatement overflowed the event");
					break;
				}
				MarkDirty(slot, pending, static_cast<uint64_t>(exchangeTimestamp.NanosSinceEpoch));
				pending.AwaitingBook = true;
			}
		}

		// Step 2: An instrument kept by its orders owes its owner a closing call for this event even if no order moves, so the owner can restate
		// the traded prices on the book it built from them: the server takes the lots off whichever book it shows.
		if (instrument.Source == BookSource::Orders && direction != 0)
		{
			Pending& pending = _pending[static_cast<size_t>(slot)];
			MarkDirty(slot, pending, static_cast<uint64_t>(exchangeTimestamp.NanosSinceEpoch));
			pending.OrdersTraded = true;
		}

		// Step 3: The trade itself.
		if (OnTrade)
			OnTrade(trade, src);
	}

	// Hold one price's pre-trade quantity in the pending side unless the event already states the price, whose own state then wins. False when the side is full.
	bool RestatePending(Pending& pending, bool isBid, int32_t ticks, int32_t quantity)
	{
		const Data::Level* levels = isBid ? pending.Bids : pending.Asks;
		const int32_t count = isBid ? pending.BidsCount : pending.AsksCount;
		for (int32_t i = 0; i < count; ++i)
			if (levels[i].Ticks == ticks)
				return true;
		return FoldPending(pending, isBid, ticks, quantity);
	}
};

} // namespace Mdp3
