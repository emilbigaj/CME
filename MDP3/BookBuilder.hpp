#pragma once

// Turns a channel's incremental market-data messages into the trading server's book and trade
// ticks, for subscribed instruments. One builder per channel, driven by the segment's
// market-data thread; everything here is single-threaded. Book updates arrive as absolute level
// states grouped into match events that may span messages; level changes gather per instrument
// and publish once at end-of-event, so a strategy never acts on half an event. The published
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

#include "PacketWalker.hpp"
#include "QueueTracker.hpp"
#include "Mdp3Sbe.hpp"
#include "TickDivision.hpp"
#include "Tick.hpp"        // Data::MarketByPrice / Trade / Level / TickHeader
#include "Timestamp.hpp"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iostream>
#include <span>
#include <stdexcept>
#include <vector>

namespace Mdp3
{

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
		uint32_t LastRptSeq = 0;          // the instrument's own update sequence (resync anchor)
		bool Synced = false;              // false until a snapshot has rebuilt this book
		Tools::String8 SecurityGroup;                                       // CME tag 1151: what a group-scoped status message names
		Data::TradingStatus TradingStatus = Data::TradingStatus::Unknown;   // last state published; only transitions go out
		uint32_t TradingStatusPacketSeqNum = 0;   // the channel packet the status applied is as of: a live status message's own packet, or the last one a snapshot reflects; an older one is refused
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
		bool Dirty = false;       // touched since it was last published
		bool Committed = false;   // every touch since then closed with an end-of-event flag, so the gathered state is whole
		Data::TradingStatus TradingStatus = Data::TradingStatus::Unknown;   // the instrument's state when the event closed; publishing waits for the packet end, and a status message later in the same packet must not judge it
	};

	std::vector<Instrument> _instruments;   // in subscription order — slots stay stable
	std::vector<Pending> _pending;          // parallel to _instruments
	std::vector<Recovery> _recovery;        // parallel to _instruments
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
	// Each trading-status transition of a subscribed instrument; the owner wires it to the server's OnTradingStatusUpdate.
	std::function<void(const Data::TradingStatusUpdate&)> OnTradingStatus;

	// Queue positions of our own working orders, fed from the same walk and settled after each book flush.
	QueueTracker Queue;

	// Wired by the owner: the authoritative book's current levels for one side (best first), for expanding bulk deletes and emitting removals.
	std::function<int32_t(int32_t instrumentId, bool isBid, Data::Level* levels, int32_t capacity)> ReadSide;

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

	// Register an instrument (cold, between packets); slots stay stable so a new subscription never disturbs existing pending events.
	void Subscribe(int32_t securityId, int32_t instrumentId, double tickSize, double displayFactor, int32_t marketDepth = 10, const std::string& securityGroup = "")
	{
		if (_instruments.size() == static_cast<size_t>(MaxSubscriptions))
			throw std::runtime_error("BookBuilder: channel already holds " + std::to_string(MaxSubscriptions) + " subscriptions (raise MaxSubscriptions)");
		Instrument instrument;
		instrument.SecurityID = securityId;
		instrument.InstrumentId = instrumentId;
		instrument.TickDivider = Schema::TickDivision::FromDisplayTick(tickSize, displayFactor);
		instrument.MarketDepth = marketDepth;
		instrument.SecurityGroup = Tools::String8(securityGroup);
		_instruments.push_back(instrument);
		++_staleCount;   // stale until its first snapshot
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
					if (Queue.HasOrders())
						FeedOrderEntries(groups, entries, book.TransactTime);
					if (book.MatchEventIndicator.EndOfEvent())
						endEvent();
					break;
				}
				case MDIncrementalRefreshOrderBook::TemplateId:
				{
					const MDIncrementalRefreshOrderBook& orderBook = *message.As<MDIncrementalRefreshOrderBook>();
					if (Queue.HasOrders())
						FeedStandaloneOrderEntries(orderBook);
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
					const Data::TradingStatus tradingStatus = ToTradingStatus(status.SecurityTradingStatus);
					const Tools::Timestamp exchangeTimestamp(static_cast<int64_t>(status.TransactTime));

					// A named instrument governs only itself; a null id governs every subscribed instrument of its group on this channel — which is how the daily pre-open, open and close transitions arrive.
					if (status.SecurityID != INT32_MAX)
					{
						const int32_t slot = Get(status.SecurityID);
						if (slot >= 0)
							PublishTradingStatus(slot, tradingStatus, exchangeTimestamp, _lastPacketSeqNum);
						break;
					}
					const Tools::String8 securityGroup(status.SecurityGroup.ToString());
					for (int32_t slot = 0; slot < static_cast<int32_t>(_instruments.size()); ++slot)
						if (_instruments[static_cast<size_t>(slot)].SecurityGroup == securityGroup)
							PublishTradingStatus(slot, tradingStatus, exchangeTimestamp, _lastPacketSeqNum);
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
						AccountRptSeq(entry.SecurityID, entry.RptSeq);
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

		// Step 3: Nothing is published here. The owner drains every packet the adapter has queued and then
		// calls EndBatch once, so a burst of packets yields one tick per instrument: every state but the
		// last is already history by the time it could be read.
		_batchSendingTimestamp = sendingTimestamp;
		_batchNicTimestamp = nicTimestamp;
		++_batchPackets;
	}

	// Close a batch of packets: publish every committed book once, stamped with the last packet's times,
	// then settle the queue tracker against the books as they now stand. An instrument still inside an
	// event that straddles into the next packet is carried, not published — a torn book is worse than a late one.
	void EndBatch()
	{
		if (_batchPackets == 0)
			return;
		_batchPackets = 0;
		Flush(_batchSendingTimestamp, _batchNicTimestamp);
		if (!Queue.HasOrders())
			return;
		int32_t withheld[MaxSubscriptions];   // the instruments Flush carried: their books are not settled yet
		int32_t withheldCount = 0;
		for (const int32_t slot : _dirty)
			withheld[withheldCount++] = _instruments[static_cast<size_t>(slot)].SecurityID;
		Queue.OnEndOfEvent(std::span<const int32_t>(withheld, static_cast<size_t>(withheldCount)));
	}

	// How many subscribed instruments still await a snapshot rebuild.
	int32_t StaleCount() const { return _staleCount; }

	// Consume one snapshot-feed datagram: rebuild any still-stale instrument whose full refresh appears (cheap when nothing is stale).
	void OnSnapshotPacket(std::span<const uint8_t> datagram, Tools::Timestamp nicTimestamp)
	{
		if (_staleCount == 0)
			return;
		PacketWalker walker(datagram);
		if (!walker.Valid())
			return;
		const Tools::Timestamp sendingTimestamp(static_cast<int64_t>(walker.Header().SendingTime));
		MessageView message;
		while (walker.TryNext(message))
		{
			if (message.TemplateId == SnapshotFullRefresh::TemplateId)
				RebuildFromSnapshot(*message.As<SnapshotFullRefresh>(), sendingTimestamp, nicTimestamp);
		}
	}

private:
	// The subscription slot for an exchange id, or -1 if not subscribed: every lane is compared and the hit selected, no branch and no chase.
	int32_t Get(int32_t securityId) const
	{
		int32_t slot = -1;
		for (int32_t lane = 0; lane < MaxSubscriptions; ++lane)
			slot = (_securityIds[lane] == securityId) ? _slots[lane] : slot;
		return slot;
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

		const int32_t ticks = static_cast<int32_t>(instrument.TickDivider.ToTicks(entry.MDEntryPx.Mantissa));
		const bool isBulkDelete = entry.MDUpdateAction == MDUpdateAction::DeleteThru || entry.MDUpdateAction == MDUpdateAction::DeleteFrom;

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
			return;
		}

		// Step 5: The level's new absolute state (zero when deleted) folded into the pending side; an
		// event too large to gather is not applied piecemeal — the snapshot rebuilds the whole book.
		const int32_t quantity = entry.MDUpdateAction == MDUpdateAction::Delete ? 0 : entry.MDEntrySize;
		if (!FoldPending(pending, isBid, ticks, quantity))
		{
			MarkStale(instrument, OverflowResyncs, "the event overflowed the pending side");
			return;
		}
		MarkDirty(slot, pending, transactTime);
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
		for (Instrument& instrument : _instruments)
		{
			if (instrument.Synced)
			{
				instrument.Synced = false;
				++_staleCount;
			}
		}
		Queue.OnStaleAll();
	}

	// The exchange's session states folded to the five a strategy acts on. NoChange(103) is not a state: it marks a message carrying only an event, so the caller keeps what it had.
	static Data::TradingStatus ToTradingStatus(Mdp3::SecurityTradingStatus securityTradingStatus)
	{
		switch (securityTradingStatus)
		{
			case Mdp3::SecurityTradingStatus::ReadyToTrade:            return Data::TradingStatus::Open;
			case Mdp3::SecurityTradingStatus::Close:
			case Mdp3::SecurityTradingStatus::NotAvailableForTrading:
			case Mdp3::SecurityTradingStatus::PostClose:               return Data::TradingStatus::Closed;
			case Mdp3::SecurityTradingStatus::PreOpen:
			case Mdp3::SecurityTradingStatus::NewPriceIndication:
			case Mdp3::SecurityTradingStatus::PreCross:
			case Mdp3::SecurityTradingStatus::Cross:                   return Data::TradingStatus::Auction;
			case Mdp3::SecurityTradingStatus::TradingHalt:             return Data::TradingStatus::Halted;
			default:                                                   return Data::TradingStatus::Unknown;
		}
	}

	// Publish one slot's trading status, only when it moved: the owner writes a shared-memory byte and a broadcast tick per call, and a strategy waiting on a transition must not wake for a restatement.
	// A status as of an older channel packet than the one applied is refused: the snapshot feed cycles behind the live one, so a photo taken in pre-open can arrive
	// after the open and would otherwise put the instrument back into an auction nothing will ever end. Packets, not times: a snapshot's own time is the
	// instrument's last book event, which for a quiet contract can predate a status change the photo already shows. Equal packets are accepted, since one
	// packet can carry two transitions and its own order is the truth, and a snapshot that reflects the status's packet already contains it.
	void PublishTradingStatus(int32_t slot, Data::TradingStatus tradingStatus, Tools::Timestamp exchangeTimestamp, uint32_t asOfPacketSeqNum)
	{
		Instrument& instrument = _instruments[static_cast<size_t>(slot)];
		if (tradingStatus == Data::TradingStatus::Unknown || asOfPacketSeqNum < instrument.TradingStatusPacketSeqNum)
			return;
		instrument.TradingStatusPacketSeqNum = asOfPacketSeqNum;
		if (tradingStatus == instrument.TradingStatus)
			return;
		instrument.TradingStatus = tradingStatus;
		++StatusTransitions;
		if (OnTradingStatus)
			OnTradingStatus(Data::TradingStatusUpdate(instrument.InstrumentId, exchangeTimestamp, tradingStatus));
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
		PublishTradingStatus(slot, ToTradingStatus(snapshot.MDSecurityTradingStatus), Tools::Timestamp(static_cast<int64_t>(snapshot.TransactTime)), snapshot.LastMsgSeqNumProcessed);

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
			if (count < MaxTickLevels / 2)
				side[count++] = Data::Level{static_cast<int32_t>(instrument.TickDivider.ToTicks(entry.MDEntryPx.Mantissa)), entry.MDEntrySize};
		}

		// Step 3: The photo was taken at stream position RptSeq; replay the gathered live changes the
		// photo cannot contain. A photo older than the gathered range has a hole between the two —
		// refuse it and take a later cycle's. States are absolute, so replay is overwrite-by-price.
		Recovery& recovery = _recovery[static_cast<size_t>(slot)];
		if (recovery.CoversFromRptSeq > snapshot.RptSeq + 1)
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

		// Step 5: Lay the tick out and publish it (an all-zero-level snapshot publishes nothing).
		EmitTick(instrument.InstrumentId, sendingTimestamp, sendingTimestamp, nicTimestamp, bidLevels, bidsCount, askLevels, asksCount, /*allowEmpty*/ false);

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

	// Lay one market-by-price tick out in the shared buffer (header, bids, asks) and hand it to the owner; the sole publish funnel, `allowEmpty` true lets a dirty zero-level slot still close an event.
	void EmitTick(int32_t instrumentId, Tools::Timestamp exchangeTimestamp, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp, const Data::Level* bids, int32_t bidsCount, const Data::Level* asks, int32_t asksCount, bool allowEmpty)
	{
		Data::MarketByPrice& tick = *reinterpret_cast<Data::MarketByPrice*>(_tickBuffer);
		tick.TickHeader = Data::TickHeader
		{
			.TickType = Data::TickType::MarketByPriceUpdate, .InstrumentId = instrumentId, .ExchangeTimestamp = exchangeTimestamp, .SendingTimestamp = sendingTimestamp, .NicTimestamp = nicTimestamp,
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
		EmitTick(instrument.InstrumentId, sendingTimestamp, sendingTimestamp, nicTimestamp, current, bidsCount, askRemovals, asksCount, /*allowEmpty*/ false);
		instrument.LastRptSeq = 0;
	}

	// Publish every touched instrument whose gathered state is whole (its last event closed), then clear
	// its event state; an instrument mid-event stays dirty for the next packet.
	void Flush(Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp)
	{
		size_t carried = 0;
		for (const int32_t slot : _dirty)
		{
			Instrument& instrument = _instruments[static_cast<size_t>(slot)];
			Pending& pending = _pending[static_cast<size_t>(slot)];
			if (!pending.Committed)
			{
				_dirty[carried++] = slot;
				continue;
			}

			// Step 1: Enforce the venue's window. An insert that pushes the bottom level out carries no
			// delete for it — the shift is the removal — so any merged level past the window is emitted as one.
			int32_t bestBidTicks = 0;
			int32_t bestAskTicks = 0;
			bool hasBid = false;
			bool hasAsk = false;
			TrimBeyondDepth(instrument, pending, true, bestBidTicks, hasBid);
			TrimBeyondDepth(instrument, pending, false, bestAskTicks, hasAsk);

			// Step 2: Only continuous trading matches every cross the moment it forms, so only there is a crossed or
			// locked book a phantom at the touch — whatever caused it, publishing it would hand the strategy an
			// arbitrage that does not exist: hold the last good book and resync. In pre-open, a halt, or a state not
			// yet known, orders rest unmatched and a crossed book is the real one, so it publishes.
			if (pending.TradingStatus == Data::TradingStatus::Open && hasBid && hasAsk && bestBidTicks >= bestAskTicks)
			{
				MarkStale(instrument, CrossedResyncs, "bid and ask crossed");
				pending.BidsCount = 0;
				pending.AsksCount = 0;
				pending.Dirty = false;
				pending.Committed = false;
				continue;
			}

			// Step 3: Assemble and publish the update tick — even all-zero-level, since a dirty slot still closes the event.
			EmitTick(instrument.InstrumentId, Tools::Timestamp(static_cast<int64_t>(pending.TransactTime)), sendingTimestamp, nicTimestamp, pending.Bids, pending.BidsCount, pending.Asks, pending.AsksCount,
			         /*allowEmpty*/ true);

			// Step 4: Reset the slot for the next event.
			pending.BidsCount = 0;
			pending.AsksCount = 0;
			pending.Dirty = false;
			pending.Committed = false;
		}
		_dirty.resize(carried);
	}

	// Fold removals into the pending side for every level the finished event leaves beyond the venue's
	// window. CME's market-by-price book is a fixed-depth window with positional semantics: an insert
	// shifts the bottom level off the book without a delete of its own, so a price-keyed book that only
	// applies explicit changes accumulates a tail of dead levels below the window — dead exactly because
	// the venue will never mention them again. Runs once per dirty instrument per event; the sides are
	// tens of levels, so the quadratic scans are cheaper than any structure they would replace. A removal
	// beyond what the pending side can hold is dropped and caught by the next event's trim.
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

	// Feed the order events piggybacked on a book message to the queue tracker; each references the level entry naming its instrument, side, and price.
	void FeedOrderEntries(MDIncrementalRefreshBookGroups& groups, Sbe::GroupReader<MDIncrementalRefreshBook_NoMDEntries>& entries, uint64_t transactTime)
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

			// Step 2: Hand it over in the order path's tick scale.
			Instrument& instrument = _instruments[static_cast<size_t>(slot)];
			const int32_t ticks = static_cast<int32_t>(instrument.TickDivider.ToTicks(level.MDEntryPx.Mantissa));
			Queue.OnOrderEvent(level.SecurityID, isBid, ticks, orderEntry.OrderID, orderEntry.MDOrderPriority, orderEntry.MDDisplayQty, orderEntry.OrderUpdateAction, transactTime);
		}
	}

	// Feed the standalone order events to the queue tracker (the full-depth stream: changes below the visible window arrive only here).
	void FeedStandaloneOrderEntries(const MDIncrementalRefreshOrderBook& orderBook)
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
			const int32_t ticks = static_cast<int32_t>(instrument.TickDivider.ToTicks(entry.MDEntryPx.Mantissa));

			// This message speaks in level actions; translate to order actions (bulk window-shift actions carry no order detail and do not occur here).
			OrderUpdateAction action;
			switch (entry.MDUpdateAction)
			{
				case MDUpdateAction::New:    action = OrderUpdateAction::New; break;
				case MDUpdateAction::Change: action = OrderUpdateAction::Update; break;
				case MDUpdateAction::Delete: action = OrderUpdateAction::Delete; break;
				default: continue;
			}
			Queue.OnOrderEvent(entry.SecurityID, isBid, ticks, entry.OrderID, entry.MDOrderPriority, entry.MDDisplayQty, action, orderBook.TransactTime);
		}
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
			const int32_t ticks = static_cast<int32_t>(instrument.TickDivider.ToTicks(entry.MDEntryPx.Mantissa));
			int32_t i = 0;
			while (i < levelsCount && levels[i].Ticks != ticks)
				++i;
			if (i < levelsCount)
				levels[i].Quantity += entry.MDEntrySize;
			else
				levels[levelsCount++] = Data::Level{ticks, entry.MDEntrySize};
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
		trade = Data::Trade(instrument.InstrumentId, exchangeTimestamp, sendingTimestamp, nicTimestamp, direction, levelsCount);
		const std::span<const uint8_t> src(_tradeBuffer, static_cast<size_t>(trade.SizeOf()));

		// Step 1: The restatement, on the side the aggressor traded against: a book still awaiting its snapshot is rebuilt whole, and a trade with no aggressor moves no book.
		if (instrument.Synced && direction != 0 && Queue.ReadLevelQuantity)
		{
			const bool restingIsBid = direction < 0;
			Pending& pending = _pending[static_cast<size_t>(slot)];
			for (const Data::Level& level : trade.LevelsAsSpan(src))
			{
				const int32_t restingQuantity = Queue.ReadLevelQuantity(instrument.InstrumentId, restingIsBid, level.Ticks);
				if (restingQuantity == 0)
					continue;   // the server leaves a price it does not hold alone
				if (!RestatePending(pending, restingIsBid, level.Ticks, restingQuantity))
				{
					MarkStale(instrument, OverflowResyncs, "a trade's restatement overflowed the event");
					break;
				}
				MarkDirty(slot, pending, static_cast<uint64_t>(exchangeTimestamp.NanosSinceEpoch));
			}
		}

		// Step 2: The trade itself.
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
