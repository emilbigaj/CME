#pragma once

// The book built from CME's individual orders, shown to the trading server in place of the venue's 10 levels once it agrees
// with them. One per channel, between the channel's book builder and the server, on the market-data thread; Attach wires the
// builder's outputs through it, and the owner wires Publish, PublishTrade and ReadPublishedBook to the server.
//
// An instrument goes straight through unless it is kept by its orders (Keep here, BookSource::Orders on the builder). A kept
// instrument holds three books: the venue's 10 levels exactly as CME states them, by price with no window (the builder reads
// them back for its own removals and restatements, the queue tracker reads them until the server shows the order-built book,
// and the check compares against them), full depth by price from its orders (the queue tracker's level totals while the server
// shows the order-built book: every price is known there), and the 64-tick window of that depth (the library's
// MarketByPriceFromOrders, which refills the window from full depth as its best moves). The server shows the venue's book until the orders are whole (the order-book
// photo seeded them) and, at the close of an event, the order-built best bid and ask match the venue's in price and quantity;
// then the server takes the order-built book whole. From there each batch's level writes go out in the order the window took
// them, so the server's copy makes the same writes and stays the same book. A trade takes its lots off the server's copy at
// once, as it does any book; the close of the event restates every traded price from the order-built book, which puts back
// what an implied fill took and the orders never lost. A close whose best levels disagree, or an order event the book cannot
// apply, puts the venue's book back on the server and starts the channel's orders over from the next photo; an instrument that
// does so three times stays on the venue's book for the rest of the session. One disagreement is CME's own display: in an auction
// (the pre-open, a velocity-logic pause) or a halt resting orders may cross, and the venue then shows them merged at the indicative
// price, every bid at or above it summed there and every ask at or below it likewise (a side none of whose orders reach the price
// shows as it is, so the venue's book is locked only when the price lies between the two bests). That counts as agreeing: the
// server shows the crossed order-built book, the real one. Every generic tick (statuses, price limits) passes through here on its
// way to the server, so each kept book knows the trading status the server last received, and the crossed book is shown only after an auction or a halt was
// sent; a merge the server was told Open for (the open's status ahead of the uncrossing trades) shows the venue's book until the
// orders uncross, with no disagreement and the orders kept, and a book crossed partway through an event while the server was told
// Open keeps its writes until a later batch, as the builder holds its own (the rest of the event, the uncross, may be a packet away).

#include "BookBuilder.hpp"
#include "MarketByPrice.hpp"
#include "MarketByPriceFromOrders.hpp"
#include "Tick.hpp"
#include "Timestamp.hpp"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace Mdp3
{

class OrderBuiltBooks
{
public:
	static constexpr int32_t MaxLevelsPerTick = 128;       // per side of one published update: the server's own apply buffer, as the builder's
	static constexpr int32_t MaxLevelsPerWholeBook = 64;   // per side of a whole book: the server turns it into an update against its own 64, in that same buffer
	static constexpr int32_t ChangedCapacity = 1024;       // level writes one book gathers per side between publishes; more send the whole book instead
	static constexpr int32_t TradedCapacity = 128;         // traded prices one book holds per side until its event closes; more send the whole book instead
	static constexpr int32_t DisagreementsBeforePin = 3;   // disagreements after which an instrument stays on the venue's book

	// The venue's book as CME states it: each side's levels best first, by price with no window, so a level the server's 64-tick window
	// would drop while the best is far away is still here when the best comes back. CME shows ten a side; the room is for an event's churn.
	struct VenueBook
	{
		static constexpr int32_t Capacity = 128;

		// One side's levels, best first.
		struct Side
		{
			explicit Side(bool isBid) : IsBid(isBid) {}

			bool IsBid;
			int32_t Count = 0;
			Data::Level Levels[Capacity];

			// The level's quantity, 0 where the side has none.
			int32_t GetQuantity(int32_t ticks) const
			{
				for (int32_t i = 0; i < Count; ++i)
					if (Levels[i].Ticks == ticks)
						return Levels[i].Quantity;
				return 0;
			}

			// A level's new state, 0 removing it; a full side drops its worst level for a better one.
			void Set(int32_t ticks, int32_t quantity)
			{
				// Step 1: Where the price stands: its own level, or the first worse one.
				int32_t at = 0;
				while (at < Count && (IsBid ? Levels[at].Ticks > ticks : Levels[at].Ticks < ticks))
					++at;
				const bool held = at < Count && Levels[at].Ticks == ticks;

				// Step 2: A held level takes its quantity or leaves; a new one is put in its place.
				if (held && quantity > 0)
					Levels[at].Quantity = quantity;
				else if (held)
				{
					std::memmove(Levels + at, Levels + at + 1, sizeof(Data::Level) * static_cast<size_t>(Count - at - 1));
					--Count;
				}
				else if (quantity > 0 && at < Capacity)
				{
					const int32_t moved = std::min(Count, Capacity - 1) - at;
					std::memmove(Levels + at + 1, Levels + at, sizeof(Data::Level) * static_cast<size_t>(moved));
					Levels[at] = Data::Level{ticks, quantity};
					Count = std::min(Count + 1, Capacity);
				}
			}

			// The best `capacity` levels, best first; how many.
			int32_t Read(Data::Level* levels, int32_t capacity) const
			{
				const int32_t count = std::min(Count, capacity);
				std::memcpy(levels, Levels, sizeof(Data::Level) * static_cast<size_t>(count));
				return count;
			}
		};

		Side Bids{true};
		Side Asks{false};
		Tools::Timestamp ExchangeTimestamp;
		Tools::Timestamp SendingTimestamp;
		Tools::Timestamp NicTimestamp;

		// A venue tick from the builder: every level's new state, and its times.
		void Apply(const Data::MarketByPrice& marketByPrice, std::span<const uint8_t> span)
		{
			for (const Data::Level& level : marketByPrice.BidsAsSpan(span))
				Bids.Set(level.Ticks, level.Quantity);
			for (const Data::Level& level : marketByPrice.AsksAsSpan(span))
				Asks.Set(level.Ticks, level.Quantity);
			ExchangeTimestamp = marketByPrice.TickHeader.ExchangeTimestamp;
			SendingTimestamp = marketByPrice.TickHeader.SendingTimestamp;
			NicTimestamp = marketByPrice.TickHeader.NicTimestamp;
		}

		// A trade takes its lots off the side it traded against, as the server's book does, ahead of the book message that restates it.
		void OnTrade(const Data::Trade& trade, std::span<const uint8_t> src)
		{
			if (trade.AggressorSide != Data::AggressorSide::Buy && trade.AggressorSide != Data::AggressorSide::Sell)
				return;
			Side& restingSide = trade.AggressorSide == Data::AggressorSide::Sell ? Bids : Asks;
			for (const Data::Level& level : trade.LevelsAsSpan(src))
			{
				const int32_t restingQuantity = restingSide.GetQuantity(level.Ticks);
				if (restingQuantity > 0)
					restingSide.Set(level.Ticks, std::max(restingQuantity - level.Quantity, 0));
			}
		}

		// The book whole, as the server takes one: a snapshot tick of each side's best MaxLevelsPerWholeBook levels, the span cut to its size.
		Data::MarketByPrice& CopyToSnapshot(int32_t instrumentId, std::span<uint8_t>& span) const
		{
			Data::MarketByPrice& marketByPrice = *reinterpret_cast<Data::MarketByPrice*>(span.data());
			marketByPrice.TickHeader = Data::TickHeader{.TickType = Data::TickType::MarketByPriceSnapshot, .InstrumentId = instrumentId, .ExchangeTimestamp = ExchangeTimestamp, .SendingTimestamp = SendingTimestamp, .NicTimestamp = NicTimestamp};
			marketByPrice.BidsCount = Bids.Read(Data::MarketByPrice::GetBidsPtr(&marketByPrice), MaxLevelsPerWholeBook);
			marketByPrice.AsksCount = Asks.Read(Data::MarketByPrice::GetAsksPtr(&marketByPrice), MaxLevelsPerWholeBook);
			span = span.subspan(0, static_cast<size_t>(marketByPrice.SizeOf()));
			return marketByPrice;
		}
	};

	// Every level write of the order-built window, in the order it made them, for the server's copy to make the same writes.
	struct ChangedLevels
	{
		Data::Level Bids[ChangedCapacity];
		Data::Level Asks[ChangedCapacity];
		int32_t BidsCount = 0;
		int32_t AsksCount = 0;
		bool Overflowed = false;   // a write found no room: the whole book goes out instead

		// One write of the window: its price and new total, 0 when the level emptied.
		void OnPriceLevelChanged(Data::Side side, int32_t ticks, int32_t quantity)
		{
			Data::Level* levels = side == Data::Side::Buy ? Bids : Asks;
			int32_t& count = side == Data::Side::Buy ? BidsCount : AsksCount;
			if (count == ChangedCapacity)
			{
				Overflowed = true;
				return;
			}
			levels[count++] = Data::Level{ticks, quantity};
		}

		// Forget the writes: they went out, or the server took a whole book.
		void Clear()
		{
			BidsCount = 0;
			AsksCount = 0;
			Overflowed = false;
		}
	};

	// One instrument kept by its orders.
	struct Book
	{
		explicit Book(int32_t width) : FromOrders(width) {}

		OrderBuiltBooks::VenueBook VenueBook;       // the venue's 10 levels as CME states them: the server shows them until the orders agree
		Data::MarketByPriceFromOrders FromOrders;   // full depth by price, from the orders
		Data::MarketByPrice64 OrderBook;            // the 64-tick window of that depth: what the server shows once it agrees
		ChangedLevels Changed;                      // the window's writes not yet published
		int32_t TradedBidTicks[TradedCapacity];     // prices traded against each side since the event opened, restated at its close
		int32_t TradedAskTicks[TradedCapacity];
		int32_t TradedBidsCount = 0;
		int32_t TradedAsksCount = 0;
		bool Seeded = false;        // its orders are whole: the order-book photo filled in those resting before the table began
		bool ShowsOrders = false;   // the server shows the order-built book; otherwise the venue's
		bool Dirty = false;         // on the dirty list: writes to publish at the batch end
		bool EventOpen = false;     // its last order events were part of an event still open
		bool Pinned = false;        // disagreed too often: stays on the venue's book
		int32_t Disagreements = 0;
		Data::TradingStatus TradingStatus = Data::TradingStatus::Unknown;   // the last status the server was sent: crossed orders are shown only in an auction or a halt

		// Start the order-built book over, empty and valid, each side's full depth centred on the venue's best when it has one (else on the first order): the orders are learnt as they come, and from the order-book photo.
		void StartEmpty()
		{
			FromOrders.BeginSnapshot(OrderBook, VenueBook.Bids.Count > 0 ? std::optional<int32_t>(VenueBook.Bids.Levels[0].Ticks) : std::nullopt, VenueBook.Asks.Count > 0 ? std::optional<int32_t>(VenueBook.Asks.Levels[0].Ticks) : std::nullopt);
			FromOrders.EndSnapshot(OrderBook);
			Changed.Clear();
			TradedBidsCount = 0;
			TradedAsksCount = 0;
		}
	};

	// Wired by the owner: the server's book update, its trade, its generic tick (statuses and price limits), and the book it holds for an instrument.
	std::function<void(Data::MarketByPrice&, std::span<uint8_t>)> Publish;
	std::function<void(const Data::Trade&, std::span<const uint8_t>)> PublishTrade;
	std::function<void(const Data::Tick&)> PublishGenericTick;
	std::function<const Data::MarketByPrice64&(int32_t instrumentId)> ReadPublishedBook;

	// Counters for judgement: how often the server's book changed hands, and why.
	uint64_t Switches = 0;        // books the server took from the orders after they agreed with the venue
	uint64_t Disagreements = 0;   // order-built books that disagreed with the venue at an event close, or could not apply an order event
	uint64_t PreOpenMerges = 0;   // event closes whose crossed orders the venue showed merged at the indicative price: no disagreement, the orders kept
	uint64_t MergesWhileOpen = 0; // of those, closes the server had been told Open for: it showed the venue's merge instead of the crossed orders
	uint64_t Pins = 0;            // instruments left on the venue's book for the session
	uint64_t Restarts = 0;        // channel order restarts this class asked the builder for
	uint64_t WholeBooks = 0;      // order-built books published whole because their writes or traded prices overflowed

	// Keep an instrument by its orders (cold, at subscription, beside the builder's Subscribe with BookSource::Orders); full depth spans `width` ticks, the library's default unless a test narrows it.
	void Keep(int32_t instrumentId, int32_t width = Data::PriceLevelsByTicks::s_defaultWidth)
	{
		if (static_cast<size_t>(instrumentId) >= _books.size())
			_books.resize(static_cast<size_t>(instrumentId) + 1);
		if (_books[static_cast<size_t>(instrumentId)] != nullptr)
			return;
		_books[static_cast<size_t>(instrumentId)] = std::make_unique<Book>(width);
		_books[static_cast<size_t>(instrumentId)]->StartEmpty();
		_dirty.reserve(static_cast<size_t>(++_keptCount));   // room for every kept book, so the batch never allocates
	}

	// Route a builder's outputs through here: its books, trades and generic ticks on to the server, its order events into the order-built books, and its reads to the venue's book.
	void Attach(BookBuilder& books)
	{
		books.OnMarketByPrice = [this](Data::MarketByPrice& marketByPrice, std::span<uint8_t> span) { OnMarketByPrice(marketByPrice, span); };
		books.OnTrade = [this](const Data::Trade& trade, std::span<const uint8_t> src) { OnTrade(trade, src); };
		books.OnGenericTick = [this](const Data::Tick& tick) { OnGenericTick(tick); };
		books.OnOrders = [this](int32_t instrumentId, bool isPartial, Tools::Timestamp exchangeTimestamp, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp, std::span<const Data::Order> bids, std::span<const Data::Order> asks)
		{
			OnOrders(instrumentId, isPartial, exchangeTimestamp, sendingTimestamp, nicTimestamp, bids, asks);
		};
		books.OnMarketByOrderReset = [this](int32_t instrumentId) { OnMarketByOrderReset(instrumentId); };
		books.OnMarketByOrderSeeded = [this](int32_t instrumentId) { OnMarketByOrderSeeded(instrumentId); };
		books.ReadSide = [this](int32_t instrumentId, bool isBid, Data::Level* levels, int32_t capacity) { return ReadVenueSide(instrumentId, isBid, levels, capacity); };
		books.ReadQuantity = [this](int32_t instrumentId, bool isBid, int32_t ticks) { return ReadVenueQuantity(instrumentId, isBid, ticks); };
		books.Queue.ReadLevelQuantity = [this](int32_t instrumentId, bool isBid, int32_t ticks) { return ReadQueueQuantity(instrumentId, isBid, ticks); };
		books.Queue.IsPriceVisible = [this](int32_t instrumentId, bool isBid, int32_t ticks)
		{
			// Every price is visible while the server shows the order-built book: its full depth holds every order. Otherwise visible when the venue
			// shows fewer than its ten levels on the side, or the price is at or better than its tenth.
			const Book* book = Find(instrumentId);
			if (book != nullptr && book->ShowsOrders)
				return true;
			Data::Level levels[10];
			const int32_t count = ReadVenueSide(instrumentId, isBid, levels, 10);
			return count < 10 || (isBid ? ticks >= levels[9].Ticks : ticks <= levels[9].Ticks);
		};
	}

	// Close a batch, after the builder's EndBatch: publish every order-built book the batch wrote, then start the channel's orders over if a book asked.
	void EndBatch(BookBuilder& books)
	{
		// Step 1: Each written book's writes, in pieces the server applies whole; a book that fell back since has nothing to send, and one crossed with its event
		// still open while the server was told it trades keeps its writes for a later batch, as the builder holds its own: the rest of the event may uncross it.
		_closingInstrumentId = -1;
		size_t carried = 0;
		for (const int32_t instrumentId : _dirty)
		{
			Book& book = *_books[static_cast<size_t>(instrumentId)];
			if (book.ShowsOrders && book.EventOpen && book.OrderBook.IsCrossed() && !InAuctionOrHalt(book))
			{
				_dirty[carried++] = instrumentId;
				continue;
			}
			book.Dirty = false;
			if (book.ShowsOrders)
				PublishChanged(instrumentId, book);
		}
		_dirty.resize(carried);

		// Step 2: A disagreement or an unappliable event: every kept instrument is told its orders are void and awaits its next photo.
		if (!_restartRequested)
			return;
		_restartRequested = false;
		++Restarts;
		books.RestartOrders();
	}

	// The instrument's kept book, or null when it goes straight through.
	const Book* Find(int32_t instrumentId) const { return static_cast<size_t>(instrumentId) < _books.size() ? _books[static_cast<size_t>(instrumentId)].get() : nullptr; }

	// The indicative price at which the venue's best levels are CME's pre-open merge of the book's crossed orders, if they are: both venue bests at it, else the
	// one the merge moved (the venue's ask when its bid is the orders' own, else its bid), and each venue best exactly what merging its side there makes.
	static std::optional<int32_t> PreOpenMergePrice(const Book& book)
	{
		// Step 1: Crossed or locked orders, and a venue book with both sides.
		if (!book.OrderBook.IsCrossed() || book.VenueBook.Bids.Count == 0 || book.VenueBook.Asks.Count == 0)
			return std::nullopt;

		// Step 2: The price the merge would be at.
		const Data::Level& venueBid = book.VenueBook.Bids.Levels[0];
		const Data::Level& venueAsk = book.VenueBook.Asks.Levels[0];
		const int32_t mergeTicks = venueBid.Ticks == venueAsk.Ticks || venueBid.Ticks == book.OrderBook.Bids.BestTicks() ? venueAsk.Ticks : venueBid.Ticks;

		// Step 3: Each venue best is its side merged there.
		const Data::Level mergedBid = MergedBest(book, true, mergeTicks);
		const Data::Level mergedAsk = MergedBest(book, false, mergeTicks);
		const bool merged = mergedBid.Ticks == venueBid.Ticks && mergedBid.Quantity == venueBid.Quantity && mergedAsk.Ticks == venueAsk.Ticks && mergedAsk.Quantity == venueAsk.Quantity;
		return merged ? std::optional<int32_t>(mergeTicks) : std::nullopt;
	}

	// Whether the server was last told the instrument is in an auction (the library's auction states: pre-open, its no-cancel window, a new price indication, a cross) or a halt, where orders rest crossed.
	static bool InAuctionOrHalt(const Book& book) { return Data::TradingStatuses::IsAuction(book.TradingStatus) || book.TradingStatus == Data::TradingStatus::Halted; }

private:
	std::vector<std::unique_ptr<Book>> _books;   // by instrument id; null for an instrument that goes straight through
	std::vector<int32_t> _dirty;                 // instruments whose order-built writes await the batch end
	int32_t _keptCount = 0;
	int32_t _closingInstrumentId = -1;           // the instrument whose order events just closed an event: the builder's next tick for it is that event's close
	bool _restartRequested = false;              // a book disagreed or could not apply an event: the channel's orders start over at the batch end
	alignas(Data::MarketByPrice) uint8_t _tickBuffer[static_cast<size_t>(Data::MarketByPrice::SizeOf(MaxLevelsPerTick, MaxLevelsPerTick))]{};   // a published update, or a whole book

	Book* FindMutable(int32_t instrumentId) { return static_cast<size_t>(instrumentId) < _books.size() ? _books[static_cast<size_t>(instrumentId)].get() : nullptr; }

	// The venue's side best first: a kept instrument's own copy, otherwise the server's book, which is the venue's.
	int32_t ReadVenueSide(int32_t instrumentId, bool isBid, Data::Level* levels, int32_t capacity) const
	{
		const Book* book = Find(instrumentId);
		if (book != nullptr)
			return (isBid ? book->VenueBook.Bids : book->VenueBook.Asks).Read(levels, capacity);
		const Data::MarketByPrice64& publishedBook = ReadPublishedBook(instrumentId);
		int32_t count = 0;
		Data::SideByPrice64::Enumerator enumerator = (isBid ? publishedBook.Bids : publishedBook.Asks).GetEnumerator();
		while (count < capacity && enumerator.MoveNext())
			levels[count++] = enumerator.Current();
		return count;
	}

	// The venue's quantity at a price, from the same book.
	int32_t ReadVenueQuantity(int32_t instrumentId, bool isBid, int32_t ticks) const
	{
		const Book* book = Find(instrumentId);
		if (book != nullptr)
			return (isBid ? book->VenueBook.Bids : book->VenueBook.Asks).GetQuantity(ticks);
		const Data::MarketByPrice64& publishedBook = ReadPublishedBook(instrumentId);
		return isBid ? publishedBook.Bids.GetQuantity(ticks) : publishedBook.Asks.GetQuantity(ticks);
	}

	// The level total the queue tracker settles against: full depth from the orders while the server shows the order-built book, otherwise the venue's.
	int32_t ReadQueueQuantity(int32_t instrumentId, bool isBid, int32_t ticks) const
	{
		const Book* book = Find(instrumentId);
		if (book != nullptr && book->ShowsOrders)
			return book->FromOrders.GetQuantity(isBid ? Data::Side::Buy : Data::Side::Sell, ticks);
		return ReadVenueQuantity(instrumentId, isBid, ticks);
	}

	// A venue tick from the builder: on to the server unless the instrument shows its order-built book, and at an event's close the check that decides which book it shows.
	void OnMarketByPrice(Data::MarketByPrice& marketByPrice, std::span<uint8_t> span)
	{
		// Step 1: An instrument not kept by its orders goes straight through.
		const int32_t instrumentId = marketByPrice.TickHeader.InstrumentId;
		const bool closesEvent = _closingInstrumentId == instrumentId;
		_closingInstrumentId = -1;
		Book* book = FindMutable(instrumentId);
		if (book == nullptr)
		{
			Publish(marketByPrice, span);
			return;
		}

		// Step 2: The venue's book takes the tick, and the server too while it shows it; never stamped older than the server's book, which the order-built writes may have moved past the builder's own times.
		marketByPrice.TickHeader.ExchangeTimestamp = std::max(marketByPrice.TickHeader.ExchangeTimestamp, ReadPublishedBook(instrumentId).ExchangeTimestamp);
		book->VenueBook.Apply(marketByPrice, span);
		if (!book->ShowsOrders)
			Publish(marketByPrice, span);

		// Step 3: At an event's close, once the orders are whole, the best levels decide: agreeing, or crossed and shown merged by the venue in an auction or a halt the server
		// was told of, the server takes the order-built book; merged while the server was told Open, the venue's until they uncross; disagreeing, the venue's and the orders start over.
		if (!closesEvent || !book->Seeded || book->Pinned)
			return;
		const bool agrees = BestAgrees(book->OrderBook.Bids, book->VenueBook.Bids) && BestAgrees(book->OrderBook.Asks, book->VenueBook.Asks);
		const bool merged = !agrees && PreOpenMergePrice(*book).has_value();
		const bool showsCrossed = merged && InAuctionOrHalt(*book);
		PreOpenMerges += merged ? 1 : 0;
		MergesWhileOpen += merged && !showsCrossed ? 1 : 0;
		if ((agrees || showsCrossed) && !book->ShowsOrders && book->FromOrders.IsValid())
		{
			++Switches;
			book->ShowsOrders = true;
			book->Changed.Clear();
			book->TradedBidsCount = 0;
			book->TradedAsksCount = 0;
			PublishWhole(instrumentId, book->OrderBook);
		}
		else if (merged && !showsCrossed && book->ShowsOrders)
			ShowVenue(instrumentId, *book);
		else if (!agrees && !merged && book->ShowsOrders)
			Disagree(instrumentId, *book, "its best levels disagree with the venue's at an event close");
	}

	// A generic tick from the builder: a kept book notes a trading status the server is told, and the server takes every tick.
	void OnGenericTick(const Data::Tick& tick)
	{
		Book* book = tick.TickHeader.GenericTickType == Data::GenericTickType::TradingStatus ? FindMutable(tick.TickHeader.InstrumentId) : nullptr;
		if (book != nullptr)
			book->TradingStatus = tick.As<Data::TradingStatusUpdate>().TradingStatus;
		if (PublishGenericTick)
			PublishGenericTick(tick);
	}

	// A trade from the builder: the venue's book takes its lots as the server's would, an order-built book notes the prices for the close to restate, and the server takes it.
	void OnTrade(const Data::Trade& trade, std::span<const uint8_t> src)
	{
		Book* book = FindMutable(trade.TickHeader.InstrumentId);
		if (book != nullptr)
		{
			book->VenueBook.OnTrade(trade, src);
			if (book->ShowsOrders && (trade.AggressorSide == Data::AggressorSide::Buy || trade.AggressorSide == Data::AggressorSide::Sell))
				NoteTraded(*book, trade.AggressorSide == Data::AggressorSide::Sell, trade.LevelsAsSpan(src));
		}
		PublishTrade(trade, src);
	}

	// One instrument's order events: into full depth and the window, its writes gathered while the server shows the order-built book, and the close's restatements after them.
	void OnOrders(int32_t instrumentId, bool isPartial, Tools::Timestamp exchangeTimestamp, Tools::Timestamp sendingTimestamp, Tools::Timestamp nicTimestamp, std::span<const Data::Order> bids, std::span<const Data::Order> asks)
	{
		// Step 1: Only a kept instrument still building from its orders; a closing call marks the builder's next tick for it as the event's close.
		_closingInstrumentId = isPartial ? -1 : instrumentId;
		Book* book = FindMutable(instrumentId);
		if (book == nullptr || book->Pinned)
			return;

		// Step 2: The events into the books, the window's writes gathered only while the server shows them.
		book->EventOpen = isPartial;
		book->OrderBook.ExchangeTimestamp = exchangeTimestamp;
		book->OrderBook.SendingTimestamp = sendingTimestamp;
		book->OrderBook.NicTimestamp = nicTimestamp;
		if (book->ShowsOrders)
		{
			book->FromOrders.ApplyOrders(Data::Side::Buy, bids, book->OrderBook, book->Changed);
			book->FromOrders.ApplyOrders(Data::Side::Sell, asks, book->OrderBook, book->Changed);
		}
		else
		{
			Data::NoPriceLevelChanged noPriceLevelChanged;
			book->FromOrders.ApplyOrders(Data::Side::Buy, bids, book->OrderBook, noPriceLevelChanged);
			book->FromOrders.ApplyOrders(Data::Side::Sell, asks, book->OrderBook, noPriceLevelChanged);
		}

		// Step 3: An event the book could not apply: the orders no longer describe it.
		if (!book->FromOrders.IsValid())
		{
			Disagree(instrumentId, *book, "an order event could not be applied");
			return;
		}
		if (!book->ShowsOrders)
			return;

		// Step 4: The close restates every traded price at the order-built quantity, after the event's own writes; the book goes out at the batch end.
		if (!isPartial)
			RestateTraded(*book);
		if (!book->Dirty)
		{
			book->Dirty = true;
			_dirty.push_back(instrumentId);
		}
	}

	// An instrument's orders were forgotten: the server goes back to the venue's book, and the order-built one starts over until the next photo.
	void OnMarketByOrderReset(int32_t instrumentId)
	{
		Book* book = FindMutable(instrumentId);
		if (book == nullptr)
			return;
		if (book->ShowsOrders)
			ShowVenue(instrumentId, *book);
		book->FromOrders.Reset(book->OrderBook);
		book->StartEmpty();
		book->Seeded = false;
	}

	// An instrument's orders are whole: its order-built book may take over at the next event close that agrees.
	void OnMarketByOrderSeeded(int32_t instrumentId)
	{
		Book* book = FindMutable(instrumentId);
		if (book != nullptr)
			book->Seeded = true;
	}

	// The order-built book disagreed or broke: the server goes back to the venue's book, the channel's orders start over, and a third time the instrument stays on the venue's.
	void Disagree(int32_t instrumentId, Book& book, const char* reason)
	{
		++Disagreements;
		++book.Disagreements;
		if (book.ShowsOrders)
			ShowVenue(instrumentId, book);
		book.Pinned = book.Disagreements >= DisagreementsBeforePin;
		Pins += book.Pinned ? 1 : 0;
		_restartRequested = true;
		std::cout << "OrderBuiltBooks: instrument " << instrumentId << ": " << reason << " (orders bid " << BestOf(book.OrderBook.Bids) << " ask " << BestOf(book.OrderBook.Asks) << ", venue bid " << BestOf(book.VenueBook.Bids) << " ask "
		          << BestOf(book.VenueBook.Asks) << ")" << (book.Pinned ? "; it stays on the venue's book" : "; the channel's orders start over") << ".\n";
	}

	// The server takes the venue's book whole, and the order-built writes not yet sent are dropped.
	void ShowVenue(int32_t instrumentId, Book& book)
	{
		book.ShowsOrders = false;
		book.Changed.Clear();
		book.TradedBidsCount = 0;
		book.TradedAsksCount = 0;
		PublishWhole(instrumentId, book.VenueBook);
	}

	// Note the prices a trade took on the resting side, once each, for the close to restate; no room sends the whole book instead.
	static void NoteTraded(Book& book, bool restingIsBid, std::span<const Data::Level> tradedLevels)
	{
		int32_t* tradedTicks = restingIsBid ? book.TradedBidTicks : book.TradedAskTicks;
		int32_t& count = restingIsBid ? book.TradedBidsCount : book.TradedAsksCount;
		for (const Data::Level& level : tradedLevels)
		{
			if (std::find(tradedTicks, tradedTicks + count, level.Ticks) != tradedTicks + count)
				continue;
			if (count == TradedCapacity)
			{
				book.Changed.Overflowed = true;
				return;
			}
			tradedTicks[count++] = level.Ticks;
		}
	}

	// Each traded price at its order-built quantity, as one more write after the event's own; the server's copy then holds what the orders hold there.
	static void RestateTraded(Book& book)
	{
		for (int32_t i = 0; i < book.TradedBidsCount; ++i)
			book.Changed.OnPriceLevelChanged(Data::Side::Buy, book.TradedBidTicks[i], book.OrderBook.Bids.GetQuantity(book.TradedBidTicks[i]));
		for (int32_t i = 0; i < book.TradedAsksCount; ++i)
			book.Changed.OnPriceLevelChanged(Data::Side::Sell, book.TradedAskTicks[i], book.OrderBook.Asks.GetQuantity(book.TradedAskTicks[i]));
		book.TradedBidsCount = 0;
		book.TradedAsksCount = 0;
	}

	// The book's gathered writes as updates of at most MaxLevelsPerTick levels a side, in order; an overflow sends the whole book instead.
	void PublishChanged(int32_t instrumentId, Book& book)
	{
		// Step 1: Writes that did not fit: the whole book, which also covers every trade so far.
		ChangedLevels& changed = book.Changed;
		if (changed.Overflowed)
		{
			++WholeBooks;
			changed.Clear();
			book.TradedBidsCount = 0;
			book.TradedAsksCount = 0;
			PublishWhole(instrumentId, book.OrderBook);
			return;
		}

		// Step 2: The writes in pieces, each side in its own order; the sides are independent, so a piece may carry more of one than the other.
		const Tools::Timestamp exchangeTimestamp = std::max(book.OrderBook.ExchangeTimestamp, ReadPublishedBook(instrumentId).ExchangeTimestamp);
		int32_t bidsSent = 0;
		int32_t asksSent = 0;
		while (bidsSent < changed.BidsCount || asksSent < changed.AsksCount)
		{
			const int32_t bidsCount = std::min(MaxLevelsPerTick, changed.BidsCount - bidsSent);
			const int32_t asksCount = std::min(MaxLevelsPerTick, changed.AsksCount - asksSent);
			Data::MarketByPrice& tick = *reinterpret_cast<Data::MarketByPrice*>(_tickBuffer);
			tick.TickHeader = Data::TickHeader
			{
				.TickType = Data::TickType::MarketByPriceUpdate, .InstrumentId = instrumentId, .ExchangeTimestamp = exchangeTimestamp, .SendingTimestamp = book.OrderBook.SendingTimestamp, .NicTimestamp = book.OrderBook.NicTimestamp,
			};
			tick.BidsCount = bidsCount;
			tick.AsksCount = asksCount;
			std::memcpy(Data::MarketByPrice::GetBidsPtr(&tick), changed.Bids + bidsSent, sizeof(Data::Level) * static_cast<size_t>(bidsCount));
			std::memcpy(Data::MarketByPrice::GetAsksPtr(&tick), changed.Asks + asksSent, sizeof(Data::Level) * static_cast<size_t>(asksCount));
			Publish(tick, std::span<uint8_t>(_tickBuffer, static_cast<size_t>(tick.SizeOf())));
			bidsSent += bidsCount;
			asksSent += asksCount;
		}
		changed.Clear();
	}

	// One whole book to the server (the order-built window or the venue's levels), which takes exactly its levels; never stamped older than the server's book.
	template <typename WholeBook>
	void PublishWhole(int32_t instrumentId, const WholeBook& wholeBook)
	{
		std::span<uint8_t> span(_tickBuffer, sizeof(_tickBuffer));
		Data::MarketByPrice& tick = wholeBook.CopyToSnapshot(instrumentId, span);
		tick.TickHeader.ExchangeTimestamp = std::max(wholeBook.ExchangeTimestamp, ReadPublishedBook(instrumentId).ExchangeTimestamp);
		Publish(tick, span);
	}

	// Whether the order-built side's best level is the venue's, price and quantity; two empty sides agree.
	static bool BestAgrees(const Data::SideByPrice64& orderSide, const VenueBook::Side& venueSide)
	{
		if (orderSide.IsEmpty() || venueSide.Count == 0)
			return orderSide.IsEmpty() && venueSide.Count == 0;
		return orderSide.BestTicks() == venueSide.Levels[0].Ticks && orderSide.GetQuantity(orderSide.BestTicks()) == venueSide.Levels[0].Quantity;
	}

	// One side's best level once CME merges it at a price: its orders at that price or better summed there, from full depth, or its own best when none reach it.
	static Data::Level MergedBest(const Book& book, bool isBid, int32_t mergeTicks)
	{
		const Data::Side side = isBid ? Data::Side::Buy : Data::Side::Sell;
		const int32_t bestTicks = isBid ? book.OrderBook.Bids.BestTicks() : book.OrderBook.Asks.BestTicks();
		int32_t merged = 0;
		for (int32_t ticks = bestTicks; isBid ? ticks >= mergeTicks : ticks <= mergeTicks; ticks += isBid ? -1 : 1)
			merged += book.FromOrders.GetQuantity(side, ticks);
		return merged > 0 ? Data::Level{mergeTicks, merged} : Data::Level{bestTicks, book.FromOrders.GetQuantity(side, bestTicks)};
	}

	// One side's best level as text, for the log.
	static std::string BestOf(const Data::SideByPrice64& side) { return side.IsEmpty() ? "none" : std::to_string(side.GetQuantity(side.BestTicks())) + "@" + std::to_string(side.BestTicks()); }
	static std::string BestOf(const VenueBook::Side& side) { return side.Count == 0 ? "none" : std::to_string(side.Levels[0].Quantity) + "@" + std::to_string(side.Levels[0].Ticks); }
};

static_assert(Data::PriceLevelChanged<OrderBuiltBooks::ChangedLevels>);

} // namespace Mdp3
