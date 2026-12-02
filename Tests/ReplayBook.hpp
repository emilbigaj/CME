#pragma once

// The trading server's book wiring for a replay: the builder publishes into an in-memory
// market-by-price book and reads it back through the same callbacks the server installs, so a
// recording drives exactly the path production runs.

#include "BookBuilder.hpp"
#include "MarketByPrice.hpp"

#include <cstdint>
#include <span>

namespace Capture
{

// Wire a builder to a book the way CmeServer does: ticks land in the book, the builder reads sides and level quantities from it, and the queue tracker sees the visible window.
inline void WireReplayBook(Mdp3::BookBuilder& builder, Data::MarketByPrice64& book)
{
	builder.ReadSide = [&book](int32_t, bool isBid, Data::Level* levels, int32_t capacity)
	{
		const Data::SideByPrice64& side = isBid ? book.Bids : book.Asks;
		int32_t count = 0;
		Data::SideByPrice64::Enumerator enumerator = side.GetEnumerator();
		while (count < capacity && enumerator.MoveNext())
			levels[count++] = enumerator.Current();
		return count;
	};
	builder.OnMarketByPrice = [&book](Data::MarketByPrice&, std::span<uint8_t> span) { book.TrySet(span); };
	builder.OnTrade = [&book](const Data::Trade& trade, std::span<const uint8_t> src)
	{
		// As the trading server does: the trade's lots come off the book ahead of the book message.
		alignas(Data::MarketByPrice) uint8_t deltaBuffer[Data::Trade::s_maxSizeOfDelta];
		book.OnTrade(trade, src, std::span<uint8_t>(deltaBuffer, static_cast<size_t>(trade.SizeOfDelta())));
	};
	builder.Queue.ReadLevelQuantity = [&book](int32_t, bool isBid, int32_t ticks) { return isBid ? book.Bids.GetQuantity(ticks) : book.Asks.GetQuantity(ticks); };
	builder.Queue.IsPriceVisible = [&book](int32_t, bool isBid, int32_t ticks)
	{
		const Data::SideByPrice64& side = isBid ? book.Bids : book.Asks;
		if (side.Count() < 10)
			return true;
		Data::SideByPrice64::Enumerator enumerator = side.GetEnumerator();
		int32_t worst = 0;
		for (int32_t n = 0; n < 10 && enumerator.MoveNext(); ++n)
			worst = enumerator.Current().Ticks;
		return isBid ? ticks >= worst : ticks <= worst;
	};
}

} // namespace Capture
