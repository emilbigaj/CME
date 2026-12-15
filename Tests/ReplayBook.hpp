#pragma once

// The trading server's book wiring for a replay: the builder publishes through the order-built books into an in-memory
// market-by-price book that stands in for the server's, and reads it back through the same callbacks the server installs,
// so a recording drives exactly the path production runs.

#include "BookBuilder.hpp"
#include "MarketByPrice.hpp"
#include "OrderBuiltBooks.hpp"

#include <cstdint>
#include <span>

namespace Capture
{

// Apply a published book tick as the trading server does (Provider::Server::OnMarketByPrice, less the broadcast): a whole book becomes
// the update from the book held to it, an update's levels are set in order, and the tick is rewritten into its deltas in place.
inline void ApplyAsServer(Data::MarketByPrice64& book, const Data::MarketByPrice& marketByPrice, std::span<uint8_t> src)
{
	if (marketByPrice.TickHeader.TickType == Data::TickType::MarketByPriceSnapshot)
	{
		alignas(Data::MarketByPrice) uint8_t pastBuffer[Data::MarketByPrice::SizeOf(64, 64)];
		std::span<uint8_t> pastSpan(pastBuffer, sizeof(pastBuffer));
		book.CopyToSnapshot(marketByPrice.TickHeader.InstrumentId, pastSpan);
		alignas(Data::MarketByPrice) uint8_t updateBuffer[Data::MarketByPrice::SizeOf(128, 128)];
		std::span<uint8_t> deltaSpan(updateBuffer, sizeof(updateBuffer));
		Data::MarketByPrice::SnapshotAsUpdate(pastSpan, src, deltaSpan);
		book.TrySetAsDeltas(deltaSpan);
	}
	else if (marketByPrice.TickHeader.TickType == Data::TickType::MarketByPriceUpdate)
		book.TrySetAsDeltas(src);
}

// Take a trade's lots off a book as the trading server does, ahead of the book message.
inline void ApplyTradeAsServer(Data::MarketByPrice64& book, const Data::Trade& trade, std::span<const uint8_t> src)
{
	alignas(Data::MarketByPrice) uint8_t deltaBuffer[Data::Trade::s_maxSizeOfDelta];
	book.OnTrade(trade, src, std::span<uint8_t>(deltaBuffer, static_cast<size_t>(trade.SizeOfDelta())));
}

// Wire a builder to a book the way CmeServer does: through the order-built books (which pass every instrument straight through
// unless kept), ticks landing in the book as the server applies them, trades taking their lots off it ahead of the book message.
inline void WireReplayBook(Mdp3::BookBuilder& builder, Mdp3::OrderBuiltBooks& orderBuiltBooks, Data::MarketByPrice64& book)
{
	orderBuiltBooks.Publish = [&book](Data::MarketByPrice& marketByPrice, std::span<uint8_t> span) { ApplyAsServer(book, marketByPrice, span); };
	orderBuiltBooks.PublishTrade = [&book](const Data::Trade& trade, std::span<const uint8_t> src) { ApplyTradeAsServer(book, trade, src); };
	orderBuiltBooks.ReadPublishedBook = [&book](int32_t) -> const Data::MarketByPrice64& { return book; };
	orderBuiltBooks.Attach(builder);
}

} // namespace Capture
