// A live book for one instrument: looks it up in the security definitions (its market-data
// channel and price scale), joins the incremental feed, runs the book builder, and applies its
// ticks to a real server-side book, printing the top as it moves and every trade — the whole
// market-data path short of the trading server: feed -> packet walker -> book builder -> book.
//
//   Mdp3Book <config.xml> <secdef.dat> <securityId> [interfaceIp=10.210.19.34] [seconds=20]

#include "BookBuilder.hpp"
#include "MDP3Config.hpp"
#include "UdpReceiver.hpp"
#include "SecDefFile.hpp"
#include "MarketByPrice.hpp"   // Data::MarketByPrice64 (the server-side book)
#include "Timestamp.hpp"

#include <array>
#include <cstdint>
#include <iostream>
#include <string>

int main(int argc, char** argv)
{
	if (argc < 4)
	{
		std::cerr << "usage: Mdp3Book <config.xml> <secdef.dat> <securityId> [interfaceIp=10.210.19.34] [seconds=20]\n";
		return 2;
	}
	const int32_t securityId = std::stoi(argv[3]);
	const std::string interfaceIp = (argc > 4) ? argv[4] : "10.210.19.34";
	const int seconds = (argc > 5) ? std::stoi(argv[5]) : 20;

	try
	{
		// Step 1: The instrument tells us its channel and price scale.
		SecDef::SecDefFile secdef = SecDef::SecDefFile::Load(argv[2]);
		const SecDef::SecDef* instrument = secdef.GetBySecurityId(securityId);
		if (instrument == nullptr)
		{
			std::cerr << "SecurityID " << securityId << " not found in secdef.\n";
			return 1;
		}
		const double tickSize = instrument->InstrumentHeader256.AsInstrumentHeader().TickSize;
		std::cout << "Instrument " << securityId << " on market-data channel " << instrument->Channel
		          << ", tick " << tickSize << "\n";

		// Step 2: Join the channel's incremental feed.
		Mdp3::MDP3Configs config = Mdp3::MDP3Configs::Load(argv[1]);
		const Mdp3::MDP3ChannelConfig* channel = config.GetChannel(instrument->Channel);
		if (channel == nullptr)
		{
			std::cerr << "channel " << instrument->Channel << " not in config.\n";
			return 1;
		}
		const Mdp3::MDP3Config* feed = channel->Get("I", "A");
		Mdp3::UdpReceiver receiver;
		receiver.Join(feed->Ip, feed->Port, interfaceIp);
		const Mdp3::MDP3Config* snapshotFeed = channel->Get("S", "A");
		Mdp3::UdpReceiver snapshotReceiver;
		snapshotReceiver.Join(snapshotFeed->Ip, snapshotFeed->Port, interfaceIp);
		std::cout << "Joined " << feed->Id << " and " << snapshotFeed->Id << " on "
		          << interfaceIp << "; listening " << seconds << "s...\n\n";

		// Step 3: The builder feeds a real server-side book; print the top when it moves.
		Data::MarketByPrice64 book;
		Data::Level lastBid{}, lastAsk{};
		uint64_t updates = 0, trades = 0;
		Mdp3::BookBuilder builder;
		builder.ReadSide = [&book](int32_t, bool isBid, Data::Level* levels, int32_t capacity)
		{
			const Data::SideByPrice64& side = isBid ? book.Bids : book.Asks;
			int32_t count = 0;
			Data::SideByPrice64::Enumerator enumerator = side.GetEnumerator();
			while (count < capacity && enumerator.MoveNext())
				levels[count++] = enumerator.Current();
			return count;
		};
		builder.Subscribe(securityId, /*instrumentId*/ 0, tickSize, instrument->DisplayFactor(), instrument->MarketDepth);
		int32_t deepestBids = 0;
		int32_t deepestAsks = 0;
		int32_t crossedTicks = 0;
		builder.OnMarketByPrice = [&](Data::MarketByPrice&, std::span<uint8_t> span)
		{
			++updates;
			book.TrySet(span);
			// The venue's window is the whole book: a side deeper than the market depth means stale levels are surviving.
			deepestBids = std::max(deepestBids, book.Bids.Count());
			deepestAsks = std::max(deepestAsks, book.Asks.Count());
			// A locked or crossed book is a phantom at the touch: the venue matches, it never locks.
			if (book.Bids.Count() > 0 && book.Asks.Count() > 0 && book.BestBid().Ticks >= book.BestAsk().Ticks)
				++crossedTicks;
			const Data::Level bid = book.BestBid();
			const Data::Level ask = book.BestAsk();
			if (bid.Ticks != lastBid.Ticks || bid.Quantity != lastBid.Quantity || ask.Ticks != lastAsk.Ticks || ask.Quantity != lastAsk.Quantity)
			{
				std::cout << "book  " << bid.Quantity << " x " << bid.Ticks * tickSize
				          << "  |  " << ask.Ticks * tickSize << " x " << ask.Quantity << "\n";
				lastBid = bid;
				lastAsk = ask;
			}
		};
		builder.OnTrade = [&](const Data::Trade& trade, std::span<const uint8_t> src)
		{
			++trades;
			std::cout << "TRADE";
			for (const Data::Level& level : trade.LevelsAsSpan(src))
				std::cout << " " << level.Quantity << " @ " << level.Ticks * tickSize;
			std::cout << (trade.AggressorSide == Data::AggressorSide::Buy ? "  (buyer)" : trade.AggressorSide == Data::AggressorSide::Sell ? "  (seller)" : "") << "\n";
		};

		// Step 4: Pump the feed into the builder for the window.
		std::array<uint8_t, 65536> buffer{};
		const int64_t deadline = Tools::Timestamp::UtcNow().NanosSinceEpoch + static_cast<int64_t>(seconds) * 1'000'000'000LL;
		while (Tools::Timestamp::UtcNow().NanosSinceEpoch < deadline)
		{
			const ssize_t n = receiver.Recv(buffer);
			if (n > 0)
			{
				builder.OnPacket(std::span<const uint8_t>(buffer.data(), static_cast<size_t>(n)), Tools::Timestamp::UtcNow());
				builder.EndBatch();
			}
			while (builder.StaleCount() > 0)
			{
				const ssize_t s = snapshotReceiver.Recv(buffer);
				if (s <= 0)
					break;
				builder.OnSnapshotPacket(std::span<const uint8_t>(buffer.data(), static_cast<size_t>(s)), Tools::Timestamp::UtcNow());
			}
		}

		// Step 5: The tallies the recovery layer will care about.
		std::cout << "\n---- " << updates << " book updates, " << trades << " trades, "
		          << builder.SnapshotResyncs << " snapshot resyncs, " << builder.PacketGaps << " packet gaps, "
		          << builder.StaleGathered << " stale-gathered, " << builder.BulkDeletes << " bulk deletes, "
		          << builder.GapResyncs << " gap resyncs, " << builder.CrossedResyncs << " crossed resyncs, " << builder.OverflowResyncs << " overflow resyncs ----\n";
		std::cout << "deepest book seen: " << deepestBids << " bids, " << deepestAsks << " asks (window " << instrument->MarketDepth << "), crossed ticks: " << crossedTicks << "\n";
		const bool windowHeld = deepestBids <= instrument->MarketDepth && deepestAsks <= instrument->MarketDepth;
		if (!windowHeld)
			std::cout << "FAIL: the book exceeded the venue's window; stale levels are surviving.\n";
		if (crossedTicks > 0)
			std::cout << "FAIL: the book locked or crossed; a phantom level is sitting at the touch.\n";
		return updates > 0 && windowHeld && crossedTicks == 0 ? 0 : 1;
	}
	catch (const std::exception& error)
	{
		std::cerr << "error: " << error.what() << "\n";
		return 1;
	}
}
