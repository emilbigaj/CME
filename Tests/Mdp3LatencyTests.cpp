// Measures the market-data pipeline's hand-off latency on a live channel: adapter arrival stamp to
// a finished tick parsed AND applied to the ten-level market-by-price book — the exact production
// path: kernel bypass on both Solarflare ports -> feed arbitration -> packet walker -> book
// builder -> tick -> book apply. Every published book update and trade contributes one sample of
// three spans:
//
//   wire -> applied   the headline: book updated, strategy-consumable, minus the adapter stamp
//   wire -> receive   delivery and any burst queueing before our poll picked the packet up
//   receive -> applied the software span alone: parse, book build, tick layout, book apply
//
// The adapter clock free-runs (no precision-time daemon disciplines it) and drifts millisecondS
// per second against ours, so wire-based spans are calibrated by fitting a line through the
// per-quarter-second minima of the receive-minus-wire gap — the drift is linear and a busy-polling
// reader picks quiet packets up within a microsecond, so the fitted floor is the clock error and
// what stands above it is real delay, relative to the fastest pickup observed.
//
//   Mdp3Latency <MDP3.json> <secdef.dat> <securityId[,securityId...]> [interfaceIpA=172.17.163.103] [interfaceIpB=172.17.163.94] [seconds=60] [core=12]

#include "BookBuilder.hpp"
#include "EfViReceiver.hpp"
#include "FeedArbitrator.hpp"
#include "LowLatency.hpp"
#include "MDP3Config.hpp"
#include "MarketByPrice.hpp"   // Data::MarketByPrice64 (the server-side book the ticks land in)
#include "SecDefFile.hpp"
#include "Timestamp.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

namespace
{

// One published tick's raw stamps; the spans are computed after the run, once the clock drift is fitted.
struct Sample
{
	int64_t NicNanos = 0;       // adapter arrival stamp of the packet that finished the tick (0 = adapter could not stamp)
	int64_t ReceiveNanos = 0;   // our clock just after the arbitrated receive returned the packet
	int64_t AppliedNanos = 0;   // our clock once the tick is laid out and applied to the book
	bool IsTrade = false;
};

// Sort a span list and print its distribution on one line.
void PrintPercentiles(const char* label, std::vector<int64_t>& spans)
{
	if (spans.empty())
	{
		std::cout << label << ": no samples\n";
		return;
	}
	std::sort(spans.begin(), spans.end());
	auto at = [&](double q) { return spans[std::min(spans.size() - 1, static_cast<size_t>(q * static_cast<double>(spans.size())))]; };
	std::cout << label << ": n=" << spans.size()
	          << "  min=" << spans.front()
	          << "  p50=" << at(0.50)
	          << "  p90=" << at(0.90)
	          << "  p99=" << at(0.99)
	          << "  p99.9=" << at(0.999)
	          << "  p99.99=" << at(0.9999)
	          << "  max=" << spans.back() << "  (ns)\n    worst:";
	for (size_t i = spans.size() > 8 ? spans.size() - 8 : 0; i < spans.size(); ++i)
		std::cout << " " << spans[i];
	std::cout << "\n";
}

} // namespace

int main(int argc, char** argv)
{
	if (argc < 4)
	{
		std::cerr << "usage: Mdp3Latency <MDP3.json> <secdef.dat> <securityId[,securityId...]> [interfaceIpA=172.17.163.103] [interfaceIpB=172.17.163.94] [seconds=60] [core=12]\n";
		return 2;
	}
	std::vector<int32_t> securityIds;
	{
		std::stringstream list(argv[3]);
		std::string one;
		while (std::getline(list, one, ','))
			securityIds.push_back(std::stoi(one));
	}
	const std::string interfaceIpA = (argc > 4) ? argv[4] : "172.17.163.103";
	const std::string interfaceIpB = (argc > 5) ? argv[5] : "172.17.163.94";
	const int seconds = (argc > 6) ? std::stoi(argv[6]) : 60;
	const int core = (argc > 7) ? std::stoi(argv[7]) : 12;

	try
	{
		// Step 1: The instruments name the channel and their price scales; the reader owns one pinned core like production.
		Tools::LowLatency::PinCurrentThreadToCore(core);
		SecDef::SecDefFile secdef = SecDef::SecDefFile::Load(argv[2]);
		Mdp3::MDP3Configs config = Mdp3::MDP3Configs::Load(argv[1]);
		const Mdp3::MDP3ChannelConfig* channel = nullptr;
		std::vector<const SecDef::SecDef*> instruments;
		for (const int32_t securityId : securityIds)
		{
			const SecDef::SecDef* instrument = secdef.GetBySecurityId(securityId);
			if (instrument == nullptr)
			{
				std::cerr << "SecurityID " << securityId << " not found in secdef.\n";
				return 1;
			}
			const Mdp3::MDP3ChannelConfig* instrumentChannel = config.GetChannel(instrument->Channel);
			if (instrumentChannel == nullptr || (channel != nullptr && instrumentChannel != channel))
			{
				std::cerr << "all instruments must share one configured channel.\n";
				return 1;
			}
			channel = instrumentChannel;
			instruments.push_back(instrument);
		}

		// Step 2: The production receive stack — both incremental sides by kernel bypass, the snapshot feed for recovery.
		const Mdp3::MDP3Config* feedA = channel->Get("I", "A");
		const Mdp3::MDP3Config* feedB = channel->Get("I", "B");
		const Mdp3::MDP3Config* snapshotFeed = channel->Get("S", "A");
		if (feedA == nullptr || snapshotFeed == nullptr)
		{
			std::cerr << "channel " << channel->ChannelId << " lacks an incremental or snapshot feed.\n";
			return 1;
		}
		Mdp3::FeedArbitrator<Mdp3::EfViReceiver> arbitrator;
		arbitrator.A.Join(feedA->Ip, feedA->Port, interfaceIpA);
		if (feedB != nullptr)
		{
			arbitrator.B.Join(feedB->Ip, feedB->Port, interfaceIpB);
			arbitrator.HasB = true;
		}
		Mdp3::EfViReceiver snapshotReceiver;
		std::cout << instruments.size() << " instruments on channel " << channel->ChannelId << " (" << channel->Label << "); joined "
		          << feedA->Id << " on " << interfaceIpA << (arbitrator.HasB ? " and " + feedB->Id + " on " + interfaceIpB : std::string())
		          << " via kernel bypass, core " << core << "; measuring " << seconds << "s...\n";

		// Step 3: The book builder feeding one real server-side book per instrument, stamps taken once the tick has landed in it.
		std::vector<std::unique_ptr<Data::MarketByPrice64>> books;
		Mdp3::BookBuilder builder;
		builder.ReadSide = [&books](int32_t instrumentId, bool isBid, Data::Level* levels, int32_t capacity)
		{
			const Data::SideByPrice64& side = isBid ? books[static_cast<size_t>(instrumentId)]->Bids : books[static_cast<size_t>(instrumentId)]->Asks;
			int32_t count = 0;
			Data::SideByPrice64::Enumerator enumerator = side.GetEnumerator();
			while (count < capacity && enumerator.MoveNext())
				levels[count++] = enumerator.Current();
			return count;
		};
		for (const SecDef::SecDef* instrument : instruments)
		{
			builder.Subscribe(instrument->SecurityID(), static_cast<int32_t>(books.size()), instrument->InstrumentHeader256.AsInstrumentHeader().TickSize, instrument->DisplayFactor(), instrument->MarketDepth);
			books.push_back(std::make_unique<Data::MarketByPrice64>());
		}
		std::vector<Sample> samples;
		samples.resize(8'000'000);   // touch every page now: a growing vector's page faults would charge the pipeline for bench memory
		samples.clear();
		int64_t nicNanos = 0;
		int64_t receiveNanos = 0;
		builder.OnMarketByPrice = [&](Data::MarketByPrice& tick, std::span<uint8_t> span)
		{
			// The strategy-consumable moment: the tick laid out and applied to the ten-level book.
			books[static_cast<size_t>(tick.TickHeader.InstrumentId)]->TrySet(span);
			samples.push_back(Sample{nicNanos, receiveNanos, Tools::Timestamp::UtcNow().NanosSinceEpoch, false});
		};
		builder.OnTrade = [&](const Data::Trade&, std::span<const uint8_t>)
		{
			samples.push_back(Sample{nicNanos, receiveNanos, Tools::Timestamp::UtcNow().NanosSinceEpoch, true});
		};

		// Step 4: The production pump, with one stamp pair taken around each arbitrated receive.
		std::array<uint8_t, 65536> buffer{};
		uint64_t packets = 0;
		uint64_t unstampedPackets = 0;
		uint64_t previousAPackets = 0;
		const int64_t deadline = Tools::Timestamp::UtcNow().NanosSinceEpoch + static_cast<int64_t>(seconds) * 1'000'000'000LL;
		while (Tools::Timestamp::UtcNow().NanosSinceEpoch < deadline)
		{
			const ssize_t n = arbitrator.Recv(buffer);
			if (n > 0)
			{
				// The side whose delivered count moved is the one whose arrival stamp belongs to this packet.
				receiveNanos = Tools::Timestamp::UtcNow().NanosSinceEpoch;
				nicNanos = (arbitrator.APackets != previousAPackets ? arbitrator.A : arbitrator.B).LastNicTimestamp.NanosSinceEpoch;
				previousAPackets = arbitrator.APackets;
				++packets;
				if (nicNanos == 0)
					++unstampedPackets;
				builder.OnPacket(std::span<const uint8_t>(buffer.data(), static_cast<size_t>(n)), Tools::Timestamp(nicNanos));
				builder.EndBatch();   // one packet per sample: the bench measures each packet's own NIC-to-book time
			}
			if (builder.StaleCount() > 0)
			{
				if (!snapshotReceiver.IsOpen())
					snapshotReceiver.Join(snapshotFeed->Ip, snapshotFeed->Port, interfaceIpA);
				const ssize_t snapshotBytes = snapshotReceiver.Recv(buffer);
				if (snapshotBytes > 0)
				{
					receiveNanos = Tools::Timestamp::UtcNow().NanosSinceEpoch;
					nicNanos = snapshotReceiver.LastNicTimestamp.NanosSinceEpoch;
					builder.OnSnapshotPacket(std::span<const uint8_t>(buffer.data(), static_cast<size_t>(snapshotBytes)), Tools::Timestamp(nicNanos));
				}
			}
			else if (snapshotReceiver.IsOpen())
				snapshotReceiver.Close();
		}
		arbitrator.Close();

		// Step 5: Fit the free-running adapter clock: a line through the per-quarter-second minima of the
		// receive-minus-wire gap tracks the linear drift; delay is what stands above the fitted floor.
		const int64_t firstNanos = samples.empty() ? 0 : samples.front().ReceiveNanos;
		std::vector<int64_t> bucketMinimum;
		for (const Sample& sample : samples)
		{
			if (sample.NicNanos == 0)
				continue;
			const size_t bucket = static_cast<size_t>((sample.ReceiveNanos - firstNanos) / 250'000'000LL);
			if (bucket >= bucketMinimum.size())
				bucketMinimum.resize(bucket + 1, INT64_MAX);
			bucketMinimum[bucket] = std::min(bucketMinimum[bucket], sample.ReceiveNanos - sample.NicNanos);
		}
		double sumT = 0, sumO = 0, sumTT = 0, sumTO = 0;
		size_t fitted = 0;
		for (size_t bucket = 0; bucket < bucketMinimum.size(); ++bucket)
		{
			if (bucketMinimum[bucket] == INT64_MAX)
				continue;
			const double t = static_cast<double>(bucket);
			const double o = static_cast<double>(bucketMinimum[bucket]);
			sumT += t; sumO += o; sumTT += t * t; sumTO += t * o;
			++fitted;
		}
		const double slope = fitted > 1 ? (sumTO - sumT * sumO / static_cast<double>(fitted)) / (sumTT - sumT * sumT / static_cast<double>(fitted)) : 0.0;
		const double intercept = fitted > 0 ? (sumO - slope * sumT) / static_cast<double>(fitted) : 0.0;
		auto fittedOffset = [&](int64_t receiveNanosAt)
		{
			return static_cast<int64_t>(intercept + slope * (static_cast<double>(receiveNanosAt - firstNanos) / 250'000'000.0));
		};

		// Step 6: The drift is not perfectly linear (the fit leaves a slow wander of tens of microseconds
		// over minutes), so a second pass tracks it locally: per second, the smallest fit residual is that
		// moment's true clock error, and only what stands above this local floor is real delay.
		std::vector<int64_t> localFloor;
		for (const Sample& sample : samples)
		{
			if (sample.NicNanos == 0)
				continue;
			const size_t second = static_cast<size_t>((sample.ReceiveNanos - firstNanos) / 1'000'000'000LL);
			if (second >= localFloor.size())
				localFloor.resize(second + 1, INT64_MAX);
			localFloor[second] = std::min(localFloor[second], sample.ReceiveNanos - sample.NicNanos - fittedOffset(sample.ReceiveNanos));
		}
		for (size_t second = 0; second < localFloor.size(); ++second)
			if (localFloor[second] == INT64_MAX)
				localFloor[second] = second > 0 ? localFloor[second - 1] : 0;

		// Step 7: The three spans, floored so the fastest pickup each second reads as zero; book updates and trades pooled and split.
		std::vector<int64_t> wireToApplied, wireToReceive, receiveToApplied, bookSpans, tradeSpans;
		for (const Sample& sample : samples)
		{
			const int64_t software = sample.AppliedNanos - sample.ReceiveNanos;
			receiveToApplied.push_back(software);
			(sample.IsTrade ? tradeSpans : bookSpans).push_back(software);
			if (sample.NicNanos == 0)
				continue;
			const int64_t offset = fittedOffset(sample.ReceiveNanos) + localFloor[static_cast<size_t>((sample.ReceiveNanos - firstNanos) / 1'000'000'000LL)];
			wireToApplied.push_back(sample.AppliedNanos - sample.NicNanos - offset);
			wireToReceive.push_back(sample.ReceiveNanos - sample.NicNanos - offset);
		}
		std::cout << "\n" << packets << " packets delivered (A " << arbitrator.APackets << ", B " << arbitrator.BPackets
		          << ", duplicates " << arbitrator.Duplicates << ", gaps " << builder.PacketGaps << ", snapshot rebuilds " << builder.SnapshotResyncs
		          << " of which mid-run: gap " << builder.GapResyncs << ", crossed " << builder.CrossedResyncs << ", overflow " << builder.OverflowResyncs
		          << "); adapter clock drift " << static_cast<int64_t>(slope * 4.0) << " ns/s, spans relative to the fastest pickup\n\n";
		if (unstampedPackets > 0)
			std::cout << unstampedPackets << " packets carried no adapter stamp\n";
		PrintPercentiles("wire -> applied  (NicTimestamp -> book updated)", wireToApplied);
		PrintPercentiles("wire -> receive  (delivery + burst queueing)   ", wireToReceive);
		PrintPercentiles("receive -> applied (parse + build + apply)     ", receiveToApplied);
		PrintPercentiles("  book updates alone", bookSpans);
		PrintPercentiles("  trades alone", tradeSpans);
		return samples.empty() ? 1 : 0;
	}
	catch (const std::exception& error)
	{
		std::cerr << "error: " << error.what() << "\n";
		return 1;
	}
}
