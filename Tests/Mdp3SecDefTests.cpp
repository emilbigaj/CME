// Writes a security-definition file from channels' Instrument Replay feeds, in the exact shape of
// CME's secdef.dat (one line per instrument, tag=value fields separated by the start-of-heading
// byte), so SecDefFile::Load reads it unchanged. CME publishes no such file for the Certification
// environment: the certification engine's instruments exist only on this feed, under SecurityIDs
// of its own, and the certification programs find the written file by its directory name sorting
// above the dated weekly ones.
//
// One replay cycle carries every definition on a channel (TotNumReports of them), so each join runs
// until that many distinct instruments are in hand or its time is up.
//
//   Mdp3SecDef <MDP3.json> <channelIds e.g. 901,902,905> <out secdef.dat> [interfaceIp=10.210.19.34] [secondsPerChannel=30]

#include "MDP3Config.hpp"
#include "PacketWalker.hpp"
#include "UdpReceiver.hpp"
#include "Mdp3Sbe.hpp"
#include "Timestamp.hpp"

#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <sstream>
#include <string>
#include <vector>

namespace
{

constexpr int64_t NullMantissa = INT64_MAX;   // the wire's "no value" for every nullable decimal

// A nine-decimal mantissa as the file writes it ("25.000000000"), exactly, with no float in between.
std::string Fixed9(int64_t mantissa)
{
	const bool negative = mantissa < 0;
	const uint64_t magnitude = negative ? static_cast<uint64_t>(-(mantissa + 1)) + 1 : static_cast<uint64_t>(mantissa);
	char text[40];
	std::snprintf(text, sizeof(text), "%s%llu.%09llu", negative ? "-" : "", static_cast<unsigned long long>(magnitude / 1'000'000'000ULL), static_cast<unsigned long long>(magnitude % 1'000'000'000ULL));
	return text;
}

// An event time (nanoseconds since the epoch) as the file writes it: YYYYMMDDHHMMSS and six zeros.
std::string EventTime(uint64_t nanosSinceEpoch)
{
	using namespace std::chrono;
	const sys_time<nanoseconds> at{nanoseconds(static_cast<int64_t>(nanosSinceEpoch))};
	const sys_days day = floor<days>(at);
	const year_month_day date{day};
	const hh_mm_ss<nanoseconds> time{at - day};
	char text[32];
	std::snprintf(text, sizeof(text), "%04d%02u%02u%02lld%02lld%02lld000000", static_cast<int>(date.year()), static_cast<unsigned>(date.month()), static_cast<unsigned>(date.day()),
		static_cast<long long>(time.hours().count()), static_cast<long long>(time.minutes().count()), static_cast<long long>(time.seconds().count()));
	return text;
}

// One line under construction: fields appended in tag order, each closed by the start-of-heading byte.
struct Line
{
	std::string Text = "35=d\x01";

	void Add(int tag, const std::string& value) { Text += std::to_string(tag) + "=" + value + "\x01"; }
	void Add(int tag, int64_t value) { Add(tag, std::to_string(value)); }
	void AddMantissa(int tag, int64_t mantissa) { if (mantissa != NullMantissa) Add(tag, Fixed9(mantissa)); }
};

// The fields a future and a spread share, in the file's order.
template <typename Definition>
void AddCommon(Line& line, const Definition& definition)
{
	line.Add(1682, static_cast<int64_t>(definition.MDSecurityTradingStatus));
	line.Add(1180, definition.ApplID);
	line.Add(1300, definition.MarketSegmentID);
	line.Add(207, definition.SecurityExchange.ToString());
	line.Add(1151, definition.SecurityGroup.ToString());
	line.Add(6937, definition.Asset.ToString());
	line.Add(55, definition.Symbol.ToString());
	line.Add(48, definition.SecurityID);
	line.Add(167, definition.SecurityType.ToString());
	if (definition.MaturityMonthYear.Year != UINT16_MAX)
	{
		char maturity[16];
		std::snprintf(maturity, sizeof(maturity), "%04u%02u", static_cast<unsigned>(definition.MaturityMonthYear.Year), static_cast<unsigned>(definition.MaturityMonthYear.Month));
		line.Add(200, maturity);
	}
}

// The price scale, band and reference, in the file's order.
template <typename Definition>
void AddPrices(Line& line, const Definition& definition)
{
	line.AddMantissa(969, definition.MinPriceIncrement.Mantissa);
	line.AddMantissa(9787, definition.DisplayFactor.Mantissa);
	line.AddMantissa(1149, definition.HighLimitPrice.Mantissa);
	line.AddMantissa(1148, definition.LowLimitPrice.Mantissa);
	line.AddMantissa(1150, definition.TradingReferencePrice.Mantissa);
}

// The events (activation, last eligible trade date) and the book feed's depth, in the file's order.
template <typename Groups>
void AddEventsAndDepth(Line& line, const Groups& groups)
{
	for (const auto& event : groups.NoEvents())
	{
		line.Add(865, static_cast<int64_t>(event.EventType));
		line.Add(1145, EventTime(event.EventTime));
	}
	// The order path prices by the market-by-price window; the file names that feed alone.
	for (const auto& feedType : groups.NoMDFeedTypes())
		if (feedType.MDFeedType.ToString() == "GBX")
		{
			line.Add(1022, feedType.MDFeedType.ToString());
			line.Add(264, feedType.MarketDepth);
		}
}

} // namespace

int main(int argc, char** argv)
{
	if (argc < 4)
	{
		std::cerr << "usage: Mdp3SecDef <MDP3.json> <channelIds e.g. 901,902,905> <out secdef.dat> [interfaceIp=10.210.19.34] [secondsPerChannel=30]\n";
		return 2;
	}
	std::vector<int32_t> channelIds;
	{
		std::stringstream list(argv[2]);
		std::string one;
		while (std::getline(list, one, ','))
			channelIds.push_back(std::stoi(one));
	}
	const std::filesystem::path outputPath = argv[3];
	const std::string interfaceIp = (argc > 4) ? argv[4] : "10.210.19.34";
	const int secondsPerChannel = (argc > 5) ? std::stoi(argv[5]) : 30;

	try
	{
		Mdp3::MDP3Configs config = Mdp3::MDP3Configs::Load(argv[1]);
		std::map<int32_t, std::string> lineBySecurityId;
		std::array<uint8_t, 65536> buffer{};
		for (const int32_t channelId : channelIds)
		{
			// Step 1: The channel's Instrument Replay feed.
			const Mdp3::MDP3ChannelConfig* channel = config.GetChannel(channelId);
			const Mdp3::MDP3Config* feed = channel != nullptr ? channel->Get("N", "A") : nullptr;
			if (feed == nullptr)
			{
				std::cerr << "channel " << channelId << " has no Instrument Replay feed in the config.\n";
				return 1;
			}
			Mdp3::UdpReceiver receiver;
			receiver.Join(feed->Ip, feed->Port, interfaceIp);
			std::cout << "channel " << channelId << " (" << channel->Label << "): joined " << feed->Id << " " << feed->Ip << ":" << feed->Port << "\n";

			// Step 2: Walk the replay until one whole cycle is in hand or the time is up.
			uint32_t totalReports = 0;
			size_t before = lineBySecurityId.size();
			const int64_t deadline = Tools::Timestamp::UtcNow().NanosSinceEpoch + static_cast<int64_t>(secondsPerChannel) * 1'000'000'000LL;
			while (Tools::Timestamp::UtcNow().NanosSinceEpoch < deadline && (totalReports == 0 || lineBySecurityId.size() - before < totalReports))
			{
				const ssize_t n = receiver.Recv(buffer);
				if (n <= 0)
					continue;
				Mdp3::PacketWalker walker(std::span<const uint8_t>(buffer.data(), static_cast<size_t>(n)));
				Mdp3::MessageView message;
				while (walker.TryNext(message))
				{
					if (message.TemplateId == Mdp3::MDInstrumentDefinitionFuture::TemplateId)
					{
						const Mdp3::MDInstrumentDefinitionFuture& future = *message.As<Mdp3::MDInstrumentDefinitionFuture>();
						totalReports = future.TotNumReports;
						Line line;
						AddCommon(line, future);
						AddPrices(line, future);
						line.AddMantissa(1147, future.UnitOfMeasureQty.Mantissa);
						AddEventsAndDepth(line, Mdp3::MDInstrumentDefinitionFutureGroups::Of(future));
						lineBySecurityId[future.SecurityID] = line.Text;
					}
					else if (message.TemplateId == Mdp3::MDInstrumentDefinitionSpread::TemplateId)
					{
						const Mdp3::MDInstrumentDefinitionSpread& spread = *message.As<Mdp3::MDInstrumentDefinitionSpread>();
						totalReports = spread.TotNumReports;
						Line line;
						AddCommon(line, spread);
						line.Add(762, spread.SecuritySubType.ToString());
						AddPrices(line, spread);
						Mdp3::MDInstrumentDefinitionSpreadGroups groups = Mdp3::MDInstrumentDefinitionSpreadGroups::Of(spread);
						AddEventsAndDepth(line, groups);
						Sbe::GroupReader<Mdp3::MDInstrumentDefinitionSpread_NoLegs> legs = groups.NoLegs();
						line.Add(555, legs.Count());
						for (const Mdp3::MDInstrumentDefinitionSpread_NoLegs& leg : legs)
						{
							line.Add(602, leg.LegSecurityID);
							line.Add(624, static_cast<int64_t>(leg.LegSide));
							line.Add(623, leg.LegRatioQty);
						}
						lineBySecurityId[spread.SecurityID] = line.Text;
					}
				}
			}
			std::cout << "  " << (lineBySecurityId.size() - before) << " definitions" << (totalReports != 0 ? " of " + std::to_string(totalReports) + " the replay announces" : std::string()) << "\n";
		}

		// Step 3: The file, one line per instrument, ordered by SecurityID.
		std::filesystem::create_directories(outputPath.parent_path());
		std::ofstream out(outputPath);
		if (!out.is_open())
			throw std::runtime_error("cannot write " + outputPath.string());
		for (const auto& [securityId, text] : lineBySecurityId)
			out << text << "\n";
		std::cout << "wrote " << lineBySecurityId.size() << " instruments to " << outputPath << "\n";
		return lineBySecurityId.empty() ? 1 : 0;
	}
	catch (const std::exception& error)
	{
		std::cerr << "error: " << error.what() << "\n";
		return 1;
	}
}
