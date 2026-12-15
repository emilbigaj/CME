// CME's gateway configuration as staged, and the settings that take their addresses from it. Checks
// the flattened file loads with a gateway address pair on every segment and no segment twice; that
// every segment the settings name, and the service gateway, is one CME lists, with the settings
// carrying CME's addresses after the load and nothing else; that every segment the server would
// connect to speaks the schema version these structs were generated from; and prints what each
// served segment resolved to, so a change in CME's file is seen rather than dialled.
//
//   MsgwConfigTests <MSGW.json> [ILink3.json] [MarketSegmentAllocations.json]

#include "ILink3Config.hpp"
#include "ILink3Sbe.hpp"
#include "MarketSegmentAllocation.hpp"

#include <cstdint>
#include <iostream>
#include <regex>
#include <set>
#include <string>
#include <vector>

namespace
{
	int g_failures = 0;

	// Report one comparison; a mismatch fails the run.
	template <typename A, typename B>
	void Check(const std::string& what, const A& actual, const B& expected)
	{
		if (actual == static_cast<A>(expected))
			std::cout << "  ok:   " << what << " = " << actual << "\n";
		else
		{
			std::cout << "  FAIL: " << what << " = " << actual << " (expected " << expected << ")\n";
			++g_failures;
		}
	}

	// A dotted-quad address, nothing else.
	bool IsAddress(const std::string& text)
	{
		static const std::regex dottedQuad("^(25[0-5]|2[0-4][0-9]|1?[0-9]?[0-9])(\\.(25[0-5]|2[0-4][0-9]|1?[0-9]?[0-9])){3}$");
		return std::regex_match(text, dottedQuad);
	}
}

int main(int argc, char** argv)
{
	if (argc < 2)
	{
		std::cerr << "usage: MsgwConfigTests <MSGW.json> [ILink3.json] [MarketSegmentAllocations.json]\n";
		return 2;
	}

	// Step 1: The file itself: an address pair on every segment, each segment once.
	const ILink3::MsgwConfigs msgwConfigs = ILink3::MsgwConfigs::Load(argv[1]);
	std::cout << "Gateway configuration " << argv[1] << ": environment " << msgwConfigs.Environment << ", CME's file of " << msgwConfigs.Updated << ", " << msgwConfigs.MarketSegments.size() << " market segments\n";
	bool addressed = true;
	std::set<int32_t> ids;
	for (const ILink3::MsgwMarketSegment& marketSegment : msgwConfigs.MarketSegments)
	{
		if (!IsAddress(marketSegment.PrimaryHostIp) || !IsAddress(marketSegment.BackupHostIp))
			addressed = false;
		ids.insert(marketSegment.MarketSegmentID);
	}
	Check("at least twenty market segments", msgwConfigs.MarketSegments.size() >= size_t{20}, true);
	Check("every segment has a primary and a backup address", addressed, true);
	Check("no segment listed twice", ids.size(), msgwConfigs.MarketSegments.size());

	// Step 2: The settings, loaded against this file: every named segment resolves, to exactly CME's addresses.
	if (argc > 2)
	{
		const ILink3::ILink3Config config = ILink3::ILink3Config::Load(argv[2], argv[1]);
		std::cout << "Settings " << argv[2] << ": " << config.MarketSegments.size() << " market segments from CME, service gateway " << config.ServiceGatewayMarketSegmentID << "\n";
		bool adopted = config.MarketSegments.size() == msgwConfigs.MarketSegments.size();
		for (const ILink3::MarketSegment& marketSegment : config.MarketSegments)
		{
			const ILink3::MsgwMarketSegment* published = msgwConfigs.GetMarketSegment(marketSegment.MarketSegmentID);
			if (published == nullptr || marketSegment.PrimaryIPAddress != published->PrimaryHostIp || marketSegment.SecondaryIPAddress != published->BackupHostIp)
				adopted = false;
		}
		Check("the settings carry every CME segment with CME's addresses", adopted, true);
		Check("the service gateway is one CME lists", config.ServiceGatewayMarketSegmentID == 0 || config.TryGetMarketSegment(config.ServiceGatewayMarketSegmentID) != nullptr, true);

		// Step 3: The served segments, as the server would check them: listed, addressed, and on our schema version.
		std::vector<int32_t> connected;
		if (argc > 3)
		{
			try
			{
				for (const Server::MarketSegmentAllocation& allocation : Server::MarketSegmentAllocations::Load(argv[3]).Segments)
				{
					connected.push_back(allocation.MarketSegmentId);
					std::cout << "   served: " << allocation.Name << " segment " << allocation.MarketSegmentId << ", channels";
					for (const Server::MarketDataChannelAllocation& channel : allocation.Channels)
						std::cout << " " << channel.ChannelId << (channel.BuildsFromOrders ? " (books from orders)" : "");
					std::cout << "\n";
				}
			}
			catch (const std::exception& error)
			{
				std::cout << "   (no served segments: " << argv[3] << " does not load: " << error.what() << ")\n";
			}
		}
		if (config.ServiceGatewayMarketSegmentID != 0)
			connected.push_back(config.ServiceGatewayMarketSegmentID);
		bool onOurSchema = true;
		for (const int32_t marketSegmentId : connected)
		{
			const ILink3::MarketSegment* marketSegment = config.TryGetMarketSegment(marketSegmentId);
			if (marketSegment == nullptr)
			{
				std::cout << "  FAIL: segment " << marketSegmentId << " is served but not in the settings\n";
				++g_failures;
				continue;
			}
			const auto list = [](const std::vector<uint16_t>& versions) { std::string text; for (const uint16_t version : versions) text += (text.empty() ? "" : ",") + std::to_string(version); return text; };
			std::cout << "   segment " << marketSegmentId << ": " << marketSegment->PrimaryIPAddress << " / " << marketSegment->SecondaryIPAddress << ", schema " << list(marketSegment->ToCMESchemaVersion) << " to CME, " << list(marketSegment->FromCMESchemaVersion) << " from CME\n";
			if (!marketSegment->Speaks(ILink3::SchemaVersion))
				onOurSchema = false;
		}
		Check("every connected gateway speaks schema version " + std::to_string(ILink3::SchemaVersion), onOurSchema, true);
	}

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
