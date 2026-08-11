#pragma once

// The market segments this machine trades and how each maps onto the hardware. A market
// segment is the unit everything is organised around — one order-entry gateway, one
// market-data channel, one shared-memory core group, and the cores its threads pin to — so
// one segment's whole pipeline (market data, execution, and the strategy beside them) shares
// one core complex and its cache.
//
// The mapping is a property of the machine, not the environment — the same segment layout
// serves New Release and Production — so each environment keeps an identical copy beside its
// server settings (/mnt/S/CME/<Environment>/Config/MarketSegmentAllocations.json), referenced from there.

#include "Json.hpp"
#include "LowLatency.hpp"   // Tools::LowLatency (the machine's core topology)

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace Server
{

// One market segment: its name, the venue identities it joins, and the machine resources it
// owns.
struct MarketSegmentAllocation
{
	std::string Name;                          // what this segment is called, e.g. "S&P 500"
	int32_t MarketSegmentId = 0;               // the order-entry gateway (iLink3 market segment)
	// Every market-data channel this segment's products publish on. One segment can span several — CME
	// splits segment 68's equity futures across channels 318 and 342 — so each gets its own receiver and
	// its own thread, and one quiet channel never holds up another.
	std::vector<int32_t> ChannelIds;
	int32_t CoreGroupId = 0;                   // the shared-memory channel strategies reach it on (1..7)
	// The cores its threads pin to, and the order they are named in is the order they sit on the core complex:
	// the execution thread on the group's first core, then one market-data thread per channel above. A segment
	// stays inside one core complex so its books, its gateway, and the strategy between them share one cache.
	int32_t ExecutionCore = 0;                 // the core its execution thread (gateway owner) pins to
	std::vector<int32_t> MarketDataCores;      // one core per channel above, in the same order

	std::string ToString() const
	{
		return Tools::Json::Serialize(*this);
	}

	struct glaze
	{
		using T = MarketSegmentAllocation;
		static constexpr auto value = glz::object(
			"Name", &T::Name,
			"MarketSegmentId", &T::MarketSegmentId,
			"ChannelIds", &T::ChannelIds,
			"CoreGroupId", &T::CoreGroupId,
			"ExecutionCore", &T::ExecutionCore,
			"MarketDataCores", &T::MarketDataCores);
	};
};

// The full segment list, loaded from its own settings file.
struct MarketSegmentAllocations
{
	std::vector<MarketSegmentAllocation> Segments;

	// Check every segment is fully specified and the core groups are distinct and in range.
	void Validate() const
	{
		// Step 1: There must be at least one segment.
		if (Segments.empty())
			throw std::invalid_argument("MarketSegments: at least one segment is required");

		// Step 2: Each fully specified, one market-data core per channel, core groups distinct and in range.
		for (const MarketSegmentAllocation& segment : Segments)
		{
			if (segment.Name.empty())
				throw std::invalid_argument("MarketSegments: a segment needs a Name");
			if (segment.MarketSegmentId <= 0 || segment.ChannelIds.empty())
				throw std::invalid_argument("MarketSegments: a segment needs MarketSegmentId and at least one ChannelId");
			if (segment.ChannelIds.size() != segment.MarketDataCores.size())
				throw std::invalid_argument("MarketSegments: segment " + segment.Name + " needs one MarketDataCore per ChannelId");
			if (segment.CoreGroupId < 1 || segment.CoreGroupId > 7)
				throw std::invalid_argument("MarketSegments: CoreGroupId must be 1..7 (0 is admin)");
			for (const MarketSegmentAllocation& other : Segments)
				if (&other != &segment && other.CoreGroupId == segment.CoreGroupId)
					throw std::invalid_argument("MarketSegments: CoreGroupId " + std::to_string(segment.CoreGroupId) + " used twice");
		}

		// Step 3: No core is driven by two threads — two service threads sharing one core is not a slowdown, it is a stall.
		std::vector<int32_t> cores;
		for (const MarketSegmentAllocation& segment : Segments)
		{
			cores.insert(cores.end(), segment.MarketDataCores.begin(), segment.MarketDataCores.end());
			cores.push_back(segment.ExecutionCore);
		}
		std::sort(cores.begin(), cores.end());
		if (std::adjacent_find(cores.begin(), cores.end()) != cores.end())
			throw std::invalid_argument("MarketSegments: core " + std::to_string(*std::adjacent_find(cores.begin(), cores.end())) + " is allocated to two threads");

		// Step 4: Every one of a segment's threads on one core complex. Split across two, each book its
		// market-data thread writes and each order its execution thread reads crosses the interconnect
		// instead of staying in the cache they share — a cost that never shows up as an error, only as latency.
		for (const MarketSegmentAllocation& segment : Segments)
		{
			const std::vector<int32_t> coreComplex = Tools::LowLatency::GetCoresSharingLastLevelCache(segment.ExecutionCore);
			if (coreComplex.empty())
				continue;   // this kernel publishes no cache topology; there is nothing to check against
			for (int32_t marketDataCore : segment.MarketDataCores)
				if (std::find(coreComplex.begin(), coreComplex.end(), marketDataCore) == coreComplex.end())
					throw std::invalid_argument("MarketSegments: segment " + segment.Name + " runs its execution thread on core " + std::to_string(segment.ExecutionCore)
						+ " and a market-data thread on core " + std::to_string(marketDataCore) + ", which share no cache; keep a segment on one core complex");
		}
	}

	// Read a settings file, check it, and return the segments; throws on a bad file.
	static MarketSegmentAllocations Load(const std::filesystem::path& filePath)
	{
		// Step 1: Open and read the file whole.
		std::ifstream stream(filePath);
		if (!stream.is_open())
			throw std::runtime_error("MarketSegments::Load: cannot open " + filePath.string());
		std::stringstream buffer;
		buffer << stream.rdbuf();

		// Step 2: Parse and validate before handing it back.
		MarketSegmentAllocations marketSegmentAllocations = Tools::Json::Deserialize<MarketSegmentAllocations>(buffer.str());
		marketSegmentAllocations.Validate();
		return marketSegmentAllocations;
	}

	std::string ToString() const
	{
		return Tools::Json::Serialize(*this);
	}

	struct glaze
	{
		using T = MarketSegmentAllocations;
		static constexpr auto value = glz::object(
			"MarketSegments", &T::Segments);
	};
};

} // namespace Server
