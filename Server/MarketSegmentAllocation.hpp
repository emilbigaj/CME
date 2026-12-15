#pragma once

// The market segments this machine trades: each segment's order-entry gateway, the market-data
// channels its products publish on, and the shared-memory core group strategies reach it on. A
// market segment is the unit everything is organised around, so one segment's whole pipeline —
// market data, execution, and the strategy beside them — runs inside one core group.
//
// The cores belong to the core group, not to this file: the hub loads them from
// <server>/CoreGroups/<Name>.coregroup (Provider::CoreGroup, shared with the C# strategies), and a
// segment's Name is its core group's name, one to one. This file is the CME part only — which
// gateway and which channels — kept beside the environment's server settings
// (/mnt/S/CME/<Environment>/Config/MarketSegmentAllocations.json).
#include "Json.hpp"
#include "Allocate.hpp"     // Provider::CoreGroup (the cores a core group's threads pin to)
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

// One market-data channel of a segment, and where its books come from.
struct MarketDataChannelAllocation
{
	int32_t ChannelId = 0;           // the MDP3 channel (CME's ApplID)
	// Its books are built from CME's individual orders, 64 ticks deep, once they agree with the venue's 10 levels; needs the channel's order-book snapshot feed, which CME sends on its own channels but not on CBOT's or COMEX's. Absent: the venue's 10 levels.
	bool BuildsFromOrders = false;

	struct glaze
	{
		using T = MarketDataChannelAllocation;
		static constexpr auto value = glz::object(
			"ChannelId", &T::ChannelId,
			"BuildsFromOrders", &T::BuildsFromOrders);
	};
};

// One market segment: its core group's name, the venue identities it joins, and the core group it runs in.
struct MarketSegmentAllocation
{
	std::string Name;                          // its core group's name, e.g. "SandP500" — the .coregroup file holding its cores
	int32_t MarketSegmentId = 0;               // the order-entry gateway (iLink3 market segment)
	// Every market-data channel this segment's products publish on. One segment can span several — CME
	// splits segment 68's equity futures across channels 318 and 342 — so each gets its own receiver and
	// its own thread, and one quiet channel never holds up another.
	std::vector<MarketDataChannelAllocation> Channels;
	int32_t CoreGroupId = 0;                   // the shared-memory channel strategies reach it on (1..7); the hub needs it before it loads the .coregroup files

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
			"Channels", &T::Channels,
			"CoreGroupId", &T::CoreGroupId);
	};
};

// The cores one segment's threads pin to, read from its core group: the execution thread on the group's
// server core, then one market-data thread per channel — the group's market-data core, and its reserved
// core when the segment has a second channel.
struct SegmentCores
{
	int32_t ExecutionCore = -1;
	std::vector<int32_t> MarketDataCores;   // one per channel, in the allocation's channel order

	// The segment's cores from the core group the hub loaded at its id; throws when the group is missing, named for another segment, or short of a core.
	static SegmentCores From(const MarketSegmentAllocation& segment, const Provider::CoreGroup& coreGroup)
	{
		// Step 1: The row at the segment's id must be its own group — the name is the one-to-one link.
		if (coreGroup.CoreGroupId != segment.CoreGroupId || coreGroup.CoreGroupName.ToString() != segment.Name)
			throw std::invalid_argument("MarketSegments: segment " + segment.Name + " needs CoreGroups/" + segment.Name + ".coregroup with CoreGroupId " + std::to_string(segment.CoreGroupId)
				+ " (the hub has \"" + coreGroup.CoreGroupName.ToString() + "\" with id " + std::to_string(coreGroup.CoreGroupId) + " there)");

		// Step 2: A core group carries two market-data cores at most: its own, and its reserved core for a second channel.
		const int32_t marketDataCoreIds[] = {coreGroup.MarketDataCoreId, coreGroup.ReservedCoreId};
		if (segment.Channels.size() > std::size(marketDataCoreIds))
			throw std::invalid_argument("MarketSegments: segment " + segment.Name + " has " + std::to_string(segment.Channels.size()) + " channels; a core group has market-data cores for two");

		// Step 3: Every thread needs a core.
		SegmentCores cores;
		cores.ExecutionCore = coreGroup.ServerCoreId;
		cores.MarketDataCores.assign(marketDataCoreIds, marketDataCoreIds + segment.Channels.size());
		if (cores.ExecutionCore < 0 || std::find_if(cores.MarketDataCores.begin(), cores.MarketDataCores.end(), [](int32_t core) { return core < 0; }) != cores.MarketDataCores.end())
			throw std::invalid_argument("MarketSegments: core group " + segment.Name + " needs a ServerCoreId and a market-data core per channel (MarketDataCoreId, then ReservedCoreId)");
		return cores;
	}

	// Check the segments' threads together: no core driven twice, and each segment inside one core complex.
	static void Validate(const std::vector<MarketSegmentAllocation>& segments, const std::vector<SegmentCores>& segmentCores)
	{
		// Step 1: No core is driven by two threads — two service threads sharing one core is not a slowdown, it is a stall.
		std::vector<int32_t> cores;
		for (const SegmentCores& segment : segmentCores)
		{
			cores.insert(cores.end(), segment.MarketDataCores.begin(), segment.MarketDataCores.end());
			cores.push_back(segment.ExecutionCore);
		}
		std::sort(cores.begin(), cores.end());
		if (std::adjacent_find(cores.begin(), cores.end()) != cores.end())
			throw std::invalid_argument("MarketSegments: core " + std::to_string(*std::adjacent_find(cores.begin(), cores.end())) + " is allocated to two threads");

		// Step 2: Every one of a segment's threads on one core complex. Split across two, each book its
		// market-data thread writes and each order its execution thread reads crosses the interconnect
		// instead of staying in the cache they share — a cost that never shows up as an error, only as latency.
		for (size_t index = 0; index < segments.size(); ++index)
		{
			const std::vector<int32_t> coreComplex = Tools::LowLatency::GetCoresSharingLastLevelCache(segmentCores[index].ExecutionCore);
			if (coreComplex.empty())
				continue;   // this kernel publishes no cache topology; there is nothing to check against
			for (int32_t marketDataCore : segmentCores[index].MarketDataCores)
				if (std::find(coreComplex.begin(), coreComplex.end(), marketDataCore) == coreComplex.end())
					throw std::invalid_argument("MarketSegments: segment " + segments[index].Name + " runs its execution thread on core " + std::to_string(segmentCores[index].ExecutionCore)
						+ " and a market-data thread on core " + std::to_string(marketDataCore) + ", which share no cache; keep a segment on one core complex");
		}
	}
};

// The full segment list, loaded from its own settings file.
struct MarketSegmentAllocations
{
	std::vector<MarketSegmentAllocation> Segments;

	// Check every segment is fully specified and the core groups are distinct and in range (their cores are checked against the hub's core groups, SegmentCores).
	void Validate() const
	{
		// Step 1: There must be at least one segment.
		if (Segments.empty())
			throw std::invalid_argument("MarketSegments: at least one segment is required");

		// Step 2: Each fully specified, core groups distinct and in range.
		for (const MarketSegmentAllocation& segment : Segments)
		{
			if (segment.Name.empty())
				throw std::invalid_argument("MarketSegments: a segment needs a Name (its core group's name)");
			if (segment.MarketSegmentId <= 0 || segment.Channels.empty())
				throw std::invalid_argument("MarketSegments: a segment needs MarketSegmentId and at least one channel");
			for (const MarketDataChannelAllocation& channel : segment.Channels)
				if (channel.ChannelId <= 0)
					throw std::invalid_argument("MarketSegments: segment " + segment.Name + " has a channel with no ChannelId");
			if (segment.CoreGroupId < 1 || segment.CoreGroupId > 7)
				throw std::invalid_argument("MarketSegments: CoreGroupId must be 1..7 (0 is admin)");
			for (const MarketSegmentAllocation& other : Segments)
				if (&other != &segment && (other.CoreGroupId == segment.CoreGroupId || other.Name == segment.Name))
					throw std::invalid_argument("MarketSegments: core group " + segment.Name + " (id " + std::to_string(segment.CoreGroupId) + ") used twice");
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
