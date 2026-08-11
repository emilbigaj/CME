#pragma once

// The market-data settings the server joins its feeds from: every channel CME runs, and for each
// one the feeds it publishes — the two redundant incremental feeds (A and B), the snapshot and
// instrument-replay feeds used for recovery and late joins, and a TCP replay service. Each entry
// carries the multicast channel (or host) address and port to join.
//
// CME publishes this as XML, refreshed daily; Scripts/fetch-config.sh downloads it and
// Scripts/mdp3-config.py flattens it into the MDP3.json read here. The exchange's own format is
// therefore parsed once at download rather than at every start-up, and lives in one place: if CME
// changes the XML, only that script changes.

#include "Json.hpp"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace Mdp3
{

// One feed of a channel: where to listen, tagged by CME's own type codes — I incremental,
// S snapshot, N instrument replay, H historical replay (TCP); SMBO/NMBO order-book feeds we do not use yet.
struct MDP3Config
{
	std::string Id;         // e.g. "310IA"
	std::string FeedType;   // "I", "S", "N", "H", "SMBO", ...
	std::string Type;       // e.g. "Incremental"
	std::string Feed;       // "A" or "B"
	std::string Protocol;   // "UDP/IP" or "TCP/IP"
	std::string Ip;         // multicast channel to join (empty for the TCP services)
	std::string HostIp;     // the publishing host (the TCP services' address)
	uint16_t Port = 0;

	bool IsUdp() const { return Protocol == "UDP/IP"; }

	std::string ToString() const { return Tools::Json::Serialize(*this); }

	struct glaze
	{
		using T = MDP3Config;
		static constexpr auto value = glz::object(
			"Id", &T::Id,
			"FeedType", &T::FeedType,
			"Type", &T::Type,
			"Feed", &T::Feed,
			"Protocol", &T::Protocol,
			"Ip", &T::Ip,
			"HostIp", &T::HostIp,
			"Port", &T::Port);
	};
};

// One market-data channel: its identity, the product codes it carries, and its feeds.
struct MDP3ChannelConfig
{
	int32_t ChannelId = 0;
	std::string Label;
	std::vector<std::string> Products;      // product codes, e.g. "ES"
	std::vector<MDP3Config> Feeds;

	// The feed of this channel matching a type code and side, or null if it has none.
	const MDP3Config* Get(const std::string& feedType, const std::string& feed) const
	{
		for (const MDP3Config& mdp3Config : Feeds)
			if (mdp3Config.FeedType == feedType && mdp3Config.Feed == feed)
				return &mdp3Config;
		return nullptr;
	}

	std::string ToString() const { return Tools::Json::Serialize(*this); }

	struct glaze
	{
		using T = MDP3ChannelConfig;
		static constexpr auto value = glz::object(
			"ChannelId", &T::ChannelId,
			"Label", &T::Label,
			"Products", &T::Products,
			"Feeds", &T::Feeds);
	};
};

// Every channel CME publishes, as staged for one environment.
struct MDP3Configs
{
	std::string Environment;   // CME's own name for the environment it published this for
	std::string Updated;       // and when — a stale file shows up here rather than as a silent misjoin
	std::vector<MDP3ChannelConfig> Channels;

	// The channel with this id, or null if the file has none.
	const MDP3ChannelConfig* GetChannel(int32_t channelId) const
	{
		for (const MDP3ChannelConfig& channel : Channels)
			if (channel.ChannelId == channelId)
				return &channel;
		return nullptr;
	}

	// Read the settings file; throws if it cannot be opened or is empty.
	static MDP3Configs Load(const std::filesystem::path& filePath)
	{
		// Step 1: Read the file whole — a couple of hundred kilobytes, parsed once at start-up.
		std::ifstream stream(filePath);
		if (!stream.is_open())
			throw std::runtime_error("MDP3Configs::Load: cannot open " + filePath.string() + "; run Scripts/fetch-config.sh");
		std::stringstream buffer;
		buffer << stream.rdbuf();

		// Step 2: Parse, and refuse a file with nothing to join.
		MDP3Configs mdp3Configs = Tools::Json::Deserialize<MDP3Configs>(buffer.str());
		if (mdp3Configs.Channels.empty())
			throw std::runtime_error("MDP3Configs::Load: " + filePath.string() + " has no channels");
		return mdp3Configs;
	}

	std::string ToString() const { return Tools::Json::Serialize(*this); }

	struct glaze
	{
		using T = MDP3Configs;
		static constexpr auto value = glz::object(
			"Environment", &T::Environment,
			"Updated", &T::Updated,
			"Channels", &T::Channels);
	};
};

} // namespace Mdp3
