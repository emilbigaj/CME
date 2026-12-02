#pragma once

// CME's gateway configuration as staged: every market segment it runs, with the primary and backup
// addresses of its Market Segment Gateway, the disaster-recovery pair, and the iLink schema versions
// each direction speaks (one, or several on a gateway that accepts more). Every firm dials the same addresses; what is ours is the session id, the
// keys and the port. The order sessions take their addresses from here, never from the settings
// file, so there is one source for where a segment's gateway is, and it is CME's.
//
// CME publishes this daily as MSGW_Config.xml on its SFTP site; Scripts/fetch-config.sh downloads it
// with the other weekly files and Scripts/msgw-config.py flattens it into the MSGW.json read here,
// so the exchange's format is parsed once per download and lives in one place.

#include "Json.hpp"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace ILink3
{

// One market segment's gateway, as CME names its fields.
struct MsgwMarketSegment
{
	int32_t MarketSegmentID = 0;
	std::string Label;
	std::string Protocol;
	std::string PrimaryHostIp;
	std::string BackupHostIp;
	std::string DrPrimaryHostIp;          // the pair CME's disaster-recovery site answers on; the same as the normal pair until it is invoked
	std::string DrBackupHostIp;
	std::vector<uint16_t> ToCMESchemaVersion;     // the iLink schema versions this gateway reads from us, and
	std::vector<uint16_t> FromCMESchemaVersion;   // the ones it writes to us: the version our structs were generated from must be among both

	// Does this gateway speak one schema version, reading it from us and writing it to us?
	bool Speaks(uint16_t schemaVersion) const
	{
		const auto has = [schemaVersion](const std::vector<uint16_t>& versions) { for (const uint16_t version : versions) if (version == schemaVersion) return true; return false; };
		return has(ToCMESchemaVersion) && has(FromCMESchemaVersion);
	}

	struct glaze
	{
		using T = MsgwMarketSegment;
		static constexpr auto value = glz::object(
			"MarketSegmentID", &T::MarketSegmentID,
			"Label", &T::Label,
			"Protocol", &T::Protocol,
			"PrimaryHostIp", &T::PrimaryHostIp,
			"BackupHostIp", &T::BackupHostIp,
			"DrPrimaryHostIp", &T::DrPrimaryHostIp,
			"DrBackupHostIp", &T::DrBackupHostIp,
			"ToCMESchemaVersion", &T::ToCMESchemaVersion,
			"FromCMESchemaVersion", &T::FromCMESchemaVersion);
	};
};

// Every market segment CME publishes, as staged for one environment.
struct MsgwConfigs
{
	std::string Environment;   // CME's own name for the environment it published this for
	std::string Updated;       // and when — a stale file shows up here rather than as a dead address
	std::vector<MsgwMarketSegment> MarketSegments;

	// The segment with this id, or null if CME lists none.
	const MsgwMarketSegment* GetMarketSegment(int32_t marketSegmentId) const
	{
		for (const MsgwMarketSegment& marketSegment : MarketSegments)
			if (marketSegment.MarketSegmentID == marketSegmentId)
				return &marketSegment;
		return nullptr;
	}

	// Read the settings file; throws if it cannot be opened or lists no segment.
	static MsgwConfigs Load(const std::filesystem::path& filePath)
	{
		// Step 1: Read the file whole — a few kilobytes, parsed once at start-up.
		std::ifstream stream(filePath);
		if (!stream.is_open())
			throw std::runtime_error("MsgwConfigs::Load: cannot open " + filePath.string() + "; run Scripts/fetch-config.sh");
		std::stringstream buffer;
		buffer << stream.rdbuf();

		// Step 2: Parse, and refuse a file with nowhere to connect to.
		MsgwConfigs msgwConfigs = Tools::Json::Deserialize<MsgwConfigs>(buffer.str());
		if (msgwConfigs.MarketSegments.empty())
			throw std::runtime_error("MsgwConfigs::Load: " + filePath.string() + " lists no market segment");
		return msgwConfigs;
	}

	std::string ToString() const { return Tools::Json::Serialize(*this); }

	struct glaze
	{
		using T = MsgwConfigs;
		static constexpr auto value = glz::object(
			"Environment", &T::Environment,
			"Updated", &T::Updated,
			"MarketSegments", &T::MarketSegments);
	};
};

} // namespace ILink3
