#pragma once

// Which future of each product CME designates its front month, as staged. CME's Messaging Efficiency
// Program scores a modify or cancel in a back month at a tenth of a front-month one, and names the
// front month nowhere on the market-data feed: only the CME Reference Data API carries it, as
// leadMonthInd, per product (NKD and MNK each have their own inside security group NK).
//
// Scripts/reference-data.py pulls every front-month future from that API into the FrontMonths.json
// read here, at the environment's Config root rather than in the week's directory: the roll moves
// the front month mid-week. Field names are CME's own. An environment with no API credentials has no
// file, and then nothing is flagged.

#include "Json.hpp"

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

// One front-month future, as CME names its fields.
struct FrontMonth
{
	int32_t GlobexSecurityId = 0;   // tag 48 on the security definition: how the catalog is matched
	std::string GlobexSymbol;
	std::string GlobexGroupCode;
	std::string ExchangeGlobex;
	std::string LastTradeDate;

	struct glaze
	{
		using T = FrontMonth;
		static constexpr auto value = glz::object(
			"GlobexSecurityId", &T::GlobexSecurityId,
			"GlobexSymbol", &T::GlobexSymbol,
			"GlobexGroupCode", &T::GlobexGroupCode,
			"ExchangeGlobex", &T::ExchangeGlobex,
			"LastTradeDate", &T::LastTradeDate);
	};
};

// Every front-month future CME lists, as staged for one environment.
struct FrontMonths
{
	std::string Environment;
	std::string FetchedAt;          // when the pull ran (UTC)
	std::string ExchBusinessDate;   // CME's business date the designations are for: it turns at 16:00 Chicago
	std::vector<FrontMonth> Futures;   // sorted by GlobexSecurityId

	// Is this security id one of CME's front months?
	bool IsFrontMonth(int32_t securityId) const
	{
		return std::binary_search(Futures.begin(), Futures.end(), securityId, [](const auto& left, const auto& right) { return SecurityIdOf(left) < SecurityIdOf(right); });
	}

	// Read the staged file; an absent file is no front months at all, an unreadable one throws.
	static FrontMonths Load(const std::filesystem::path& filePath)
	{
		// Step 1: Absent is an environment without API credentials, not an error.
		FrontMonths frontMonths;
		if (!std::filesystem::exists(filePath))
			return frontMonths;
		std::ifstream stream(filePath);
		if (!stream.is_open())
			throw std::runtime_error("FrontMonths::Load: cannot open " + filePath.string());
		std::stringstream buffer;
		buffer << stream.rdbuf();

		// Step 2: Parse, and order by security id for the lookup.
		frontMonths = Tools::Json::Deserialize<FrontMonths>(buffer.str());
		std::sort(frontMonths.Futures.begin(), frontMonths.Futures.end(), [](const FrontMonth& left, const FrontMonth& right) { return left.GlobexSecurityId < right.GlobexSecurityId; });
		return frontMonths;
	}

	struct glaze
	{
		using T = FrontMonths;
		static constexpr auto value = glz::object(
			"Environment", &T::Environment,
			"FetchedAt", &T::FetchedAt,
			"ExchBusinessDate", &T::ExchBusinessDate,
			"FrontMonths", &T::Futures);
	};

private:
	static int32_t SecurityIdOf(const FrontMonth& frontMonth) { return frontMonth.GlobexSecurityId; }
	static int32_t SecurityIdOf(int32_t securityId) { return securityId; }
};

} // namespace Server
