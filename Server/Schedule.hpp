#pragma once

// The week's trading schedule the server reads: for every security group CME lists, the market
// states each trade date passes through and when; and for every market segment the spans when any
// of its groups is live — pre-open, open, halted or in post-close — which is when the segment's
// gateway has a market to serve, for cancels at the least, and a logon is worth making. Outside those spans the segment is dead: no group
// trades, the gateway may be down for its maintenance, and a logon attempt is at best wasted and at
// worst counted against us. An instrument's schedule is its security group's, named by its
// definition's tag 1151, so nothing is kept per instrument. CME's test products are listed with the
// rest but left out of the segments' live spans: nobody trades them, and a gateway up for them alone
// is no reason to log on.
//
// CME publishes this on Sundays as TradingSessionList.dat; Scripts/fetch-config.sh downloads it
// and Scripts/schedule-config.py flattens it into the Schedule.json read here, so the exchange's
// format is parsed once per download and lives in one place. Field names are CME's own. The file is
// the week's plan: what CME changes mid-week arrives on the market-data feed as security status,
// not here. All times are UTC.

#include "Json.hpp"
#include "Timestamp.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <format>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace Server
{

// A moment as Chicago wall-clock text with its weekday, for what people read: the file itself stays UTC.
inline std::string ToChicagoText(Tools::Timestamp timestamp)
{
	static const std::chrono::time_zone* timeZone = std::chrono::locate_zone("America/Chicago");
	const std::chrono::zoned_time zoned(timeZone, std::chrono::floor<std::chrono::seconds>(timestamp.ToChrono()));
	return std::format("{:%a %m-%d %H:%M} CT", zoned);
}

// CME's codes for a market state (tag 336). A segment is live in every state but Close and NotAvailableForTrading.
enum class TradingSessionID : int32_t
{
	TradingHalt = 2,
	Close = 4,
	ReadyToTrade = 17,
	NotAvailableForTrading = 18,
	PreOpen = 21,
	PostClose = 26,
};

// One market state a security group enters, and when.
struct TradingSession
{
	int32_t TradingSessionID = 0;       // the state's code; kept as a number so an unknown code still loads
	std::string TradSesStartTime;       // UTC, "YYYY-MM-DD HH:MM:SS"
	int32_t TradingSessionSubID = 0;    // a pre-open's no-cancel period in seconds; 0 elsewhere

	Tools::Timestamp StartTime() const { return Tools::Timestamp::FromString(TradSesStartTime); }

	struct glaze
	{
		using T = TradingSession;
		static constexpr auto value = glz::object(
			"TradingSessionID", &T::TradingSessionID,
			"TradSesStartTime", &T::TradSesStartTime,
			"TradingSessionSubID", &T::TradingSessionSubID);
	};
};

// One trade date of a security group: the states it passes through, in time order.
struct TradeDateSessions
{
	std::string TradeDate;   // "YYYY-MM-DD"
	std::vector<TradingSession> TradingSessions;

	struct glaze
	{
		using T = TradeDateSessions;
		static constexpr auto value = glz::object(
			"TradeDate", &T::TradeDate,
			"TradingSessions", &T::TradingSessions);
	};
};

// One security group's week.
struct SecurityGroupSchedule
{
	int32_t MarketSegmentID = 0;   // 0 when CME lists the group on no segment
	std::string SecurityGroup;     // CME tag 1151, the key an instrument's definition carries
	std::string ProductComplex;    // CME's description of the group
	std::vector<TradeDateSessions> TradeDates;

	// One of CME's test products: its description names TEST as a word ("TEST BITCOIN FUTURES", "INTERNAL TEST G10 FX Spots") or AutoCert+; the same rule as the flattening applies.
	bool IsTest() const
	{
		std::string upper = ProductComplex;
		std::transform(upper.begin(), upper.end(), upper.begin(), [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
		if (upper.find("AUTOCERT") != std::string::npos)
			return true;
		for (size_t at = upper.find("TEST"); at != std::string::npos; at = upper.find("TEST", at + 1))
			if ((at == 0 || !std::isalnum(static_cast<unsigned char>(upper[at - 1]))) && (at + 4 == upper.size() || !std::isalnum(static_cast<unsigned char>(upper[at + 4]))))
				return true;
		return false;
	}

	struct glaze
	{
		using T = SecurityGroupSchedule;
		static constexpr auto value = glz::object(
			"MarketSegmentID", &T::MarketSegmentID,
			"SecurityGroup", &T::SecurityGroup,
			"ProductComplex", &T::ProductComplex,
			"TradeDates", &T::TradeDates);
	};
};

// One span of time, UTC, half-open: live from From, dead from To.
struct LiveSpan
{
	std::string From;
	std::string To;

	Tools::Timestamp FromTime() const { return Tools::Timestamp::FromString(From); }
	Tools::Timestamp ToTime() const { return Tools::Timestamp::FromString(To); }

	struct glaze
	{
		using T = LiveSpan;
		static constexpr auto value = glz::object(
			"From", &T::From,
			"To", &T::To);
	};
};

// One market segment's week: the union of its groups' live spans, in time order, none overlapping.
struct MarketSegmentSchedule
{
	int32_t MarketSegmentID = 0;
	std::vector<LiveSpan> Live;

	// Is any group on this segment live at this moment?
	bool IsLive(Tools::Timestamp at) const
	{
		for (const LiveSpan& span : Live)
			if (span.FromTime() <= at && at < span.ToTime())
				return true;
		return false;
	}

	// The end of the last span.
	Tools::Timestamp Horizon() const { return Live.empty() ? Tools::Timestamp{} : Live.back().ToTime(); }

	// When the staged week stops answering for this segment, given the next week's first pre-open. The file covers its whole week, so past the segment's last span it is
	// closed until that pre-open (a Friday close is dead over the weekend, never "unknown"); a last span running into the next week ends what the file knows itself.
	Tools::Timestamp StaleFrom(Tools::Timestamp nextWeekPreOpen) const { return std::max(Horizon(), nextWeekPreOpen); }

	// When the segment next comes live at or after this moment: now if it is live, else the next span's start, else zero when the file's week holds no more.
	Tools::Timestamp NextLiveStart(Tools::Timestamp at) const
	{
		for (const LiveSpan& span : Live)
		{
			if (span.FromTime() <= at && at < span.ToTime())
				return at;
			if (at < span.FromTime())
				return span.FromTime();
		}
		return Tools::Timestamp{};
	}

	struct glaze
	{
		using T = MarketSegmentSchedule;
		static constexpr auto value = glz::object(
			"MarketSegmentID", &T::MarketSegmentID,
			"Live", &T::Live);
	};
};

// The week as staged for one environment.
struct Schedule
{
	std::string Environment;   // CME's directory the file came from
	std::string Updated;       // CME's modification time of the file, UTC — a stale week shows up here
	std::vector<SecurityGroupSchedule> SecurityGroups;
	std::vector<MarketSegmentSchedule> MarketSegments;

	// The segment with this id, or null if the week lists no group on it.
	const MarketSegmentSchedule* GetMarketSegment(int32_t marketSegmentId) const
	{
		for (const MarketSegmentSchedule& marketSegment : MarketSegments)
			if (marketSegment.MarketSegmentID == marketSegmentId)
				return &marketSegment;
		return nullptr;
	}

	// The group with this code, or null if the week lists none.
	const SecurityGroupSchedule* GetSecurityGroup(const std::string& securityGroup) const
	{
		for (const SecurityGroupSchedule& group : SecurityGroups)
			if (group.SecurityGroup == securityGroup)
				return &group;
		return nullptr;
	}

	// Read the settings file; throws if it cannot be opened or holds no schedule.
	static Schedule Load(const std::filesystem::path& filePath)
	{
		// Step 1: Read the file whole — a few megabytes, parsed once at start-up.
		std::ifstream stream(filePath);
		if (!stream.is_open())
			throw std::runtime_error("Schedule::Load: cannot open " + filePath.string() + "; run Scripts/fetch-config.sh");
		std::stringstream buffer;
		buffer << stream.rdbuf();

		// Step 2: Parse, and refuse a week with nothing in it.
		Schedule schedule = Tools::Json::Deserialize<Schedule>(buffer.str());
		if (schedule.SecurityGroups.empty() || schedule.MarketSegments.empty())
			throw std::runtime_error("Schedule::Load: " + filePath.string() + " has no schedule");
		return schedule;
	}

	struct glaze
	{
		using T = Schedule;
		static constexpr auto value = glz::object(
			"Environment", &T::Environment,
			"Updated", &T::Updated,
			"SecurityGroups", &T::SecurityGroups,
			"MarketSegments", &T::MarketSegments);
	};
};

} // namespace Server
