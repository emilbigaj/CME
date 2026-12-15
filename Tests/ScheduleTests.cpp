// The week's trading schedule as staged, for inspection and for checking the flattening. Without a
// filter it prints every market segment's live spans and the dead gaps between them, in Chicago
// time, then checks the file: each segment's spans are in order and do not overlap, every group's
// states are in time order, and the per-segment spans are exactly the union of the groups' live
// states as this program recomputes it from the groups themselves — so a flattening that drifted
// from its own data fails here. With a filter it prints one segment's spans and groups, one group's
// states, or one instrument's states through the security group its definition names.
//
//   ScheduleTests <Schedule.json> [segment <id> | group <code> | instrument <symbol> <secdef.dat>]

#include "CmeServerConfig.hpp"
#include "Schedule.hpp"
#include "SecDefFile.hpp"

#include <magic_enum.hpp>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <format>
#include <iostream>
#include <map>
#include <string>
#include <utility>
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

	// A UTC timestamp text as Chicago wall-clock time, with its weekday.
	std::string Chicago(const std::string& utc) { return Server::ToChicagoText(Tools::Timestamp::FromString(utc)); }

	// A state code's name, or the number when CME uses one this program does not know.
	std::string StateName(int32_t tradingSessionId)
	{
		const auto state = magic_enum::enum_cast<Server::TradingSessionID>(tradingSessionId);
		return state.has_value() ? std::string(magic_enum::enum_name(*state)) : std::to_string(tradingSessionId);
	}

	// Print one segment: its live spans and the dead gaps between them.
	void PrintMarketSegment(const Server::MarketSegmentSchedule& marketSegment)
	{
		std::cout << "Market segment " << marketSegment.MarketSegmentID << ":\n";
		for (size_t index = 0; index < marketSegment.Live.size(); ++index)
		{
			const Server::LiveSpan& span = marketSegment.Live[index];
			std::cout << "   live  " << Chicago(span.From) << "  ->  " << Chicago(span.To) << "\n";
			if (index + 1 < marketSegment.Live.size())
			{
				const Tools::Duration gap = marketSegment.Live[index + 1].FromTime() - span.ToTime();
				std::cout << "   DEAD  " << Chicago(span.To) << "  ->  " << Chicago(marketSegment.Live[index + 1].From) << "  (" << static_cast<int64_t>(gap.GetTotalMinutes()) << " min)\n";
			}
		}
	}

	// Print one group: every state of every trade date.
	void PrintSecurityGroup(const Server::SecurityGroupSchedule& group)
	{
		std::cout << "Security group " << group.SecurityGroup << " \"" << group.ProductComplex << "\" on market segment " << group.MarketSegmentID << (group.IsTest() ? " (a test product: not in the segment's live spans)" : "") << ":\n";
		for (const Server::TradeDateSessions& tradeDate : group.TradeDates)
		{
			std::cout << "   trade date " << tradeDate.TradeDate << ":\n";
			for (const Server::TradingSession& session : tradeDate.TradingSessions)
				std::cout << "      " << Chicago(session.TradSesStartTime) << "  " << StateName(session.TradingSessionID)
				          << (session.TradingSessionSubID != 0 ? " (no cancel " + std::to_string(session.TradingSessionSubID) + " s)" : "") << "\n";
		}
	}

	// The union of the groups' live spans per segment, recomputed from the groups exactly as the flattening defines it: live from a pre-open, open, halt or post-close until the next close or not-available; a group still live at its last state runs to the file's horizon; the test products count for nothing.
	std::map<int32_t, std::vector<Server::LiveSpan>> RecomputeLiveSpans(const Server::Schedule& schedule)
	{
		// Step 1: The horizon, the last time the file knows.
		std::string horizon;
		for (const Server::SecurityGroupSchedule& group : schedule.SecurityGroups)
			for (const Server::TradeDateSessions& tradeDate : group.TradeDates)
				for (const Server::TradingSession& session : tradeDate.TradingSessions)
					horizon = std::max(horizon, session.TradSesStartTime);

		// Step 2: Each group's spans, gathered per segment.
		std::map<int32_t, std::vector<Server::LiveSpan>> spansBySegment;
		for (const Server::SecurityGroupSchedule& group : schedule.SecurityGroups)
		{
			spansBySegment[group.MarketSegmentID];
			if (group.IsTest())
				continue;
			std::string start;
			for (const Server::TradeDateSessions& tradeDate : group.TradeDates)
				for (const Server::TradingSession& session : tradeDate.TradingSessions)
				{
					const bool live = session.TradingSessionID == 2 || session.TradingSessionID == 17 || session.TradingSessionID == 21 || session.TradingSessionID == 26;
					const bool dead = session.TradingSessionID == 4 || session.TradingSessionID == 18;
					if (live && start.empty())
						start = session.TradSesStartTime;
					else if (dead && !start.empty())
					{
						spansBySegment[group.MarketSegmentID].push_back({start, session.TradSesStartTime});
						start.clear();
					}
				}
			if (!start.empty())
				spansBySegment[group.MarketSegmentID].push_back({start, horizon});
		}

		// Step 3: Merge each segment's spans into their union.
		for (auto& [marketSegmentId, spans] : spansBySegment)
		{
			std::sort(spans.begin(), spans.end(), [](const Server::LiveSpan& a, const Server::LiveSpan& b) { return a.From < b.From; });
			std::vector<Server::LiveSpan> merged;
			for (const Server::LiveSpan& span : spans)
				if (!merged.empty() && span.From <= merged.back().To)
					merged.back().To = std::max(merged.back().To, span.To);
				else
					merged.push_back(span);
			spans = merged;
		}
		return spansBySegment;
	}
}

int main(int argc, char** argv)
{
	if (argc < 2)
	{
		std::cerr << "usage: ScheduleTests <Schedule.json> [segment <id> | group <code> | instrument <symbol> <secdef.dat>]\n";
		return 2;
	}
	const Server::Schedule schedule = Server::Schedule::Load(argv[1]);
	std::cout << "Schedule " << argv[1] << ": environment " << schedule.Environment << ", CME's file of " << schedule.Updated << " UTC, "
	          << schedule.SecurityGroups.size() << " security groups on " << schedule.MarketSegments.size() << " market segments\n\n";

	// Step 1: A filter prints one thing and stops.
	const std::string filter = argc > 3 ? argv[2] : "";
	if (filter == "segment")
	{
		const Server::MarketSegmentSchedule* marketSegment = schedule.GetMarketSegment(std::stoi(argv[3]));
		if (marketSegment == nullptr)
		{
			std::cout << "No group is scheduled on market segment " << argv[3] << "\n";
			return 1;
		}
		PrintMarketSegment(*marketSegment);
		std::cout << "   groups:";
		for (const Server::SecurityGroupSchedule& group : schedule.SecurityGroups)
			if (group.MarketSegmentID == marketSegment->MarketSegmentID)
				std::cout << " " << group.SecurityGroup << (group.IsTest() ? "(test)" : "");
		std::cout << "\n";
		return 0;
	}
	if (filter == "group" || filter == "instrument")
	{
		std::string securityGroup = argv[3];
		if (filter == "instrument")
		{
			if (argc < 5)
			{
				std::cerr << "instrument needs the security-definition file that names its group\n";
				return 2;
			}
			const SecDef::SecDefFile secDefFile = SecDef::SecDefFile::Load(argv[4]);
			const SecDef::SecDef* secDef = secDefFile.GetBySymbol(argv[3]);
			if (secDef == nullptr)
			{
				std::cout << "Instrument " << argv[3] << " is not in " << argv[4] << "\n";
				return 1;
			}
			securityGroup = secDef->SecurityGroup;
			std::cout << "Instrument " << argv[3] << " is in security group " << securityGroup << "\n";
		}
		const Server::SecurityGroupSchedule* group = schedule.GetSecurityGroup(securityGroup);
		if (group == nullptr)
		{
			std::cout << "Security group " << securityGroup << " is not scheduled this week\n";
			return 1;
		}
		PrintSecurityGroup(*group);
		return 0;
	}

	// Step 2: No filter: every segment, then the checks.
	for (const Server::MarketSegmentSchedule& marketSegment : schedule.MarketSegments)
		PrintMarketSegment(marketSegment);

	std::cout << "\nChecks:\n";
	bool spansOrdered = true;
	for (const Server::MarketSegmentSchedule& marketSegment : schedule.MarketSegments)
		for (size_t index = 0; index < marketSegment.Live.size(); ++index)
		{
			const Server::LiveSpan& span = marketSegment.Live[index];
			if (!(span.From < span.To) || (index + 1 < marketSegment.Live.size() && !(span.To < marketSegment.Live[index + 1].From)))
				spansOrdered = false;
		}
	Check("every segment's live spans run forward and do not touch or overlap", spansOrdered, true);

	bool statesOrdered = true;
	for (const Server::SecurityGroupSchedule& group : schedule.SecurityGroups)
		for (const Server::TradeDateSessions& tradeDate : group.TradeDates)
			for (size_t index = 1; index < tradeDate.TradingSessions.size(); ++index)
				if (tradeDate.TradingSessions[index].TradSesStartTime < tradeDate.TradingSessions[index - 1].TradSesStartTime)
					statesOrdered = false;
	Check("every group's states are in time order", statesOrdered, true);

	const std::map<int32_t, std::vector<Server::LiveSpan>> recomputed = RecomputeLiveSpans(schedule);
	Check("segments listed", schedule.MarketSegments.size(), recomputed.size());
	bool unionMatches = true;
	for (const Server::MarketSegmentSchedule& marketSegment : schedule.MarketSegments)
	{
		const auto expected = recomputed.find(marketSegment.MarketSegmentID);
		if (expected == recomputed.end() || expected->second.size() != marketSegment.Live.size())
		{
			unionMatches = false;
			continue;
		}
		for (size_t index = 0; index < marketSegment.Live.size(); ++index)
			if (marketSegment.Live[index].From != expected->second[index].From || marketSegment.Live[index].To != expected->second[index].To)
				unionMatches = false;
	}
	Check("every segment's spans are the union of its groups' live states", unionMatches, true);

	// Step 3: The week of the October closures, when this is Production's file for it: the four moments the old loop logged on, each in dead time, and the moments trading resumed, each live. Times are UTC; the Chicago hours are in the comments.
	if (schedule.Environment == "Production" && schedule.Updated.rfind("2026-11-01", 0) == 0)
	{
		std::cout << "The closures' moments against this week's schedule:\n";
		const auto live = [&](int32_t marketSegmentId, const char* utc) { return schedule.GetMarketSegment(marketSegmentId)->IsLive(Tools::Timestamp::FromString(utc)); };
		Check("68 at Sunday 03:16 CT, the backup logons: dead", live(68, "2026-11-01 09:16:00"), false);
		Check("68 at Friday 17:09 CT, the week roll: dead", live(68, "2026-11-06 23:09:00"), false);
		Check("64 at Sunday 03:11 CT: dead", live(64, "2026-11-01 09:11:00"), false);
		Check("74 at Saturday 02:30 CT, inside the crypto window: dead", live(74, "2026-11-07 08:30:00"), false);
		Check("74 at Saturday 03:46 CT, after the pre-open: live", live(74, "2026-11-07 09:46:00"), true);
		Check("64 at Sunday 16:00 CT, the pre-open: live", live(64, "2026-11-01 22:00:00"), true);
		Check("68 at Saturday 05:00 CT, the trade-at-cash-open session: live", live(68, "2026-11-07 11:00:00"), true);
		Check("64 at Monday 16:20 CT, the daily close: dead", live(64, "2026-11-02 22:20:00"), false);
		Check("next live after 64's Monday close is the 16:45 pre-open", schedule.GetMarketSegment(64)->NextLiveStart(Tools::Timestamp::FromString("2026-11-02 22:20:00")).ToString().substr(0, 19), std::string("2026-11-02 22:45:00"));
	}

	// Step 4: The next week's first pre-open, which ends what a staged week answers for: an hour before its Sunday 17:00 Chicago open, daylight saving or not.
	std::cout << "The next week's first pre-open:\n";
	Check("from Monday 2026-12-14 (CST): Sunday 2026-12-20 16:00 CT", Server::NextCmeWeekPreOpen(Tools::Timestamp::FromString("2026-12-14 15:00:00")).ToString().substr(0, 19), std::string("2026-12-20 22:00:00"));
	Check("from Sunday 2026-12-13 22:00 CT, after the open: the same", Server::NextCmeWeekPreOpen(Tools::Timestamp::FromString("2026-12-14 04:00:00")).ToString().substr(0, 19), std::string("2026-12-20 22:00:00"));
	Check("from Wednesday 2027-03-10, the week daylight saving starts: Sunday 2027-03-14 16:00 CDT", Server::NextCmeWeekPreOpen(Tools::Timestamp::FromString("2027-03-10 15:00:00")).ToString().substr(0, 19), std::string("2027-03-14 21:00:00"));

	// Step 5: The week of 2026-12-13, when this is Production's file for it: past a segment's Friday close it stays closed over the weekend, never stale, so no logon is tried
	// on a closed gateway; a segment whose last span runs into the next week is answered for until that span ends.
	if (schedule.Environment == "Production" && schedule.Updated.rfind("2026-12-13", 0) == 0)
	{
		std::cout << "Where this week's file stops answering:\n";
		const Tools::Timestamp nextWeekPreOpen = Tools::Timestamp::FromString("2026-12-20 22:00:00");
		const auto deadAndAnswered = [&](int32_t marketSegmentId, const char* utc)
		{
			const Server::MarketSegmentSchedule& marketSegment = *schedule.GetMarketSegment(marketSegmentId);
			const Tools::Timestamp at = Tools::Timestamp::FromString(utc);
			return !marketSegment.IsLive(at) && at < marketSegment.StaleFrom(nextWeekPreOpen);
		};
		Check("64 at Friday 17:09 CT, after the close: closed, still answered for", deadAndAnswered(64, "2026-12-18 23:09:00"), true);
		Check("64 at Saturday 12:00 CT: closed, still answered for", deadAndAnswered(64, "2026-12-19 18:00:00"), true);
		Check("68 at Sunday 15:59 CT: closed, still answered for", deadAndAnswered(68, "2026-12-20 21:59:00"), true);
		Check("64 runs out at the next week's pre-open, Sunday 16:00 CT", schedule.GetMarketSegment(64)->StaleFrom(nextWeekPreOpen).ToString().substr(0, 19), std::string("2026-12-20 22:00:00"));
		Check("88 runs out where its Sunday span ends, Monday 09:40 CT", schedule.GetMarketSegment(88)->StaleFrom(nextWeekPreOpen).ToString().substr(0, 19), std::string("2026-12-21 15:40:00"));
		Check("88 at Sunday 16:30 CT, its own pre-open: live", schedule.GetMarketSegment(88)->IsLive(Tools::Timestamp::FromString("2026-12-20 22:30:00")), true);
	}

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
