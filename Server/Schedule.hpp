#pragma once

// When each market segment has a market, which is when its gateway is worth a logon. CME publishes
// its week of market states as TradingSessionList.dat; the C# CalendarDownloader downloads it hourly
// and files every segment's opens and closes as session events, one folder per segment:
// <SessionEventDirectoryPath>/MarketSegment/<id>/<UTC yyyy-MM-dd>.sessionevent. A segment opens when
// its first group turns live (pre-open, open, halt or post-close) and closes when its last stops
// (close or not available); CME's test products count for nothing. The downloader owns that rule, so
// this reads and applies it and never recomputes it.
//
// A file holds one JSON line per version of an event, appended only, in the day file of the event's
// own time: a later line for the same event (time, group, segment) amends it, a cancelled one removes
// it, and a last line without its newline is a write in progress and is skipped. What has happened is
// never filed again, so a segment is read from the last event at or before now onwards: the state it
// is in, then everything after. All times are UTC.

#include "CmeServerConfig.hpp"   // NextCmeWeekPreOpen
#include "GenericTick.hpp"       // Data::TradingStatus
#include "Json.hpp"
#include "Timestamp.hpp"

#include <magic_enum.hpp>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <format>
#include <fstream>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <tuple>
#include <vector>

namespace Server
{

// A moment as Chicago wall-clock text with its weekday, for what people read: the files themselves stay UTC.
inline std::string ToChicagoText(Tools::Timestamp timestamp)
{
	static const std::chrono::time_zone* timeZone = std::chrono::locate_zone("America/Chicago");
	const std::chrono::zoned_time zoned(timeZone, std::chrono::floor<std::chrono::seconds>(timestamp.ToChrono()));
	return std::format("{:%a %m-%d %H:%M} CT", zoned);
}

// The header every calendar event line starts with, as C#'s CalendarEventHeader writes it: the fields read here, by name.
struct CalendarEventHeader
{
	bool IsCancelled = false;       // this version withdraws the event
	Tools::Timestamp Timestamp;     // when the state starts
	Tools::Timestamp NicTimestamp;  // when this version was first seen

	struct glaze
	{
		using T = CalendarEventHeader;
		static constexpr auto value = glz::object(
			"IsCancelled", &T::IsCancelled,
			"Timestamp", &T::Timestamp,
			"NicTimestamp", &T::NicTimestamp);
	};
};

// One line of a session file, as C#'s SessionEvent writes it: a segment's event has no product group and is Open or Closed.
struct SessionEvent
{
	Server::CalendarEventHeader CalendarEventHeader;
	std::string ProductGroupRoot;   // CME tag 1151; empty on a segment's event
	uint8_t MarketSegmentId = 0;    // CME tag 1300
	Data::TradingStatus TradingStatus = Data::TradingStatus::Unknown;

	// The event this version is of: later lines for the same one amend or cancel it.
	std::tuple<int64_t, std::string, uint8_t> Identity() const { return {CalendarEventHeader.Timestamp.NanosSinceEpoch, ProductGroupRoot, MarketSegmentId}; }

	struct glaze
	{
		using T = SessionEvent;
		static constexpr auto value = glz::object(
			"CalendarEventHeader", &T::CalendarEventHeader,
			"ProductGroupRoot", &T::ProductGroupRoot,
			"MarketSegmentId", &T::MarketSegmentId,
			"TradingStatus", &T::TradingStatus);
	};
};

// One span of time, half-open: live from From, dead from To.
struct LiveSpan
{
	Tools::Timestamp From;
	Tools::Timestamp To;
};

// One market segment's hours as filed: its live spans in time order from the state it is in at the read, and how far the files reach.
struct MarketSegmentSchedule
{
	int32_t MarketSegmentId = 0;
	std::vector<LiveSpan> Live;
	Tools::Timestamp Horizon;     // the last event filed: past it the files say nothing
	Tools::Timestamp StaleFrom;   // when the files stop answering for the segment (see GetStaleFrom)

	// Is the segment live at this moment?
	bool IsLive(Tools::Timestamp at) const
	{
		for (const LiveSpan& span : Live)
			if (span.From <= at && at < span.To)
				return true;
		return false;
	}

	// When the segment next comes live at or after this moment: now if it is live, else the next span's start, else zero when the files hold no more.
	Tools::Timestamp NextLiveStart(Tools::Timestamp at) const
	{
		for (const LiveSpan& span : Live)
		{
			if (span.From <= at && at < span.To)
				return at;
			if (at < span.From)
				return span.From;
		}
		return Tools::Timestamp{};
	}

	// When files reaching to this horizon stop answering. CME's file lists one week's trade dates and at most the next Monday's, so two days back from its last event is
	// always inside the week it was published for: past the segment's last event it is closed until the next week's first pre-open (a Friday close is dead over the
	// weekend, never unknown), and a last event already in the next week ends what the files know.
	static Tools::Timestamp GetStaleFrom(Tools::Timestamp horizon) { return std::max(horizon, NextCmeWeekPreOpen(horizon - Tools::Duration::FromDays(2))); }

	// The segment's folder under the session-event directory.
	static std::filesystem::path GetDirectoryPath(const std::filesystem::path& sessionEventDirectoryPath, int32_t marketSegmentId)
	{
		return sessionEventDirectoryPath / "MarketSegment" / std::to_string(marketSegmentId);
	}

	// One day file's events: the last version of each, cancelled ones dropped, in time order. A last line without its newline is still being written and is skipped.
	static std::vector<SessionEvent> ReadFile(const std::filesystem::path& filePath)
	{
		// Step 1: Read the file whole: a day of one segment is a few lines.
		std::ifstream stream(filePath, std::ios::binary);
		if (!stream.is_open())
			throw std::runtime_error("MarketSegmentSchedule::ReadFile: cannot open " + filePath.string());
		std::stringstream buffer;
		buffer << stream.rdbuf();
		const std::string text = buffer.str();

		// Step 2: Every complete line, a later version of an event replacing the earlier.
		std::map<std::tuple<int64_t, std::string, uint8_t>, SessionEvent> latest;
		for (size_t start = 0, end = text.find('\n'); end != std::string::npos; start = end + 1, end = text.find('\n', start))
		{
			if (end == start)
				continue;
			const SessionEvent sessionEvent = Tools::Json::Deserialize<SessionEvent>(std::string_view(text).substr(start, end - start));
			latest[sessionEvent.Identity()] = sessionEvent;
		}

		// Step 3: What stands, in time order (the map's own).
		std::vector<SessionEvent> sessionEvents;
		for (const auto& [identity, sessionEvent] : latest)
			if (!sessionEvent.CalendarEventHeader.IsCancelled)
				sessionEvents.push_back(sessionEvent);
		return sessionEvents;
	}

	// Read a segment's folder as of now: back from today's file to the last event at or before now, then every file after. Throws when the folder is missing or holds no event, since nothing would say when the segment's gateway has a market.
	static MarketSegmentSchedule Load(const std::filesystem::path& sessionEventDirectoryPath, int32_t marketSegmentId, Tools::Timestamp now)
	{
		// Step 1: The segment's day files, in date order (the names sort as dates).
		const std::filesystem::path directoryPath = GetDirectoryPath(sessionEventDirectoryPath, marketSegmentId);
		if (!std::filesystem::is_directory(directoryPath))
			throw std::runtime_error("MarketSegmentSchedule::Load: " + directoryPath.string() + " does not exist; CalendarDownloader files segment " + std::to_string(marketSegmentId) + "'s hours there, so it cannot be served");
		std::vector<std::filesystem::path> filePaths;
		for (const std::filesystem::directory_entry& entry : std::filesystem::directory_iterator(directoryPath))
			if (entry.is_regular_file() && entry.path().extension() == ".sessionevent")
				filePaths.push_back(entry.path());
		std::sort(filePaths.begin(), filePaths.end());

		// Step 2: Back from today's file to the one holding the last event at or before now; nothing earlier changes what the segment does from now on.
		const std::string today = now.ToDateString();
		size_t first = static_cast<size_t>(std::upper_bound(filePaths.begin(), filePaths.end(), today, [](const std::string& day, const std::filesystem::path& filePath) { return day < filePath.stem().string(); }) - filePaths.begin());
		std::vector<std::vector<SessionEvent>> days(filePaths.size());
		std::vector<bool> isRead(filePaths.size(), false);
		while (first > 0)
		{
			--first;
			days[first] = ReadFile(filePaths[first]);
			isRead[first] = true;
			if (std::any_of(days[first].begin(), days[first].end(), [&](const SessionEvent& sessionEvent) { return sessionEvent.CalendarEventHeader.Timestamp <= now; }))
				break;
		}

		// Step 3: Every event from there on, in time order.
		std::vector<SessionEvent> sessionEvents;
		for (size_t index = first; index < filePaths.size(); ++index)
		{
			if (!isRead[index])
				days[index] = ReadFile(filePaths[index]);
			sessionEvents.insert(sessionEvents.end(), days[index].begin(), days[index].end());
		}
		if (sessionEvents.empty())
			throw std::runtime_error("MarketSegmentSchedule::Load: " + directoryPath.string() + " holds no session event; CalendarDownloader has not filed segment " + std::to_string(marketSegmentId) + "'s hours, so it cannot be served");

		// Step 4: The spans. Before the first event read the segment is in the state that event leaves, so a first close means it was live already.
		MarketSegmentSchedule schedule;
		schedule.MarketSegmentId = marketSegmentId;
		bool isLive = sessionEvents.front().TradingStatus == Data::TradingStatus::Closed;
		Tools::Timestamp liveFrom = Tools::Timestamp::MinValue;
		for (const SessionEvent& sessionEvent : sessionEvents)
		{
			if (sessionEvent.TradingStatus != Data::TradingStatus::Open && sessionEvent.TradingStatus != Data::TradingStatus::Closed)
				throw std::runtime_error("MarketSegmentSchedule::Load: " + directoryPath.string() + " has a " + std::string(magic_enum::enum_name(sessionEvent.TradingStatus)) + " event at " + sessionEvent.CalendarEventHeader.Timestamp.ToString() + "; a segment is only ever Open or Closed");
			const bool opens = sessionEvent.TradingStatus == Data::TradingStatus::Open;
			if (opens && !isLive)
				liveFrom = sessionEvent.CalendarEventHeader.Timestamp;
			else if (!opens && isLive)
				schedule.Live.push_back({liveFrom, sessionEvent.CalendarEventHeader.Timestamp});
			isLive = opens;
		}
		if (isLive)
			schedule.Live.push_back({liveFrom, Tools::Timestamp::MaxValue});

		// Step 5: How far the files reach, and so when they stop answering.
		schedule.Horizon = sessionEvents.back().CalendarEventHeader.Timestamp;
		schedule.StaleFrom = GetStaleFrom(schedule.Horizon);
		return schedule;
	}
};

} // namespace Server
