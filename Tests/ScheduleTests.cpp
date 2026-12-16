// The market segments' hours as CmeServer's logon gate reads them from CalendarDownloader's session files.
// Without arguments it checks the reader on files it writes itself, line for line in the C# writer's
// format: amended and cancelled events, a torn last line, a segment already live at the first event, the
// files running out, and the refusals. With a session-event folder it prints the served segments' hours
// as of a moment, and for the weeks it knows checks the moments that matter against them: the October
// closures' logons all in dead time, and the 2026-12-13 week answered over its weekend.
//
//   ScheduleTests [<session-event directory> [<as of, UTC "YYYY-MM-DD HH:MM:SS">]]

#include "CmeServerConfig.hpp"
#include "Schedule.hpp"

#include <unistd.h>

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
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

	// Report that a call throws, with its message.
	void CheckThrows(const std::string& what, const std::function<void()>& call)
	{
		try
		{
			call();
			std::cout << "  FAIL: " << what << " did not throw\n";
			++g_failures;
		}
		catch (const std::exception& error)
		{
			std::cout << "  ok:   " << what << " throws: " << error.what() << "\n";
		}
	}

	// A UTC text as a timestamp.
	Tools::Timestamp At(const char* utc) { return Tools::Timestamp::FromString(utc); }

	// A timestamp as its UTC text to the second, for comparing.
	std::string Text(Tools::Timestamp timestamp) { return timestamp.ToString().substr(0, 19); }

	// One segment event line exactly as C#'s CalendarDownloader writes it (Json.SerializeToLine of SessionEvent), newline included.
	std::string Line(int32_t marketSegmentId, const char* utc, const char* tradingStatus, bool isCancelled = false)
	{
		return std::string("{\"CalendarEventHeader\":{\"PublishTimestamp\":\"2026-12-13 09:30:00.000_000_000\",\"Header\":{\"Type\":\"Session\"},\"IsCancelled\":") + (isCancelled ? "true" : "false")
			+ ",\"Timestamp\":\"" + utc + ".000_000_000\",\"NicTimestamp\":\"2026-12-13 09:30:00.000_000_000\"},\"ProductGroupRoot\":\"\",\"TradeDate\":\"1970-01-01 00:00:00.000_000_000\",\"MarketSegmentId\":"
			+ std::to_string(marketSegmentId) + ",\"TradingStatus\":\"" + tradingStatus + "\"}\n";
	}

	// Append text to one segment's day file under a session-event folder.
	void Append(const std::filesystem::path& directoryPath, int32_t marketSegmentId, const char* day, const std::string& text)
	{
		const std::filesystem::path folderPath = Server::MarketSegmentSchedule::GetDirectoryPath(directoryPath, marketSegmentId);
		std::filesystem::create_directories(folderPath);
		std::ofstream(folderPath / (std::string(day) + ".sessionevent"), std::ios::app | std::ios::binary) << text;
	}

	// Print one segment's hours: its live spans and the dead gaps between them, in Chicago time.
	void PrintMarketSegment(const Server::MarketSegmentSchedule& schedule)
	{
		const auto chicago = [](Tools::Timestamp timestamp) { return timestamp == Tools::Timestamp::MinValue ? std::string("(before)") : timestamp == Tools::Timestamp::MaxValue ? std::string("(after)") : Server::ToChicagoText(timestamp); };
		std::cout << "Market segment " << schedule.MarketSegmentId << ", filed to " << chicago(schedule.Horizon) << ", answered for until " << chicago(schedule.StaleFrom) << ":\n";
		for (size_t index = 0; index < schedule.Live.size(); ++index)
		{
			std::cout << "   live  " << chicago(schedule.Live[index].From) << "  ->  " << chicago(schedule.Live[index].To) << "\n";
			if (index + 1 < schedule.Live.size())
				std::cout << "   DEAD  " << chicago(schedule.Live[index].To) << "  ->  " << chicago(schedule.Live[index + 1].From) << "  (" << static_cast<int64_t>((schedule.Live[index + 1].From - schedule.Live[index].To).GetTotalMinutes()) << " min)\n";
		}
	}

	// The reader on files written here: every rule of the format and of the gate's reading of it.
	void CheckReader()
	{
		const std::filesystem::path directoryPath = std::filesystem::temp_directory_path() / ("ScheduleTests-" + std::to_string(::getpid()));
		std::filesystem::remove_all(directoryPath);

		// Step 1: A week of segment 64 as CME's 2026-12-13 file has it, Sunday to Friday, over day files; read on the Sunday morning before it opens.
		std::cout << "A week as filed:\n";
		Append(directoryPath, 64, "2026-12-11", Line(64, "2026-12-11 22:00:00", "Closed"));   // the week before: read back to, since it is the state at the read
		Append(directoryPath, 64, "2026-12-13", Line(64, "2026-12-13 22:00:00", "Open"));
		Append(directoryPath, 64, "2026-12-14", Line(64, "2026-12-14 22:00:00", "Closed") + Line(64, "2026-12-14 22:45:00", "Open"));
		Append(directoryPath, 64, "2026-12-18", Line(64, "2026-12-18 22:00:00", "Closed"));
		const Server::MarketSegmentSchedule week = Server::MarketSegmentSchedule::Load(directoryPath, 64, At("2026-12-13 09:30:00"));
		Check("spans: the one ending at the last Friday's close read back to, then two", week.Live.size(), size_t(3));
		Check("Sunday 15:59 CT, before the open: dead", week.IsLive(At("2026-12-13 21:59:00")), false);
		Check("Sunday 16:00 CT, the open: live", week.IsLive(At("2026-12-13 22:00:00")), true);
		Check("Monday 16:20 CT, the maintenance: dead", week.IsLive(At("2026-12-14 22:20:00")), false);
		Check("next live after Monday's close is the 16:45 pre-open", Text(week.NextLiveStart(At("2026-12-14 22:20:00"))), std::string("2026-12-14 22:45:00"));
		Check("Thursday: live", week.IsLive(At("2026-12-17 18:00:00")), true);
		Check("Friday 16:00 CT, the close: dead", week.IsLive(At("2026-12-18 22:00:00")), false);
		Check("nothing live after the Friday close", week.NextLiveStart(At("2026-12-18 23:00:00")).NanosSinceEpoch, int64_t(0));
		Check("filed to the Friday close", Text(week.Horizon), std::string("2026-12-18 22:00:00"));
		Check("answered for over the weekend, to the next week's pre-open, Sunday 16:00 CT", Text(week.StaleFrom), std::string("2026-12-20 22:00:00"));

		// Step 2: Versions: an early close moves Friday's close (a cancel plus a new event), a repeated line for one event keeps the last, a torn last line is skipped.
		std::cout << "Amended, cancelled and torn lines:\n";
		Append(directoryPath, 64, "2026-12-18", Line(64, "2026-12-18 22:00:00", "Closed", true) + Line(64, "2026-12-18 18:15:00", "Closed"));
		Append(directoryPath, 64, "2026-12-14", Line(64, "2026-12-14 22:45:00", "Closed") + Line(64, "2026-12-14 22:45:00", "Open"));
		Append(directoryPath, 64, "2026-12-18", Line(64, "2026-12-18 20:00:00", "Open").substr(0, 90));
		const Server::MarketSegmentSchedule amended = Server::MarketSegmentSchedule::Load(directoryPath, 64, At("2026-12-13 09:30:00"));
		Check("Friday 12:30 CT, after the early close: dead", amended.IsLive(At("2026-12-18 18:30:00")), false);
		Check("Friday 12:00 CT, before it: live", amended.IsLive(At("2026-12-18 18:00:00")), true);
		Check("Monday's pre-open, filed twice, stands as its last line", amended.IsLive(At("2026-12-14 23:00:00")), true);
		Check("the torn half line is not read: filed to the early close", Text(amended.Horizon), std::string("2026-12-18 18:15:00"));
		Check("spans, as before", amended.Live.size(), size_t(3));

		// Step 3: Read mid-week, after the files reach back years: from the last event at or before now, and nothing older.
		std::cout << "Read mid-week:\n";
		Append(directoryPath, 64, "2024-09-01", Line(64, "2024-09-01 22:00:00", "Open"));
		const Server::MarketSegmentSchedule midWeek = Server::MarketSegmentSchedule::Load(directoryPath, 64, At("2026-12-16 12:00:00"));
		Check("spans: the one Monday's file opens with a close, then Monday's pre-open to the early close", midWeek.Live.size(), size_t(2));
		Check("the first is live from before Monday's file: the 2024 open is never read", Text(midWeek.Live.front().From), std::string("1970-01-01 00:00:00"));
		Check("the second starts at Monday's pre-open", Text(midWeek.Live.back().From), std::string("2026-12-14 22:45:00"));
		Check("Wednesday: live", midWeek.IsLive(At("2026-12-16 12:00:00")), true);

		// Step 4: A segment already live at the first event read (open around the clock until a Saturday window), and one open past the files' end.
		std::cout << "Live before the first event and after the last:\n";
		Append(directoryPath, 74, "2026-12-19", Line(74, "2026-12-19 08:00:00", "Closed") + Line(74, "2026-12-19 09:45:00", "Open"));
		const Server::MarketSegmentSchedule aroundTheClock = Server::MarketSegmentSchedule::Load(directoryPath, 74, At("2026-12-14 12:00:00"));
		Check("Monday, before its first event, a close: live", aroundTheClock.IsLive(At("2026-12-14 12:00:00")), true);
		Check("Saturday 02:30 CT, its window: dead", aroundTheClock.IsLive(At("2026-12-19 08:30:00")), false);
		Check("a year on, past its last event, an open: live", aroundTheClock.IsLive(At("2027-12-19 08:30:00")), true);

		// Step 5: Where the files stop answering: a Friday close is answered over the weekend; a last event already in the next week ends it there.
		std::cout << "Where the files stop answering:\n";
		Check("a Friday close: the next Sunday's pre-open", Text(Server::MarketSegmentSchedule::GetStaleFrom(At("2026-12-18 22:00:00"))), std::string("2026-12-20 22:00:00"));
		Check("a Thursday early close (a closed Friday): the next Sunday's pre-open", Text(Server::MarketSegmentSchedule::GetStaleFrom(At("2026-12-24 18:15:00"))), std::string("2026-12-27 22:00:00"));
		Check("a Monday close in the next week: itself", Text(Server::MarketSegmentSchedule::GetStaleFrom(At("2026-12-21 15:40:00"))), std::string("2026-12-21 15:40:00"));
		Check("a Friday close the week daylight saving starts: Sunday 16:00 CDT", Text(Server::MarketSegmentSchedule::GetStaleFrom(At("2027-03-12 22:00:00"))), std::string("2027-03-14 21:00:00"));

		// Step 6: The refusals: no folder, a folder with no event, and a state a segment never has.
		std::cout << "Refusals:\n";
		CheckThrows("a segment without a folder", [&]() { Server::MarketSegmentSchedule::Load(directoryPath, 99, At("2026-12-13 09:30:00")); });
		std::filesystem::create_directories(Server::MarketSegmentSchedule::GetDirectoryPath(directoryPath, 98));
		CheckThrows("a segment whose folder holds no event", [&]() { Server::MarketSegmentSchedule::Load(directoryPath, 98, At("2026-12-13 09:30:00")); });
		Append(directoryPath, 97, "2026-12-13", Line(97, "2026-12-13 22:00:00", "PreOpen"));
		CheckThrows("a segment event that is neither Open nor Closed", [&]() { Server::MarketSegmentSchedule::Load(directoryPath, 97, At("2026-12-13 09:30:00")); });

		std::filesystem::remove_all(directoryPath);
	}

	// The weeks this knows, against a real folder: each read as a server starting before the week would read it.
	void CheckKnownWeeks(const std::filesystem::path& directoryPath)
	{
		// Step 1: A segment's hours as of a moment, when the folder holds them.
		const auto load = [&](int32_t marketSegmentId, const char* asOf) { return Server::MarketSegmentSchedule::Load(directoryPath, marketSegmentId, At(asOf)); };
		const auto holds = [&](int32_t marketSegmentId, const char* day) { return std::filesystem::exists(Server::MarketSegmentSchedule::GetDirectoryPath(directoryPath, marketSegmentId) / (std::string(day) + ".sessionevent")); };

		// Step 2: The week of the October closures: the four moments the old loop logged on, each in dead time, and the moments trading resumed, each live.
		if (holds(68, "2026-11-06") && holds(64, "2026-11-02") && holds(74, "2026-11-07"))
		{
			std::cout << "The closures' moments against the 2026-11-01 week:\n";
			Check("68 at Sunday 03:16 CT, the backup logons: dead", load(68, "2026-11-01 09:16:00").IsLive(At("2026-11-01 09:16:00")), false);
			Check("68 at Friday 17:09 CT, the week roll: dead", load(68, "2026-11-01 09:30:00").IsLive(At("2026-11-06 23:09:00")), false);
			Check("64 at Sunday 03:11 CT: dead", load(64, "2026-11-01 09:11:00").IsLive(At("2026-11-01 09:11:00")), false);
			Check("74 at Saturday 02:30 CT, inside the crypto window: dead", load(74, "2026-11-01 09:30:00").IsLive(At("2026-11-07 08:30:00")), false);
			Check("74 at Saturday 03:46 CT, after the pre-open: live", load(74, "2026-11-01 09:30:00").IsLive(At("2026-11-07 09:46:00")), true);
			Check("64 at Sunday 16:00 CT, the pre-open: live", load(64, "2026-11-01 09:30:00").IsLive(At("2026-11-01 22:00:00")), true);
			Check("68 at Saturday 05:00 CT, the trade-at-cash-open session: live", load(68, "2026-11-01 09:30:00").IsLive(At("2026-11-07 11:00:00")), true);
			Check("64 at Monday 16:20 CT, the daily close: dead", load(64, "2026-11-01 09:30:00").IsLive(At("2026-11-02 22:20:00")), false);
			Check("next live after 64's Monday close is the 16:45 pre-open", Text(load(64, "2026-11-01 09:30:00").NextLiveStart(At("2026-11-02 22:20:00"))), std::string("2026-11-02 22:45:00"));
		}

		// Step 3: The week of 2026-12-13: past a segment's Friday close it stays closed over the weekend, never stale, so no logon is tried on a closed gateway; a segment whose last event runs into the next week is answered for until then.
		if (holds(64, "2026-12-18") && holds(68, "2026-12-18") && holds(88, "2026-12-21"))
		{
			std::cout << "Where the 2026-12-13 week stops answering:\n";
			const Server::MarketSegmentSchedule equity = load(64, "2026-12-13 09:30:00");
			const Server::MarketSegmentSchedule interestRate = load(68, "2026-12-13 09:30:00");
			const Server::MarketSegmentSchedule foreignExchange = load(88, "2026-12-13 09:30:00");
			const auto deadAndAnswered = [](const Server::MarketSegmentSchedule& schedule, const char* utc) { return !schedule.IsLive(At(utc)) && At(utc) < schedule.StaleFrom; };
			Check("64 at Sunday 10:00 CT, CME's test product open: dead", equity.IsLive(At("2026-12-13 16:00:00")), false);
			Check("64 at Monday 16:01 CT, inside the maintenance: dead", equity.IsLive(At("2026-12-14 22:01:00")), false);
			Check("64 at Friday 17:09 CT, after the close: closed, still answered for", deadAndAnswered(equity, "2026-12-18 23:09:00"), true);
			Check("64 at Saturday 12:00 CT: closed, still answered for", deadAndAnswered(equity, "2026-12-19 18:00:00"), true);
			Check("68 at Sunday 15:59 CT: closed, still answered for", deadAndAnswered(interestRate, "2026-12-20 21:59:00"), true);
			Check("64 runs out at the next week's pre-open, Sunday 16:00 CT", Text(equity.StaleFrom), std::string("2026-12-20 22:00:00"));
			Check("88 runs out where its Sunday span ends, Monday 09:40 CT", Text(foreignExchange.StaleFrom), std::string("2026-12-21 15:40:00"));
			Check("88 at Sunday 16:30 CT, its own pre-open: live", foreignExchange.IsLive(At("2026-12-20 22:30:00")), true);
		}
	}
}

int main(int argc, char** argv)
{
	// Step 1: The reader on its own files.
	CheckReader();

	// Step 2: A real folder: every segment it holds as of the moment given (now by default), then the weeks it knows.
	if (argc > 1)
	{
		const std::filesystem::path directoryPath = argv[1];
		const Tools::Timestamp asOf = argc > 2 ? At(argv[2]) : Tools::Timestamp::UtcNow();
		std::cout << "\nSession events " << directoryPath.string() << " as of " << Server::ToChicagoText(asOf) << ":\n";
		std::vector<int32_t> marketSegmentIds;
		for (const std::filesystem::directory_entry& entry : std::filesystem::directory_iterator(directoryPath / "MarketSegment"))
			marketSegmentIds.push_back(std::stoi(entry.path().filename().string()));
		std::sort(marketSegmentIds.begin(), marketSegmentIds.end());
		for (const int32_t marketSegmentId : marketSegmentIds)
			PrintMarketSegment(Server::MarketSegmentSchedule::Load(directoryPath, marketSegmentId, asOf));
		CheckKnownWeeks(directoryPath);
	}

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
