// The session store's page and mirror, offline: a store opened on a scratch directory maps a page
// on tmpfs, a mirror copies it to the directory, a reopen finds the page itself, and a reopen after
// the page is gone (a reboot) seeds from the mirror. The point of the page is that the trading
// thread's stores never touch a disk-backed page, so the check also reads the page's path.
//
//   SessionStoreTests

#include "SessionStore.hpp"

#include <cstdint>
#include <filesystem>
#include <iostream>
#include <string>

static int g_failures = 0;

static void CheckEqual(const std::string& what, int64_t actual, int64_t expected)
{
	std::cout << (actual == expected ? "  ok:   " : "  FAIL: ") << what << " = " << actual << (actual == expected ? "" : ", expected " + std::to_string(expected)) << "\n";
	if (actual != expected)
		++g_failures;
}

int main()
{
	const std::filesystem::path directory = std::filesystem::temp_directory_path() / "SessionStoreTests";
	std::filesystem::remove_all(directory);
	std::string pageName = "HFT_" + (directory / "MSGW_7.state").string();
	std::replace(pageName.begin(), pageName.end(), '/', '_');
	const std::filesystem::path pagePath = std::filesystem::path("/dev/shm") / pageName;
	std::filesystem::remove(pagePath);

	// Step 1: A fresh store: nothing stored, the page on tmpfs, the mirror in the directory.
	std::cout << "Fresh store:\n";
	{
		ILink3::SessionStore store;
		store.Open(directory, 7);
		CheckEqual("fresh page reads as no session", static_cast<int64_t>(store.State().Uuid), 0);
		CheckEqual("the page is on tmpfs", std::filesystem::exists(pagePath) ? 1 : 0, 1);
		CheckEqual("the mirror exists", std::filesystem::exists(directory / "MSGW_7.state") ? 1 : 0, 1);
		store.BeginWeek(1234567);
		store.State().OutboundSeqNo = 42;
		store.State().InboundSeqNo = 17;
		store.Mirror();
	}

	// Step 2: A reopen (a process restart) finds the page itself.
	std::cout << "Reopen:\n";
	{
		ILink3::SessionStore store;
		store.Open(directory, 7);
		CheckEqual("session id kept", static_cast<int64_t>(store.State().Uuid), 1234567);
		CheckEqual("outbound kept", store.State().OutboundSeqNo, 42);
		store.State().OutboundSeqNo = 43;   // a store on the page the mirror has not seen yet
	}

	// Step 3: The page gone (a reboot): the mirror seeds it, holding what the last copy saw.
	std::cout << "Reboot:\n";
	std::filesystem::remove(pagePath);
	{
		ILink3::SessionStore store;
		store.Open(directory, 7);
		CheckEqual("session id from the mirror", static_cast<int64_t>(store.State().Uuid), 1234567);
		CheckEqual("outbound from the last copy (the close copies too)", store.State().OutboundSeqNo, 43);
		CheckEqual("inbound from the mirror", store.State().InboundSeqNo, 17);
	}

	// Step 4: A forgotten session leaves its id and inbound cursor as the stream to recover first; a fresh id within the week keeps that, and a brand-new week starts from CME's default stream.
	std::cout << "Forget and begin again:\n";
	{
		ILink3::SessionStore store;
		store.Open(directory, 7);
		store.Forget();
		CheckEqual("no current session", static_cast<int64_t>(store.State().Uuid), 0);
		CheckEqual("the forgotten id is the previous session", static_cast<int64_t>(store.State().PreviousUuid), 1234567);
		CheckEqual("owed from its inbound cursor", store.State().PreviousInboundSeqNo, 17);
		CheckEqual("nothing known sent past it yet", store.State().PreviousExchangeNextSeqNo, 17);
		CheckEqual("still this week", store.IsSameWeek() ? 1 : 0, 1);
		store.BeginWeek(7654321);
		CheckEqual("a fresh id", static_cast<int64_t>(store.State().Uuid), 7654321);
		CheckEqual("the previous session kept within the week", static_cast<int64_t>(store.State().PreviousUuid), 1234567);
		CheckEqual("its cursor kept", store.State().PreviousInboundSeqNo, 17);
		store.State().WeekStartSeconds = 1;   // a page from an earlier week
		store.BeginWeek(7654322);
		CheckEqual("a new week recovers from CME's default stream", static_cast<int64_t>(store.State().PreviousUuid), 0);
		CheckEqual("from its first number", store.State().PreviousInboundSeqNo, 1);
	}

	std::filesystem::remove(pagePath);
	std::filesystem::remove_all(directory);
	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
