// The week's party registration as the server stores and reuses it. Checks, in a scratch
// directory: an empty store is not valid; a stored registration is valid for the same parties this
// week and not for different parties; a cleared one is not valid. Then, given an environment's
// settings, shows the registration stored for it, or seeds it from an id the service gateway
// acknowledged earlier this week (from its log) so the server can start while the service gateway
// is down.
//
//   PartyRegistration                                      the checks
//   PartyRegistration <settings.json> show                 the stored registration for that environment
//   PartyRegistration <settings.json> seed <id>            store an acknowledged id for this week's parties

#include "ILink3Config.hpp"
#include "SessionStore.hpp"
#include "Json.hpp"

#include <cstdint>
#include <filesystem>
#include <functional>
#include <iostream>
#include <string>

static int g_failures = 0;

static void CheckEqual(const std::string& what, int64_t actual, int64_t expected)
{
	std::cout << (actual == expected ? "  ok:   " : "  FAIL: ") << what << " = " << actual << (actual == expected ? "" : ", expected " + std::to_string(expected)) << "\n";
	if (actual != expected)
		++g_failures;
}

// The same fingerprint the server computes for the parties block.
static uint64_t Fingerprint(const ILink3::PartyDetailsConfig& parties)
{
	return std::hash<std::string>{}(Tools::Json::SerializeToLine(parties));
}

int main(int argc, char** argv)
{
	if (argc >= 3)
	{
		const ILink3::ILink3Config config = ILink3::ILink3Config::Load(argv[1]);
		ILink3::PartyRegistrationStore store;
		store.Open(ILink3::SessionStore::GetDirectoryPath(config.Environment));
		const std::string command = argv[2];
		if (command == "seed" && argc >= 4)
			store.Store(std::stoull(argv[3]), Fingerprint(config.Parties));
		const ILink3::StoredPartyRegistration& state = store.State();
		std::cout << "stored registration: id " << state.PartyDetailsListId << ", week start " << state.WeekStartSeconds << " (current " << ILink3::SessionStore::CurrentWeekStartSeconds() << "), parties "
		          << (state.PartiesFingerprint == Fingerprint(config.Parties) ? "match" : "differ") << " -> " << (store.IsValid(Fingerprint(config.Parties)) ? "valid, the server will reuse it" : "not valid, the server will register") << "\n";
		return 0;
	}

	// Step 1: A scratch store.
	const std::filesystem::path directory = std::filesystem::temp_directory_path() / "PartyRegistrationTests";
	std::filesystem::remove_all(directory);
	ILink3::PartyRegistrationStore store;
	store.Open(directory);
	CheckEqual("empty store is not valid", store.IsValid(12345), 0);

	// Step 2: Stored this week for these parties: valid for them, not for others.
	store.Store(1792749766233616, 12345);
	CheckEqual("stored id", static_cast<int64_t>(store.State().PartyDetailsListId), 1792749766233616);
	CheckEqual("valid for the same parties", store.IsValid(12345), 1);
	CheckEqual("not valid for different parties", store.IsValid(99999), 0);
	CheckEqual("stamped with the current week", store.State().WeekStartSeconds == ILink3::SessionStore::CurrentWeekStartSeconds(), 1);

	// Step 3: Survives reopening (it is the file), and clearing forgets it.
	{
		ILink3::PartyRegistrationStore reopened;
		reopened.Open(directory);
		CheckEqual("valid after reopening", reopened.IsValid(12345), 1);
		reopened.Clear();
	}
	CheckEqual("cleared: not valid", store.IsValid(12345), 0);
	std::filesystem::remove_all(directory);

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
