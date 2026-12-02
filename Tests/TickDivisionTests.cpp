// The exact price-to-tick conversion every book and every order price goes through. Fixed cases
// first — whole-unit ticks (equity index), half-unit ticks (FX futures, where the step is 0.5 Globex
// units and a whole-unit rounding once crossed every book), a negative spread price — then, given a
// security-definition file, every instrument CME lists: its step must equal CME's own minimum price
// increment (tag 969) in wire units, and whole tick counts must convert to prices and back exactly.
// Instruments with no fixed increment (969 = 0: user-defined spreads and options priced on a
// variable tick table) have no step to check and are counted, not tested.
//
//   TickDivisionTests [secdef.dat]

#include "TickDivision.hpp"

#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <string>
#include <string_view>

static int g_failures = 0;

// One named check; prints the values on a mismatch and counts it.
static void CheckEqual(const std::string& what, int64_t actual, int64_t expected)
{
	if (actual != expected)
	{
		std::cout << "  FAIL: " << what << " = " << actual << ", expected " << expected << "\n";
		++g_failures;
	}
	else
		std::cout << "  ok:   " << what << " = " << actual << "\n";
}

// A tag's value in one security-definition line, or empty when the line lacks it.
static std::string_view TagValue(std::string_view line, std::string_view tag)
{
	const std::string key = "\x01" + std::string(tag) + "=";
	const size_t start = line.find(key);
	if (start == std::string_view::npos)
		return {};
	const size_t valueStart = start + key.size();
	const size_t end = line.find('\x01', valueStart);
	return line.substr(valueStart, end == std::string_view::npos ? std::string_view::npos : end - valueStart);
}

int main(int argc, char** argv)
{
	// Step 1: Fixed cases, built the way the book builder and the router build them (display tick and display factor).
	std::cout << "MNQ (0.25 points, display factor 0.01: 25 Globex units):\n";
	const Schema::TickDivision mnq = Schema::TickDivision::FromDisplayTick(25 * 0.01, 0.01);
	CheckEqual("step", mnq.ToPriceMantissa(1), 25'000'000'000LL);
	CheckEqual("31225.50 in ticks", mnq.ToTicks(3'122'550'000'000'000LL), 124'902);

	std::cout << "6E (0.00005, display factor 0.0001: half a Globex unit):\n";
	const Schema::TickDivision sixE = Schema::TickDivision::FromDisplayTick(0.5 * 0.0001, 0.0001);
	CheckEqual("step", sixE.ToPriceMantissa(1), 500'000'000LL);
	CheckEqual("1.17505 (a half-unit price) in ticks", sixE.ToTicks(11'750'500'000'000LL), 23'501);
	CheckEqual("1.17500 (a whole-unit price) in ticks", sixE.ToTicks(11'750'000'000'000LL), 23'500);
	CheckEqual("23501 ticks back to the price", sixE.ToPriceMantissa(23'501), 11'750'500'000'000LL);

	std::cout << "6J (0.0000005, display factor 0.000001: half a Globex unit):\n";
	const Schema::TickDivision sixJ = Schema::TickDivision::FromDisplayTick(0.5 * 0.000001, 0.000001);
	CheckEqual("step", sixJ.ToPriceMantissa(1), 500'000'000LL);
	CheckEqual("6650.5 units in ticks", sixJ.ToTicks(6'650'500'000'000LL), 13'301);

	std::cout << "A negative calendar spread price (ES, -12.75 points):\n";
	CheckEqual("-1275 units in ticks", mnq.ToTicks(-1'275'000'000'000LL), -51);

	// Step 2: Every instrument in a security-definition file: the step is CME's own increment, and prices round-trip.
	if (argc > 1)
	{
		std::ifstream file(argv[1]);
		if (!file)
		{
			std::cout << "cannot open " << argv[1] << "\n";
			return 2;
		}
		int64_t instruments = 0, variableTick = 0, wrongSteps = 0, wrongRoundTrips = 0;
		for (std::string line; std::getline(file, line);)
		{
			const std::string_view increment = TagValue(line, "969"), displayFactor = TagValue(line, "9787");
			if (increment.empty() || displayFactor.empty())
				continue;
			++instruments;
			const double minPriceIncrement = std::strtod(std::string(increment).c_str(), nullptr), factor = std::strtod(std::string(displayFactor).c_str(), nullptr);
			const Schema::TickDivision division = Schema::TickDivision::FromDisplayTick(minPriceIncrement * factor, factor);   // the reader's tick size, then the division the router and books build
			const int64_t expectedStep = std::llround(minPriceIncrement * 1e9);
			if (expectedStep == 0)
			{
				++variableTick;
				continue;
			}
			if (division.ToPriceMantissa(1) != expectedStep)
			{
				if (++wrongSteps <= 5)
					std::cout << "  FAIL: SecurityID " << TagValue(line, "48") << " (" << TagValue(line, "55") << ") step " << division.ToPriceMantissa(1) << ", CME's increment " << expectedStep << "\n";
				continue;
			}
			for (int32_t ticks : {1, 3, 12'345, -7})
				if (division.ToTicks(division.ToPriceMantissa(ticks)) != ticks && ++wrongRoundTrips <= 5)
					std::cout << "  FAIL: SecurityID " << TagValue(line, "48") << " " << ticks << " ticks did not round-trip\n";
		}
		std::cout << "Swept " << instruments << " instruments (" << variableTick << " with no fixed increment, skipped): " << wrongSteps << " wrong steps, " << wrongRoundTrips << " failed round trips.\n";
		g_failures += static_cast<int>(wrongSteps + wrongRoundTrips);
	}

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
