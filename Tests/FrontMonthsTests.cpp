// CME's front months as staged, against the week's security definitions: how many futures the
// catalog commit will flag, and, for the products named (default ES, MES, NQ, NKD, 6E, GC, MGC, BTC),
// which contract is the front month. Passing means the file loads, it names front months the
// security definitions know, and every named product has exactly one. Offline; reads the files only.
//
//   FrontMonthsTests <FrontMonths.json> <secdef.dat> [root...]

#include "FrontMonths.hpp"
#include "SecDefFile.hpp"

#include <iostream>
#include <map>
#include <string>
#include <vector>

int main(int argc, char** argv)
{
	if (argc < 3)
	{
		std::cerr << "usage: FrontMonthsTests <FrontMonths.json> <secdef.dat> [root...]\n";
		return 2;
	}
	std::vector<std::string> roots(argv + 3, argv + argc);
	if (roots.empty())
		roots = {"ES", "MES", "NQ", "NKD", "6E", "GC", "MGC", "BTC"};

	// Step 1: Both files, and every future of the catalog marked as the commit marks it.
	const Server::FrontMonths frontMonths = Server::FrontMonths::Load(argv[1]);
	const SecDef::SecDefFile secdef = SecDef::SecDefFile::Load(argv[2]);
	std::map<std::string, std::vector<std::string>> frontMonthsByRoot;
	size_t futures = 0, flagged = 0;
	for (const SecDef::SecDef& instrument : secdef.Instruments())
	{
		const Data::InstrumentHeader& header = instrument.InstrumentHeader256.AsInstrumentHeader();
		if (header.InstrumentType != Data::InstrumentType::Future)
			continue;
		++futures;
		if (!frontMonths.IsFrontMonth(instrument.SecurityID()))
			continue;
		++flagged;
		frontMonthsByRoot[header.Root.ToString()].push_back(instrument.InstrumentHeader256.AsFuture().MaturityDate.ToDateString());
	}
	std::cout << frontMonths.Futures.size() << " front months for CME business date " << frontMonths.ExchBusinessDate << "; " << flagged << " of the catalog's " << futures << " futures flagged\n\n";

	// Step 2: The named products, one front month each.
	int failures = 0;
	if (frontMonths.Futures.empty() || flagged == 0)
	{
		std::cout << "  FAIL: nothing flagged\n";
		++failures;
	}
	for (const std::string& root : roots)
	{
		const std::vector<std::string>& expiries = frontMonthsByRoot[root];
		const bool held = expiries.size() == 1;
		std::cout << (held ? "  ok:   " : "  FAIL: ") << root << " front month " << (expiries.empty() ? "none" : expiries.front()) << (expiries.size() > 1 ? " (and " + std::to_string(expiries.size() - 1) + " more)" : "") << "\n";
		failures += held ? 0 : 1;
	}
	std::cout << (failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(failures) + " FAILED\n");
	return failures == 0 ? 0 : 1;
}
