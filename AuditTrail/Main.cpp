// Writes a CME front-end audit trail CSV from the iLink 3 wire logs of the environment a settings
// file names. Off the trading path. Without a market segment: one UTC day, every configured
// gateway, every business message — the certification upload. With "all" or market segments:
// Market Regulation's production sample — one trade date (17:00 Chicago to 17:00 Chicago), the
// session's messages on those gateways, with the party registrations they reference in time order.
//
//   AuditTrail <settings.json> <YYYY-MM-DD> [out.csv|-] [secdef.dat|-] [all|marketSegmentId...]
//   (- for out.csv: the CSV goes to stdout; - for secdef: the environment's newest staged week)

#include "AuditTrail.hpp"

#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

int main(int argc, char** argv)
{
	// Step 1: The environment from the settings file, the day from the command line.
	if (argc < 3)
	{
		std::cerr << "usage: AuditTrail <settings.json> <YYYY-MM-DD> [out.csv|-] [secdef.dat|-] [all|marketSegmentId...]\n";
		return 2;
	}
	const ILink3::ILink3Config config = ILink3::ILink3Config::Load(argv[1]);
	const Tools::Timestamp date = Tools::Timestamp::FromString(argv[2], "%Y-%m-%d");

	// Step 2: Write the day, contracts named by symbol from the catalog, to the file named or to stdout.
	AuditTrail::AuditTrailWriter writer(config, AuditTrail::LoadSymbols(argc > 4 && std::string(argv[4]) != "-" ? std::filesystem::path(argv[4]) : ILink3::FindNewestSecDefPath(config.Environment)));
	const bool productionSample = argc > 5;
	std::vector<int32_t> marketSegmentIds;
	for (int i = 5; i < argc; ++i)
		if (std::string(argv[i]) != "all")
			marketSegmentIds.push_back(std::stoi(argv[i]));
	const auto write = [&](std::ostream& out) { if (productionSample) writer.WriteProductionSample(date, marketSegmentIds, out); else writer.Write(date, out); };
	if (argc > 3 && std::string(argv[3]) != "-")
	{
		const std::filesystem::path path = argv[3];
		if (path.has_parent_path())
			std::filesystem::create_directories(path.parent_path());
		std::ofstream out(path);
		if (!out.is_open())
			throw std::runtime_error("AuditTrail: cannot write " + path.string());
		write(out);
		std::cerr << "Audit trail for " << date.ToDateString() << (productionSample ? " (production sample)" : "") << " written to " << path.string() << "\n";
	}
	else
		write(std::cout);
	return 0;
}
