// Writes one day's CME front-end audit trail CSV from the iLink 3 wire logs of the environment a
// settings file names. Off the trading path: run it after the day, for the AutoCert+ audit trail
// suite, or on demand for Market Regulation's production sample. Every business message of every
// configured gateway that day, one row each, in processing order.
//
//   AuditTrail <settings.json> <YYYY-MM-DD> [out.csv]     (without out.csv the CSV goes to stdout)

#include "AuditTrail.hpp"

#include <fstream>
#include <iostream>

int main(int argc, char** argv)
{
	// Step 1: The environment from the settings file, the day from the command line.
	if (argc < 3)
	{
		std::cerr << "usage: AuditTrail <settings.json> <YYYY-MM-DD> [out.csv]\n";
		return 2;
	}
	const ILink3::ILink3Config config = ILink3::ILink3Config::Load(argv[1]);
	const Tools::Timestamp date = Tools::Timestamp::FromString(argv[2], "%Y-%m-%d");

	// Step 2: Write the day, to the file named or to stdout.
	AuditTrail::AuditTrailWriter writer(config);
	if (argc > 3)
	{
		std::ofstream out(argv[3]);
		writer.Write(date, out);
		std::cerr << "Audit trail for " << date.ToDateString() << " written to " << argv[3] << "\n";
	}
	else
		writer.Write(date, std::cout);
	return 0;
}
