// Loads a CME secdef file, reports how many futures and calendar spreads it holds, and lists the
// nearest-expiry contracts for one product root so we can pick a real SecurityID (and its market
// segment) to trade. Offline; reads the file only.
//
//   SecDefTests <secdef.dat> [root = ES]

#include "SecDefFile.hpp"

#include <algorithm>
#include <iostream>
#include <string>
#include <vector>

int main(int argc, char** argv)
{
	if (argc < 2)
	{
		std::cerr << "usage: SecDefTests <secdef.dat> [root=ES]\n";
		return 2;
	}
	const std::string root = (argc > 2) ? argv[2] : "ES";

	try
	{
		// Step 1: Load and report the totals.
		SecDef::SecDefFile file = SecDef::SecDefFile::Load(argv[1]);
		std::cout << "Loaded " << file.FutureCount() << " futures and " << file.SpreadCount()
		          << " one-to-one calendar spreads.\n\n";

		// Step 2: Collect this root's futures and sort them by expiry (nearest first).
		std::vector<const SecDef::SecDef*> futures;
		for (const SecDef::SecDef& instrument : file.Instruments())
		{
			const Data::InstrumentHeader& header = instrument.InstrumentHeader128.AsInstrumentHeader();
			if (header.InstrumentType == Data::InstrumentType::Future && header.Root.ToString() == root)
				futures.push_back(&instrument);
		}
		std::sort(futures.begin(), futures.end(), [](const SecDef::SecDef* a, const SecDef::SecDef* b)
		{
			return a->InstrumentHeader128.AsFuture().MaturityDate.NanosSinceEpoch < b->InstrumentHeader128.AsFuture().MaturityDate.NanosSinceEpoch;
		});

		// Step 3: Show the front few, with the ids and price scale an order needs.
		std::cout << root << ": " << futures.size() << " futures. Nearest expiries:\n";
		for (size_t i = 0; i < futures.size() && i < 6; ++i)
		{
			const SecDef::SecDef& f = *futures[i];
			const Data::FutureHeader& fh = f.InstrumentHeader128.AsFuture();
			std::cout << "  SecurityID=" << f.SecurityID()
			          << "  segment=" << f.MarketSegmentID
			          << "  expiry=" << fh.MaturityDate.ToDateString()
			          << "  tick=" << fh.InstrumentHeader.TickSize
			          << "  mult=" << fh.Multiplier
			          << "  band=[" << f.LowLimitPrice << ", " << f.HighLimitPrice << "]"
			          << "  ref=" << f.ReferencePrice << "\n";
		}

		// Step 4: Show one calendar spread on this root, with its two legs.
		for (const SecDef::SecDef& instrument : file.Instruments())
		{
			const Data::InstrumentHeader& header = instrument.InstrumentHeader128.AsInstrumentHeader();
			if (header.InstrumentType == Data::InstrumentType::Spread && header.Root.ToString() == root)
			{
				const Data::LeggedHeader& legged = instrument.InstrumentHeader128.AsLegged();
				std::cout << "\nexample " << root << " calendar spread: SecurityID=" << instrument.SecurityID()
				          << "  segment=" << instrument.MarketSegmentID
				          << "  longLeg=" << instrument.LongLegSecurityID << " (" << instrument.LongMaturityDate.ToDateString() << ")"
				          << "  shortLeg=" << instrument.ShortLegSecurityID << " (" << instrument.ShortMaturityDate.ToDateString() << ")"
				          << "  legs=" << legged.LegCount << " [header " << legged.Leg0.InstrumentHeaderId << " x" << legged.Leg0.Weight << ", header " << legged.Leg1.InstrumentHeaderId << " x" << legged.Leg1.Weight << "]\n";
				break;
			}
		}

		return 0;
	}
	catch (const std::exception& error)
	{
		std::cerr << "error: " << error.what() << "\n";
		return 1;
	}
}
