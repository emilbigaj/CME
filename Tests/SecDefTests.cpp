// Checks the parse of the book window on a file written here, then loads a CME secdef file,
// reports how many futures and calendar spreads it holds, and lists the nearest-expiry contracts
// for one product root so we can pick a real SecurityID (and its market segment) to trade. When the
// week's product summary (Products.json) sits beside the file, the load prices from it and the ES and
// ZC futures must come out at 50 a point. Every future must carry its asset class (tag 462: ES Equity,
// ZC Agriculture) and every instrument an unbounded price band until the feed sends one. Offline; reads the files only.
//
//   SecDefTests <secdef.dat> [root = ES]

#include "SecDefFile.hpp"

#include <magic_enum.hpp>

#include <algorithm>
#include <filesystem>
#include <limits>
#include <map>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

// The book window: tag 264 repeats once per market-data feed type (tag 1022), and only the outright book's (GBX) is the window — the implied book's (GBI) is always two and must not shrink it, whichever order the file lists them in — while a line with no feed type keeps its lone value. Returns the failures.
static int CheckFeedTypeDepth()
{
	// Step 1: Four lines that differ only in their feed-type group, written beside the system's temporary files.
	const std::string common = "35=d\x01" "1180=318\x01" "1300=68\x01" "207=XCME\x01" "1151=NK\x01" "6937=NKD\x01" "167=FUT\x01" "200=202612\x01" "969=5.000000000\x01" "9787=1.000000000\x01" "1147=5.000000000\x01" "865=7\x01" "1145=20261210220000000000\x01";
	struct Case { const char* Symbol; int32_t SecurityId; const char* FeedTypes; int32_t ExpectedDepth; };
	const Case cases[] =
	{
		{"NKDZ6", 3173, "1141=1\x01" "1022=GBX\x01" "264=10\x01", 10},
		{"NKDH7", 3174, "1141=2\x01" "1022=GBX\x01" "264=10\x01" "1022=GBI\x01" "264=2\x01", 10},
		{"NKDM7", 3175, "1141=2\x01" "1022=GBI\x01" "264=2\x01" "1022=GBX\x01" "264=10\x01", 10},
		{"NKDU7", 3176, "264=7\x01", 7},
	};
	const std::filesystem::path path = std::filesystem::temp_directory_path() / "SecDefTests-feed-types.dat";
	{
		std::ofstream file(path);
		for (const Case& c : cases)
			file << common << "55=" << c.Symbol << "\x01" << "48=" << c.SecurityId << "\x01" << c.FeedTypes << "\n";
	}

	// Step 2: Load it as the server does and read each window back.
	SecDef::SecDefFile file = SecDef::SecDefFile::Load(path);
	std::filesystem::remove(path);
	int failures = 0;
	for (const Case& c : cases)
	{
		const SecDef::SecDef* instrument = file.GetBySecurityId(c.SecurityId);
		const bool held = instrument != nullptr && instrument->MarketDepth == c.ExpectedDepth;
		std::string feedTypes = c.FeedTypes;
		std::replace(feedTypes.begin(), feedTypes.end(), '\x01', ' ');
		std::cout << (held ? "  ok:   " : "  FAIL: ") << c.Symbol << " window " << (instrument != nullptr ? std::to_string(instrument->MarketDepth) : "missing") << ", expected " << c.ExpectedDepth << ", from: " << feedTypes << "\n";
		if (!held)
			++failures;
	}
	return failures;
}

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
		// Step 1: The parse of the book window, on a file written here.
		std::cout << "Book window from the feed-type group:\n";
		const int failures = CheckFeedTypeDepth();
		std::cout << (failures == 0 ? "ALL PASSED\n\n" : std::to_string(failures) + " FAILED\n\n");

		// Step 2: Load, priced from the week's product summary when one sits beside the file, and report the totals.
		const SecDef::Products products = SecDef::Products::Load(std::filesystem::path(argv[1]).parent_path() / "Products.json");
		SecDef::SecDefFile file = SecDef::SecDefFile::Load(argv[1], products);
		std::cout << "Loaded " << file.FutureCount() << " futures and " << file.SpreadCount()
		          << " one-to-one calendar spreads; " << (products.IsEmpty() ? "no product summary beside it" : std::to_string(file.UnpricedFutureCount()) + " futures unpriced by the product summary") << ".\n\n";
		int pricingFailures = 0;
		for (const char* pricedRoot : {"ES", "ZC"})
		{
			if (products.IsEmpty())
				break;
			bool priced = true;
			for (const SecDef::SecDef& instrument : file.Instruments())
			{
				const Data::InstrumentDefinition& definition = instrument.InstrumentHeader.Definition;
				if (definition.Root.ToString() == pricedRoot)
					priced &= definition.PointValue == 50.0;
			}
			std::cout << (priced ? "  ok:   " : "  FAIL: ") << "every " << pricedRoot << " instrument priced at 50 a point\n";
			pricingFailures += priced ? 0 : 1;
		}

		// Step 2b: Every future's asset class (none unknown, ES Equity, ZC Agriculture), every band unbounded until the feed sends one, and every product group whole (five-character single-stock groups such as STSLA included).
		std::map<Data::AssetClass, int32_t> assetClassCounts;
		bool rootsClassed = true;
		bool bandsUnbounded = true;
		bool productGroupsWhole = true;
		for (const SecDef::SecDef& instrument : file.Instruments())
		{
			const Data::InstrumentHeader& header = instrument.InstrumentHeader;
			bandsUnbounded &= header.State.UpperTicksBound == std::numeric_limits<int32_t>::max() && header.State.LowerTicksBound == std::numeric_limits<int32_t>::min();
			productGroupsWhole &= header.Definition.ProductGroupRoot.ToString() == instrument.SecurityGroup;
			if (header.Definition.InstrumentType != Data::InstrumentType::Future)
				continue;
			const Data::AssetClass assetClass = instrument.InstrumentHeader.AsFuture().Future.AssetClass;
			++assetClassCounts[assetClass];
			const std::string futureRoot = header.Definition.Root.ToString();
			rootsClassed &= futureRoot != "ES" || assetClass == Data::AssetClass::Equity;
			rootsClassed &= futureRoot != "ZC" || assetClass == Data::AssetClass::Agriculture;
		}
		std::cout << "  asset classes:";
		for (const auto& [assetClass, count] : assetClassCounts)
			std::cout << " " << magic_enum::enum_name(assetClass) << " " << count;
		std::cout << "\n";
		const bool noneUnknown = !assetClassCounts.contains(Data::AssetClass::Unknown);
		std::cout << (noneUnknown ? "  ok:   " : "  FAIL: ") << "every future carries an asset class\n";
		std::cout << (rootsClassed ? "  ok:   " : "  FAIL: ") << "ES futures are Equity, ZC Agriculture\n";
		std::cout << (bandsUnbounded ? "  ok:   " : "  FAIL: ") << "every instrument starts with no price band\n";
		std::cout << (productGroupsWhole ? "  ok:   " : "  FAIL: ") << "every instrument's product group is CME's tag 1151, untrimmed\n";
		const int classFailures = (noneUnknown ? 0 : 1) + (rootsClassed ? 0 : 1) + (bandsUnbounded ? 0 : 1) + (productGroupsWhole ? 0 : 1);

		// Step 3: Collect this root's futures and sort them by expiry (nearest first).
		std::vector<const SecDef::SecDef*> futures;
		for (const SecDef::SecDef& instrument : file.Instruments())
		{
			const Data::InstrumentDefinition& header = instrument.InstrumentHeader.Definition;
			if (header.InstrumentType == Data::InstrumentType::Future && header.Root.ToString() == root)
				futures.push_back(&instrument);
		}
		std::sort(futures.begin(), futures.end(), [](const SecDef::SecDef* a, const SecDef::SecDef* b)
		{
			return a->Maturity() < b->Maturity();
		});

		// Step 4: Show the front few, with the ids and price scale an order needs.
		std::cout << root << ": " << futures.size() << " futures. Nearest expiries:\n";
		for (size_t i = 0; i < futures.size() && i < 6; ++i)
		{
			const SecDef::SecDef& f = *futures[i];
			const Data::FutureHeader& fh = f.InstrumentHeader.AsFuture();
			std::cout << "  SecurityID=" << f.SecurityID()
			          << "  segment=" << f.MarketSegmentID
			          << "  contract=" << fh.Future.Contract.ToString() << "  lastTrade=" << fh.Future.LastTradeTimestamp.ToDateString()
			          << "  tick=" << fh.State.TickSize
			          << "  mult=" << fh.Definition.Multiplier << "  pointValue=" << fh.Definition.PointValue
			          << "  band=[" << f.LowLimitPrice << ", " << f.HighLimitPrice << "]"
			          << "  ref=" << f.ReferencePrice << "\n";
		}

		// Step 5: Show one calendar spread on this root, with its two legs.
		for (const SecDef::SecDef& instrument : file.Instruments())
		{
			const Data::InstrumentDefinition& header = instrument.InstrumentHeader.Definition;
			if (header.InstrumentType == Data::InstrumentType::Spread && header.Root.ToString() == root)
			{
				const Data::LeggedHeader& legged = instrument.InstrumentHeader.AsLegged();
				std::cout << "\nexample " << root << " calendar spread: SecurityID=" << instrument.SecurityID()
				          << "  segment=" << instrument.MarketSegmentID
				          << "  longLeg=" << instrument.LongLegSecurityID << " (" << instrument.LongMaturityDate.ToDateString() << ")"
				          << "  shortLeg=" << instrument.ShortLegSecurityID << " (" << instrument.ShortMaturityDate.ToDateString() << ")"
				          << "  legs=" << legged.LegCount << " [header " << legged.Leg0.InstrumentHeaderId << " x" << legged.Leg0.Weight << ", header " << legged.Leg1.InstrumentHeaderId << " x" << legged.Leg1.Weight << "]\n";
				break;
			}
		}

		return failures + pricingFailures + classFailures == 0 ? 0 : 1;
	}
	catch (const std::exception& error)
	{
		std::cerr << "error: " << error.what() << "\n";
		return 1;
	}
}
