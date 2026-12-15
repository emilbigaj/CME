#pragma once

// Loads the CME security-definition ("secdef") flat file and turns each tradeable instrument into
// the HFT library's own instrument header, ready to commit to the trading server's catalog. We keep
// only the two kinds the strategy trades: outright futures and the one-to-one calendar spreads built
// from two of them; options and exotic multi-leg strategies are skipped.
//
// Each line is a list of tag=value fields split on the start-of-heading byte (0x01), read once at
// start-up (a cold path), so clarity beats speed. Futures are built as read; a spread is resolved
// afterwards from its two already-parsed leg futures, so its header can carry each leg's expiry. The
// header's definition carries the SecurityID (as ExchangeInstrumentId); each record keeps beside it
// the CME values the order and market-data paths need that the header does not: MarketSegmentID
// (which order gateway), Channel (which market-data feed) and the book window. What a price move is
// worth and how a product settles are not in the file at all: they come from the week's product
// summary (Products.json), and a product it cannot price is stamped 0, which the server refuses to trade.

#include "Instrument.hpp"   // Data::InstrumentHeader256 / FutureHeader / LeggedHeader
#include "Products.hpp"     // SecDef::Products
#include "String.hpp"       // Tools::String8
#include "Timestamp.hpp"    // Tools::Timestamp

#include <magic_enum.hpp>

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace SecDef
{

// One instrument from the file: the HFT header the server will commit, plus the exchange ids the
// header itself does not carry (routing and market-data identity); a spread also keeps its two leg
// SecurityIDs so the legs can be resolved to allocated instruments later.
struct SecDef
{
	Data::InstrumentHeader256 InstrumentHeader256;   // the Future or Spread variant, ready for the catalog (carries the exchange SecurityID as ExchangeInstrumentId)
	int32_t MarketSegmentID = 0;        // CME tag 1300 — which order-entry gateway to route to
	int32_t Channel = 0;                // CME tag 1180 — the market-data channel it publishes on
	int32_t MarketDepth = 10;           // CME tag 264 — how many book levels the venue publishes (its MBP window)
	std::string SecurityGroup;          // CME tag 1151 — the group a session-wide trading-status message names
	std::string Currency;               // CME tag 15 — what the contract pays in, as CME writes it
	bool IsCurrencyKnown = true;        // the header's Currency is CME's: false when the library's Currency enum has no such currency, and the header then reads USD
	int32_t LongLegSecurityID = 0;      // spread only: the buy leg's SecurityID
	int32_t ShortLegSecurityID = 0;     // spread only: the sell leg's SecurityID
	int32_t FirstLegSecurityID = 0;     // spread only: the leg CME lists first, which the catalog names first
	Tools::Timestamp LongMaturityDate{};    // spread only: the buy leg's last trade (the catalog header names its legs by id, not date)
	Tools::Timestamp ShortMaturityDate{};   // spread only: the sell leg's last trade

	// Today's price band (conventional prices); an order outside [Low, High] is rejected, the reference the prior settlement.
	double LowLimitPrice = 0.0;         // tag 1148 — lowest valid order price today
	double HighLimitPrice = 0.0;        // tag 1149 — highest valid order price today
	double ReferencePrice = 0.0;        // tag 1150 — prior settlement price

	// The exchange SecurityID and price scale live on the catalog header; read them straight from it so nothing is stored twice.
	int32_t SecurityID() const { return InstrumentHeader256.AsInstrumentHeader().Definition.ExchangeInstrumentId; }   // CME tag 48 — names the instrument on every order
	double TickSize() const { return InstrumentHeader256.AsInstrumentHeader().TickSize; }                             // conventional (display) tick
	double DisplayFactor() const { return InstrumentHeader256.AsInstrumentHeader().Definition.DisplayFactor; }        // CME tag 9787 — Globex wire price x this = conventional price

	// The expiry this instrument is filed under: a future's last trade, a spread's nearer leg's.
	Tools::Timestamp Maturity() const
	{
		if (InstrumentHeader256.Base.Definition.InstrumentType != Data::InstrumentType::Spread)
			return InstrumentHeader256.AsFuture().Future.LastTradeTimestamp;
		return LongMaturityDate < ShortMaturityDate ? LongMaturityDate : ShortMaturityDate;
	}
};

class SecDefFile
{
	std::vector<SecDef> _instruments;
	std::unordered_map<int32_t, size_t> _bySecurityId;    // SecurityID -> index into _instruments
	std::unordered_map<std::string, int32_t> _bySymbol;   // exchange symbol -> SecurityID
	size_t _futureCount = 0;
	size_t _spreadCount = 0;
	size_t _unpricedFutureCount = 0;   // futures the product summary could not price (PointValue 0): listed, never tradeable

public:
	// Read and parse the whole file, pricing each product from the week's summary (empty: nothing priced). Throws if it cannot be opened.
	static SecDefFile Load(const std::filesystem::path& filePath, const Products& products = Products{})
	{
		// Step 1: Open the file.
		std::ifstream stream(filePath);
		if (!stream.is_open())
			throw std::runtime_error("SecDefFile::Load: cannot open " + filePath.string());

		SecDefFile file;

		// Step 2: First pass — build every future now; set spread lines aside (they need their legs' expiries).
		std::vector<SecDef> pendingSpreads;
		std::string line;
		while (std::getline(stream, line))
		{
			std::optional<Parsed> parsed = ParseLine(line);
			if (!parsed)
				continue;
			const Product* product = products.Get(parsed->Exchange, parsed->Root);
			if (parsed->Kind == InstrumentKind::Future)
				file.AddInstrument(BuildFuture(*parsed, product), parsed->Symbol);
			else
				pendingSpreads.push_back(BuildSpreadShell(*parsed, product));
		}

		// Step 3: Second pass — resolve each spread's legs against the futures, then add it.
		for (SecDef& spread : pendingSpreads)
			file.ResolveAndAddSpread(spread);

		// Step 4: Put the universe in catalog order. CME files by SecurityID alone, which is the order it
		// happened to list contracts in over the years, so a product's months arrive scattered through a
		// million lines. This is the one moment the whole universe is in hand, and the order fixed here is
		// the order the catalog carries: instrument header ids come from walking this vector.
		std::sort(file._instruments.begin(), file._instruments.end(), IsBefore);

		// Step 5: The SecurityID index holds positions, so rebuild it now the positions are final.
		file._bySecurityId.clear();
		for (size_t index = 0; index < file._instruments.size(); ++index)
			file._bySecurityId[file._instruments[index].SecurityID()] = index;

		// Step 6: A spread's catalog header names its legs by those positions, so link them last.
		for (SecDef& instrument : file._instruments)
			if (instrument.InstrumentHeader256.Base.Definition.InstrumentType == Data::InstrumentType::Spread)
				file.LinkSpreadLegs(instrument);

		return file;
	}

	// Catalog order: exchange, then product root, then expiry, with the exchange's own id settling ties
	// so the order is total and one file always yields one catalog.
	static bool IsBefore(const SecDef& left, const SecDef& right)
	{
		const Data::InstrumentDefinition& leftHeader = left.InstrumentHeader256.AsInstrumentHeader().Definition;
		const Data::InstrumentDefinition& rightHeader = right.InstrumentHeader256.AsInstrumentHeader().Definition;
		if (leftHeader.Exchange != rightHeader.Exchange)
			return leftHeader.Exchange < rightHeader.Exchange;
		if (leftHeader.Root != rightHeader.Root)
			return leftHeader.Root < rightHeader.Root;
		if (left.Maturity() != right.Maturity())
			return left.Maturity() < right.Maturity();
		return left.SecurityID() < right.SecurityID();
	}

	const std::vector<SecDef>& Instruments() const { return _instruments; }
	size_t FutureCount() const { return _futureCount; }
	size_t SpreadCount() const { return _spreadCount; }
	size_t UnpricedFutureCount() const { return _unpricedFutureCount; }

	// Find an instrument by its exchange SecurityID, or null if we did not load it.
	const SecDef* GetBySecurityId(int32_t securityId) const
	{
		auto it = _bySecurityId.find(securityId);
		return it == _bySecurityId.end() ? nullptr : &_instruments[it->second];
	}

	// Find an instrument by its exchange symbol (e.g. "ESZ5"), or null if not present.
	const SecDef* GetBySymbol(const std::string& symbol) const
	{
		auto it = _bySymbol.find(symbol);
		return it == _bySymbol.end() ? nullptr : GetBySecurityId(it->second);
	}

private:
	enum class InstrumentKind { Future, Spread };

	// One leg of a spread as read from the file.
	struct ParsedLeg
	{
		int32_t SecurityID = 0;
		int32_t Side = 0;      // 1 buy, 2 sell
		int32_t Ratio = 0;
	};

	// The raw fields we pull off one line, before deciding what to build from them.
	struct Parsed
	{
		InstrumentKind Kind = InstrumentKind::Future;
		int32_t SecurityID = 0;
		int32_t MarketSegmentID = 0;
		int32_t Channel = 0;
		int32_t MarketDepth = 10;
		std::string Symbol;
		std::string Exchange;
		std::string Root;
		std::string SecurityGroup;
		std::string Currency;
		std::string MaturityMonthYear;    // tag 200: the contract's period, yyyyMM, yyyyMMdd or yyyyMMwN
		int32_t UnderlyingProduct = 0;    // tag 462: the asset class, as the library's AssetClass numbers it
		double MinPriceIncrement = 0.0;   // tag 969, in the instrument's raw price units
		double DisplayFactor = 1.0;       // tag 9787, raw price x this = conventional (display) price
		double Multiplier = 0.0;
		double LowLimitRaw = 0.0;         // tag 1148, raw
		double HighLimitRaw = 0.0;        // tag 1149, raw
		double ReferenceRaw = 0.0;        // tag 1150, raw
		Tools::Timestamp Maturity{};
		std::vector<ParsedLeg> Legs;
	};

	// Parse one line into its fields; nothing for the kinds we do not trade (options, non-calendar strategies).
	static std::optional<Parsed> ParseLine(const std::string& line)
	{
		// Step 1: Walk the tag=value fields, splitting on the start-of-heading byte.
		Parsed p;
		std::string securityType, subType, maturity;
		int32_t currentEventType = 0;
		std::string currentFeedType;
		const char* at = line.data();
		const char* end = at + line.size();
		while (at < end)
		{
			const char* fieldEnd = at;
			while (fieldEnd < end && *fieldEnd != '\x01')
				++fieldEnd;
			const char* eq = at;
			while (eq < fieldEnd && *eq != '=')
				++eq;
			if (eq < fieldEnd)
			{
				const int32_t tag = static_cast<int32_t>(ParseInt(std::string_view(at, static_cast<size_t>(eq - at))));
				const std::string_view value(eq + 1, static_cast<size_t>(fieldEnd - eq - 1));
				ApplyField(p, tag, value, securityType, subType, maturity, currentEventType, currentFeedType);
			}
			at = fieldEnd + 1;
		}

		// Step 2: Keep only futures and one-to-one calendar spreads.
		if (securityType != "FUT")
			return std::nullopt;   // options and the like
		if (p.Legs.empty())
		{
			p.Kind = InstrumentKind::Future;
		}
		else
		{
			if (!IsOneToOneCalendar(p.Legs))
				return std::nullopt;   // butterfly, strip, and other multi-leg strategies
			p.Kind = InstrumentKind::Spread;
		}

		// Step 3: The header's symbology needs an exchange and a root; drop anything missing them.
		if (p.Exchange.empty() || p.Root.empty())
			return std::nullopt;

		// Step 4: Fall back to the contract month for the expiry if no expiration event was given.
		p.MaturityMonthYear = maturity;
		if (p.Maturity.NanosSinceEpoch == 0 && maturity.size() >= 6)
			p.Maturity = Tools::Timestamp(static_cast<int32_t>(ParseInt(std::string_view(maturity).substr(0, 4))), static_cast<int32_t>(ParseInt(std::string_view(maturity).substr(4, 2))), 1);
		return p;
	}

	// Copy one field into the parse state, keyed by its tag.
	static void ApplyField(Parsed& p, int32_t tag, std::string_view value, std::string& securityType, std::string& subType, std::string& maturity, int32_t& currentEventType, std::string& currentFeedType)
	{
		switch (tag)
		{
			case 48:   p.SecurityID = static_cast<int32_t>(ParseInt(value)); break;      // SecurityID
			case 1300: p.MarketSegmentID = static_cast<int32_t>(ParseInt(value)); break; // MarketSegmentID
			case 1180: p.Channel = static_cast<int32_t>(ParseInt(value)); break;         // ApplID (channel)
			case 1022: currentFeedType.assign(value); break;                             // MDFeedType: which book the group's tags that follow describe (GBX the outright book, GBI the implied book)
			case 264:  if (currentFeedType.empty() || currentFeedType == "GBX") p.MarketDepth = static_cast<int32_t>(ParseInt(value)); break;   // MarketDepth (the book window): one per feed type, and only the outright book's is ours — the implied book's is always two, and taking the last would shrink the window to it
			case 55:   p.Symbol.assign(value); break;                                    // Symbol
			case 207:  p.Exchange.assign(value); break;                                  // SecurityExchange
			case 6937: p.Root.assign(value); break;                                      // Asset (root)
			case 1151: p.SecurityGroup.assign(value); break;                             // SecurityGroup
			case 15:   p.Currency.assign(value); break;                                  // Currency
			case 167:  securityType.assign(value); break;                                // SecurityType
			case 762:  subType.assign(value); break;                                     // SecuritySubType
			case 200:  maturity.assign(value); break;                                    // MaturityMonthYear
			case 969:  p.MinPriceIncrement = ParseDouble(value); break;                  // MinPriceIncrement (raw)
			case 9787: p.DisplayFactor = ParseDouble(value); break;                      // DisplayFactor (raw->display)
			case 1147: p.Multiplier = ParseDouble(value); break;                         // UnitOfMeasureQty
			case 462:  p.UnderlyingProduct = static_cast<int32_t>(ParseInt(value)); break;   // UnderlyingProduct (asset class)
			case 1148: p.LowLimitRaw = ParseDouble(value); break;                        // LowLimitPrice (raw)
			case 1149: p.HighLimitRaw = ParseDouble(value); break;                       // HighLimitPrice (raw)
			case 1150: p.ReferenceRaw = ParseDouble(value); break;                       // TradingReferencePrice (raw)
			case 865:  currentEventType = static_cast<int32_t>(ParseInt(value)); break;  // EventType
			case 1145: if (currentEventType == 7) p.Maturity = ParseEventTime(value); break;  // EventTime -> expiry
			case 602:  p.Legs.push_back(ParsedLeg{static_cast<int32_t>(ParseInt(value)), 0, 0}); break;  // LegSecurityID
			case 624:  if (!p.Legs.empty()) p.Legs.back().Side = static_cast<int32_t>(ParseInt(value)); break;   // LegSide
			case 623:  if (!p.Legs.empty()) p.Legs.back().Ratio = static_cast<int32_t>(ParseInt(value)); break;  // LegRatioQty
			default:   break;
		}
	}

	// A one-to-one calendar spread is exactly two legs, each ratio one, one bought and one sold.
	static bool IsOneToOneCalendar(const std::vector<ParsedLeg>& legs)
	{
		if (legs.size() != 2)
			return false;
		if (legs[0].Ratio != 1 || legs[1].Ratio != 1)
			return false;
		return (legs[0].Side == 1 && legs[1].Side == 2) || (legs[0].Side == 2 && legs[1].Side == 1);
	}

	// Fill the shared part of an instrument header: the catalog's definition (identity, venue, value, price scale) and the run-time grid.
	static void FillCommon(Data::InstrumentHeader& header, const Parsed& p, Data::InstrumentType type, const Product* product)
	{
		header = Data::InstrumentHeader{};   // the header's own defaults, never the zeroed row's (a zeroed band reads as 0/0, not none), as every producer starts a row
		Data::InstrumentDefinition& definition = header.Definition;
		definition.InstrumentType = type;
		// CME tag 15, as the library's Currency names it; one it does not name stays USD here and is marked unknown on the record, so the server keeps it out of trading rather than value it in dollars.
		definition.Currency = magic_enum::enum_cast<Data::Currency>(p.Currency).value_or(Data::Currency::USD);
		definition.TickRuleType = Data::TickRuleType::None;   // no future or calendar spread carries CME's variable tick rule (tag 6350)
		definition.Exchange = Tools::String8(p.Exchange);
		definition.Root = Tools::String8(p.Root);
		// CME tag 1151 — the product group CME counts message efficiency under (MNQ shares NQ's, MES has its own MS); the few longer than the field's four characters (single-stock futures such as STSLA) are trimmed to four.
		definition.ProductGroupRoot = Tools::String4(p.SecurityGroup.substr(0, Tools::String4::Capacity));
		definition.ExchangeInstrumentId = p.SecurityID;   // CME tag 48 — the exchange SecurityID
		definition.PointValue = product != nullptr ? product->PointValue : 0.0;   // the summary's, 0 when it could not price the product (refused at allocation)
		// CME tag 1147 — one contract in its unit, 1 when absent; a spread's is 1, since its fills post to its legs (as the C# catalog builds both)
		definition.Multiplier = type == Data::InstrumentType::Spread || p.Multiplier <= 0.0 ? 1.0 : p.Multiplier;
		definition.DisplayFactor = p.DisplayFactor;       // CME tag 9787 — Globex wire price x this = conventional price
		header.CoreGroupId = 255;                 // assigned per server segment map at commit time
		header.InstrumentHeaderId = -1;           // assigned when committed to the server catalog
		header.InstrumentId = -1;                 // assigned when a client allocates it
		// Conventional (display) tick = raw increment x display factor (E-mini S&P 500: 25 x 0.01 = 0.25 index points).
		header.SetTickSize(p.MinPriceIncrement * p.DisplayFactor);
		// Trading status starts Unknown and the price band unbounded (the defaults); the live feed sets both.
	}

	// Copy the routing ids and today's price band (scaled to conventional prices) onto a record; the exchange id and price scale are set on the header itself.
	static void FillLoadedIds(SecDef& secDef, const Parsed& p)
	{
		secDef.MarketSegmentID = p.MarketSegmentID;
		secDef.Channel = p.Channel;
		secDef.MarketDepth = p.MarketDepth;
		secDef.SecurityGroup = p.SecurityGroup;
		secDef.Currency = p.Currency;
		secDef.IsCurrencyKnown = magic_enum::enum_cast<Data::Currency>(p.Currency).has_value();
		secDef.LowLimitPrice = p.LowLimitRaw * p.DisplayFactor;
		secDef.HighLimitPrice = p.HighLimitRaw * p.DisplayFactor;
		secDef.ReferencePrice = p.ReferenceRaw * p.DisplayFactor;
	}

	// Build a future header from a parsed line.
	static SecDef BuildFuture(const Parsed& p, const Product* product)
	{
		SecDef secDef;
		FillLoadedIds(secDef, p);

		// The shared header first: the overlay accessors are guarded by the type it stamps.
		FillCommon(secDef.InstrumentHeader256.Base, p, Data::InstrumentType::Future, product);
		Data::FutureDefinition& future = secDef.InstrumentHeader256.AsFuture().Future;
		future.LastTradeTimestamp = p.Maturity;
		future.FirstPositionTimestamp = Tools::Timestamp::MinValue;   // the security definitions carry no first-intention day
		future.Contract = ParseContractPeriod(p.MaturityMonthYear);
		future.SettlementType = SettlementTypeOf(product);
		future.AssetClass = magic_enum::enum_cast<Data::AssetClass>(static_cast<uint8_t>(p.UnderlyingProduct)).value_or(Data::AssetClass::Unknown);   // CME tag 462, numbered as the library numbers it
		return secDef;
	}

	// Build the parts of a spread header known from its own line; its legs are resolved and linked later.
	static SecDef BuildSpreadShell(const Parsed& p, const Product* product)
	{
		SecDef secDef;
		FillLoadedIds(secDef, p);
		secDef.LongLegSecurityID = p.Legs[0].Side == 1 ? p.Legs[0].SecurityID : p.Legs[1].SecurityID;
		secDef.ShortLegSecurityID = p.Legs[0].Side == 2 ? p.Legs[0].SecurityID : p.Legs[1].SecurityID;
		secDef.FirstLegSecurityID = p.Legs[0].SecurityID;

		FillCommon(secDef.InstrumentHeader256.Base, p, Data::InstrumentType::Spread, product);
		secDef.InstrumentHeader256.AsLegged().LegCount = 0;   // the legs are linked once catalog positions are fixed
		return secDef;
	}

	// The contract's period from CME tag 200: yyyyMMdd a day (a daily or weekly future is named by its day), anything else its month;
	// empty when the tag is missing or malformed. The week form is an option's only, as the C# catalog names futures.
	static Data::ContractPeriod ParseContractPeriod(std::string_view maturityMonthYear)
	{
		if (maturityMonthYear.size() < 6)
			return Data::ContractPeriod();
		const int16_t year = static_cast<int16_t>(ParseInt(maturityMonthYear.substr(0, 4)));
		const uint8_t month = static_cast<uint8_t>(ParseInt(maturityMonthYear.substr(4, 2)));
		if (maturityMonthYear.size() == 8 && std::all_of(maturityMonthYear.begin(), maturityMonthYear.end(), [](char c) { return c >= '0' && c <= '9'; }))
			return Data::ContractPeriod(Data::PeriodType::Day, year, month, static_cast<uint8_t>(ParseInt(maturityMonthYear.substr(6, 2))));
		return Data::ContractPeriod(Data::PeriodType::Month, year, month);
	}

	// How the product settles, from the Reference Data API's settlement method in the product summary.
	static Data::SettlementType SettlementTypeOf(const Product* product)
	{
		if (product == nullptr || !product->SettleMethod)
			return Data::SettlementType::Unknown;
		if (*product->SettleMethod == "Financially Settled")
			return Data::SettlementType::Cash;
		if (*product->SettleMethod == "Deliverable")
			return Data::SettlementType::Physical;
		return Data::SettlementType::Unknown;
	}

	// Add a built instrument and index it by SecurityID and symbol.
	void AddInstrument(SecDef secDef, const std::string& symbol)
	{
		const int32_t securityId = secDef.SecurityID();
		const size_t index = _instruments.size();
		if (secDef.InstrumentHeader256.Base.Definition.InstrumentType == Data::InstrumentType::Future)
		{
			++_futureCount;
			_unpricedFutureCount += secDef.InstrumentHeader256.Base.Definition.PointValue > 0 ? 0 : 1;
		}
		else
			++_spreadCount;
		_instruments.push_back(std::move(secDef));
		_bySecurityId.emplace(securityId, index);
		if (!symbol.empty())
			_bySymbol.emplace(symbol, securityId);
	}

	// Fill a spread's leg expiries from the already-loaded leg futures, then add it; dropped if either leg is missing.
	void ResolveAndAddSpread(SecDef& spread)
	{
		const SecDef* longLeg = GetBySecurityId(spread.LongLegSecurityID);
		const SecDef* shortLeg = GetBySecurityId(spread.ShortLegSecurityID);
		if (longLeg == nullptr || shortLeg == nullptr)
			return;

		spread.LongMaturityDate = longLeg->InstrumentHeader256.AsFuture().Future.LastTradeTimestamp;
		spread.ShortMaturityDate = shortLeg->InstrumentHeader256.AsFuture().Future.LastTradeTimestamp;
		AddInstrument(std::move(spread), "");   // spread symbols carry punctuation; look up by SecurityID
	}

	// Point a spread's catalog header at its legs' catalog positions, in CME's own leg order, the bought leg weighted +1 and the sold leg -1 (as the C# catalog builds it).
	void LinkSpreadLegs(SecDef& spread) const
	{
		Data::LeggedHeader& legged = spread.InstrumentHeader256.AsLegged();
		legged.LegCount = 2;
		legged.Leg0 = LegHeaderOf(spread.FirstLegSecurityID, spread);
		legged.Leg1 = LegHeaderOf(spread.FirstLegSecurityID == spread.LongLegSecurityID ? spread.ShortLegSecurityID : spread.LongLegSecurityID, spread);
	}

	// One leg as the catalog names it: its row, and +1 bought or -1 sold.
	Data::LegHeader LegHeaderOf(int32_t legSecurityId, const SecDef& spread) const
	{
		return Data::LegHeader{static_cast<int32_t>(_bySecurityId.at(legSecurityId)), legSecurityId == spread.LongLegSecurityID ? 1 : -1};
	}

	// ---- small parse helpers ----

	static int64_t ParseInt(std::string_view s)
	{
		int64_t value = 0;
		std::from_chars(s.data(), s.data() + s.size(), value);
		return value;
	}

	static double ParseDouble(std::string_view s)
	{
		double value = 0.0;
		std::from_chars(s.data(), s.data() + s.size(), value);
		return value;
	}

	// Turn a CME event timestamp ("YYYYMMDDHHMMSS...") into a Timestamp; only the parts present are used.
	static Tools::Timestamp ParseEventTime(std::string_view s)
	{
		if (s.size() < 8)
			return Tools::Timestamp{};
		auto part = [&](size_t offset, size_t length) -> int32_t
		{
			return static_cast<int32_t>(ParseInt(s.substr(offset, length)));
		};
		const int32_t year = part(0, 4), month = part(4, 2), day = part(6, 2);
		const int32_t hour = s.size() >= 10 ? part(8, 2) : 0;
		const int32_t minute = s.size() >= 12 ? part(10, 2) : 0;
		const int32_t second = s.size() >= 14 ? part(12, 2) : 0;
		return Tools::Timestamp(year, month, day, hour, minute, second);
	}
};

} // namespace SecDef
