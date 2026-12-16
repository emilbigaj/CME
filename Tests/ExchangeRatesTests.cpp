// The start-up exchange-rate step, live against the download source, into one environment's server
// directory (default New Release, which runs no server alongside production's): every currency the
// week's instruments pay in gets a rate file whose last line parses as the library's ExchangeRate with a rate
// above zero, and a second run the same day adds no line. Then the secdef's currencies as the header
// builder stamps them: NIY in yen, NKD in dollars, a sterling and a Swiss franc contract in their own currencies.
//
//   ExchangeRatesTests [environment=NewRelease] [secdef.dat]

#include "CmeServerConfig.hpp"
#include "SecDefFile.hpp"

#include <fstream>
#include <iostream>
#include <map>
#include <string>

namespace
{

int g_failures = 0;

// Report one condition; a false one fails the run.
void Check(const std::string& what, bool held)
{
	std::cout << (held ? "  ok:   " : "  FAIL: ") << what << "\n";
	if (!held)
		++g_failures;
}

// How many lines a file holds.
size_t LineCount(const std::filesystem::path& filePath)
{
	std::ifstream stream(filePath);
	size_t lines = 0;
	for (std::string line; std::getline(stream, line);)
		lines += line.empty() ? 0 : 1;
	return lines;
}

} // namespace

int main(int argc, char** argv)
{
	Tools::Clock::SetMode(Tools::ClockMode::Realtime);
	const ILink3::Environment environment = magic_enum::enum_cast<ILink3::Environment>(argc > 1 ? argv[1] : "NewRelease").value();
	const Server::CmeServerConfig config = Server::CmeServerConfig::Load(environment);

	// Step 1: Two runs of the start-up step over the week's instruments; the second must find nothing newer.
	const SecDef::SecDefFile secdef = SecDef::SecDefFile::Load(argc > 2 ? argv[2] : config.GetSecDefFilePath());
	Server::StageExchangeRates(config, secdef);
	std::map<Data::Currency, size_t> linesAfterFirst;
	for (const Data::Currency currency : Server::GetExchangeRateCurrencies(secdef))
		linesAfterFirst[currency] = LineCount(Provider::Context::GetExchangeRateFilePath(config.GetServerDirectoryPath(), currency));
	Check(std::to_string(linesAfterFirst.size()) + " currencies the instruments pay in, none of them the library's crypto or calendar-only ones", !linesAfterFirst.empty() && !linesAfterFirst.contains(Data::Currency::USDT) && !linesAfterFirst.contains(Data::Currency::All));
	Server::StageExchangeRates(config, secdef);

	// Step 2: Every paid currency on file, its last line the library's own, its rate positive, and no second line today.
	std::cout << "\nRate files under " << (config.GetServerDirectoryPath() / "ExchangeRates").string() << ":\n";
	for (const auto& [currency, lines] : linesAfterFirst)
	{
		const std::filesystem::path filePath = Provider::Context::GetExchangeRateFilePath(config.GetServerDirectoryPath(), currency);
		const std::optional<std::string> lastLine = Tools::ReadLastLine(filePath.string());
		const Data::ExchangeRate exchangeRate = lastLine ? Tools::Json::Deserialize<Data::ExchangeRate>(*lastLine) : Data::ExchangeRate{};
		Check(std::string(magic_enum::enum_name(currency)) + ": " + (lastLine ? *lastLine : std::string("no file")), lastLine && exchangeRate.Currency == currency && exchangeRate.UsdRate > 0);
		Check(std::string(magic_enum::enum_name(currency)) + ": the second run added no line (" + std::to_string(LineCount(filePath)) + " lines)", LineCount(filePath) == lines);
	}

	// Step 3: The secdef's currencies as the header builder stamps them.
	std::cout << "\nCurrencies stamped from the security definitions:\n";
	const auto currencyOf = [&secdef](const std::string& symbol) { const SecDef::SecDef* instrument = secdef.GetBySymbol(symbol); return instrument; };
	for (const auto& [symbol, expected, known] : {std::tuple{std::string("NIYH7"), Data::Currency::JPY, true}, std::tuple{std::string("NKDH7"), Data::Currency::USD, true}, std::tuple{std::string("RPH7"), Data::Currency::GBP, true}, std::tuple{std::string("RFH7"), Data::Currency::CHF, true}})
	{
		const SecDef::SecDef* instrument = currencyOf(symbol);
		Check(symbol + " " + (instrument ? instrument->Currency : std::string("missing")) + (known ? "" : " is marked unknown"), instrument != nullptr && instrument->InstrumentHeader.Definition.Currency == expected && instrument->IsCurrencyKnown == known);
	}

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
