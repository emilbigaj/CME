#pragma once

// The CME server's per-environment settings: which environment it trades, its shared-memory name,
// the interface market data arrives on, and which transport each side uses.
//
// The files it loads are not settings. Every environment stages the same four under one directory —
// order-entry credentials, the instrument universe, the market-data channel map, and the machine's
// market-segment layout — so naming the environment names all of them. They are derived here rather
// than written out, which is what stops a settings file from pointing one environment's server at
// another's credentials. There is one settings file per environment, itself at the same place:
// /mnt/S/CME/<Environment>/Config/CmeServer.json.

#include "ILink3Config.hpp"          // ILink3::Environment, ILink3::GetEnvironmentDirectoryPath
#include "MarketSegmentAllocation.hpp"   // which segments this machine runs, and in which core groups
#include "SecDefFile.hpp"                // the instrument universe the catalog is sized from
#include "Json.hpp"
#include "Server.hpp"                    // Provider::Server::DefaultServerHeader, Provider::ServerContext

#include <array>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <optional>
#include <utility>
#include <vector>

namespace Server
{

// The span of one CME trade date: from 17:00 America/Chicago on the calendar day before it to 17:00 on
// the day itself — the Globex trading day named by that date, daylight saving handled by the zone.
inline std::pair<Tools::Timestamp, Tools::Timestamp> CmeTradeDateWindow(Tools::Timestamp tradeDate)
{
	static const std::chrono::time_zone* timeZone = std::chrono::locate_zone("America/Chicago");
	const std::chrono::local_days day{std::chrono::floor<std::chrono::days>(tradeDate.ToChrono()).time_since_epoch()};
	const std::chrono::local_seconds close = day + std::chrono::hours{17};
	return {Tools::Timestamp::FromChrono(timeZone->to_sys(close - std::chrono::days{1})), Tools::Timestamp::FromChrono(timeZone->to_sys(close))};
}

// The open of the CME trading week `timestamp` falls in — the Sunday 17:00 America/Chicago at or
// before it. Everything that resets weekly keys off this one boundary: the files CME publishes, the
// session's sequence streams, and the hub's client and instrument allocation files.
inline Tools::Timestamp CmeWeekOpen(Tools::Timestamp timestamp = Tools::Timestamp::UtcNow())
{
	static const std::chrono::time_zone* timeZone = std::chrono::locate_zone("America/Chicago");

	// Step 1: Work in Chicago local time so the daylight-saving shift is handled for us.
	const std::chrono::local_time<std::chrono::nanoseconds> localTime = timeZone->to_local(timestamp.ToChrono());
	const std::chrono::local_days localDays = std::chrono::floor<std::chrono::days>(localTime);

	// Step 2: Back up to this week's Sunday, then forward to its 17:00 open.
	const std::chrono::weekday weekday{localDays};
	std::chrono::local_seconds weekOpen = (localDays - (weekday - std::chrono::Sunday)) + std::chrono::hours{17};

	// Step 3: Sunday before the open still belongs to the week that opened seven days earlier.
	if (localTime < weekOpen)
		weekOpen -= std::chrono::days{7};

	return Tools::Timestamp::FromChrono(timeZone->to_sys(weekOpen));
}

// The first pre-open of the CME week after the one `timestamp` falls in: an hour before that week's Sunday 17:00 Chicago open, when CME's earliest groups pre-open.
inline Tools::Timestamp NextCmeWeekPreOpen(Tools::Timestamp timestamp = Tools::Timestamp::UtcNow())
{
	return CmeWeekOpen(CmeWeekOpen(timestamp) + Tools::Duration::FromDays(7) + Tools::Duration::FromHours(12)) - Tools::Duration::FromHours(1);
}

// The latest turn of CME's business date at or before `timestamp`: 16:05 America/Chicago, a few minutes
// after the 16:00 close at which CME moves its reference data (the front months among it) to the next
// business date. Every day has one; the weekend's are harmless repeats.
inline Tools::Timestamp CmeBusinessDateTurn(Tools::Timestamp timestamp = Tools::Timestamp::UtcNow())
{
	static const std::chrono::time_zone* timeZone = std::chrono::locate_zone("America/Chicago");
	const std::chrono::local_time<std::chrono::nanoseconds> localTime = timeZone->to_local(timestamp.ToChrono());
	std::chrono::local_seconds turn = std::chrono::floor<std::chrono::days>(localTime) + std::chrono::hours{16} + std::chrono::minutes{5};
	if (localTime < turn)
		turn -= std::chrono::days{1};
	return Tools::Timestamp::FromChrono(timeZone->to_sys(turn));
}

struct CmeServerConfig
{
	ILink3::Environment Environment = ILink3::Environment::NewRelease;   // the one setting every path below follows
	std::string ServerName;               // the shared-memory identity strategies connect to
	std::string MarketDataInterfaceIp;    // the interface the A feeds are joined on
	// The interface for the redundant B feeds (their own network path); empty = A only.
	std::string MarketDataInterfaceIpB;
	// Order-entry transport: "Kernel" (ordinary sockets, for bring-up and certification) or "TcpDirect" (Solarflare kernel bypass, for production).
	std::string ILink3Transport = "Kernel";
	// Market-data receive path: "Kernel" (ordinary multicast sockets) or "EfVi" (Solarflare kernel bypass, for production).
	std::string MarketDataTransport = "Kernel";
	// Where C#'s CalendarDownloader files this environment's session events; empty = its own folder under /mnt/Z/SessionEvent/CME (GetSessionEventDirectoryPath).
	std::string SessionEventDirectoryPath;
	// Refuse to start unless the server's CalendarPublisher is running, so strategies always have their calendar.
	bool IsCalendarRequired = true;

	// ---- the environment's staged files (fetch-config.sh writes them; the server only reads them) ----

	// Where this environment stages everything the server loads.
	std::filesystem::path GetConfigDirectoryPath() const
	{
		return ILink3::GetEnvironmentDirectoryPath(Environment) / "Config";
	}

	// This settings file itself, so a caller can name an environment instead of a path.
	std::filesystem::path GetCmeServerConfigFilePath() const
	{
		return GetConfigDirectoryPath() / "CmeServer.json";
	}

	// Order-entry settings: credentials, gateways, parties.
	std::filesystem::path GetILink3ConfigFilePath() const
	{
		return GetConfigDirectoryPath() / "ILink3.json";
	}

	// What CME publishes, staged once per trading week and named by the week's own Sunday. The
	// settings beside it are hand-written and outlive any week; these are downloaded and replaced.
	// Keeping a week's copy under its own name is what makes a restart safe: the catalog is rebuilt
	// from the same instrument universe, in the same order, so every InstrumentHeaderId a strategy
	// allocated on Sunday still names the instrument it did.
	std::filesystem::path GetWeeklyDirectoryPath() const
	{
		return GetConfigDirectoryPath() / CmeWeekOpen().ToDateString();
	}

	// The security-definition file: the instrument universe, with the week's opening price bands.
	std::filesystem::path GetSecDefFilePath() const
	{
		return GetWeeklyDirectoryPath() / "secdef.dat";
	}

	// The market-data channel map: which multicast channels and ports carry each channel.
	std::filesystem::path GetMDP3ConfigFilePath() const
	{
		return GetWeeklyDirectoryPath() / "MDP3.json";
	}

	// CME's gateway configuration: every market segment's gateway addresses and schema version.
	std::filesystem::path GetMsgwConfigFilePath() const
	{
		return GetWeeklyDirectoryPath() / "MSGW.json";
	}

	// The week's product summary: each futures product's point value (settled by two of CME's sources) and settlement method; absent when the week was staged without API credentials.
	std::filesystem::path GetProductsFilePath() const
	{
		return GetWeeklyDirectoryPath() / "Products.json";
	}

	// CME's front month of every product (its Reference Data API's lead month), at the Config root because the roll moves it mid-week; absent without API credentials.
	std::filesystem::path GetFrontMonthsFilePath() const
	{
		return GetConfigDirectoryPath() / "FrontMonths.json";
	}

	// This environment's session events, as C#'s CalendarDownloader files them (Z:\SessionEvent\CME\<environment> on Windows): Production's from CME's Production session list, New Release's from its NRCert list, which also serves Cert. The setting overrides it.
	std::filesystem::path GetSessionEventDirectoryPath() const
	{
		if (!SessionEventDirectoryPath.empty())
			return SessionEventDirectoryPath;
		return std::filesystem::path("/mnt/Z/SessionEvent/CME") / std::string(magic_enum::enum_name(Environment == ILink3::Environment::Cert ? ILink3::Environment::NewRelease : Environment));
	}

	// Today's dollar rates of the currencies the server names, as downloaded at start-up; the server's own rate files are written from it.
	std::filesystem::path GetExchangeRatesFilePath() const
	{
		return GetConfigDirectoryPath() / "ExchangeRates.json";
	}

	// The hub's directory, where the library keeps its catalog, rate files and logs: the Realtime tree, under the server name and the environment.
	std::filesystem::path GetServerDirectoryPath() const
	{
		return Provider::ServerContext::GetDirectoryPath(ServerName).string() + "_" + std::string(magic_enum::enum_name(Environment));
	}

	// The machine's market-segment layout: which segments this box runs, and on which cores.
	std::filesystem::path GetMarketSegmentAllocationsFilePath() const
	{
		return GetConfigDirectoryPath() / "MarketSegmentAllocations.json";
	}

	// Check the settings and the files they imply; throws with the exact reason if anything is wrong.
	void Validate() const
	{
		if (ServerName.empty())
			throw std::invalid_argument("CmeServerConfig: ServerName is required");
		if (ILink3Transport != "Kernel" && ILink3Transport != "TcpDirect")
			throw std::invalid_argument("CmeServerConfig: ILink3Transport must be Kernel or TcpDirect");
		if (MarketDataTransport != "Kernel" && MarketDataTransport != "EfVi")
			throw std::invalid_argument("CmeServerConfig: MarketDataTransport must be Kernel or EfVi");
		if (MarketDataInterfaceIp.empty())
			throw std::invalid_argument("CmeServerConfig: MarketDataInterfaceIp is required");

		// A missing staged file is the usual start-up failure; name the exact path here rather than
		// let it surface later as whichever loader happened to open it first.
		for (const std::filesystem::path& filePath : {GetILink3ConfigFilePath(), GetSecDefFilePath(), GetMDP3ConfigFilePath(), GetMsgwConfigFilePath(), GetMarketSegmentAllocationsFilePath()})
			if (!std::filesystem::exists(filePath))
				throw std::runtime_error("CmeServerConfig: " + filePath.string() + " is missing; run Scripts/fetch-config.sh " + std::string(magic_enum::enum_name(Environment)));
	}

	// Where the download script lives, relative to the repository root the server is started from.
	static std::filesystem::path GetFetchConfigScriptFilePath()
	{
		return "Scripts/fetch-config.sh";
	}

	// Where the front-month download lives, relative to the repository root the server is started from.
	static std::filesystem::path GetReferenceDataScriptFilePath()
	{
		return "Scripts/reference-data.py";
	}

	// Where the exchange-rate download lives, relative to the repository root the server is started from.
	static std::filesystem::path GetExchangeRatesScriptFilePath()
	{
		return "Scripts/exchange-rates.py";
	}

	// Are this week's downloaded files already staged? All three are written by the same run, so any
	// missing means the week has not been fetched (or was fetched before that file joined the run).
	bool IsWeekStaged() const
	{
		return std::filesystem::exists(GetSecDefFilePath()) && std::filesystem::exists(GetMDP3ConfigFilePath()) && std::filesystem::exists(GetMsgwConfigFilePath());
	}

	// Read an environment's settings file, check it, and return the config; throws on a bad file.
	static CmeServerConfig Load(const std::filesystem::path& filePath)
	{
		// Step 1: Open and read the file whole.
		std::ifstream stream(filePath);
		if (!stream.is_open())
			throw std::runtime_error("CmeServerConfig::Load: cannot open " + filePath.string());
		std::stringstream buffer;
		buffer << stream.rdbuf();

		// Step 2: Parse and validate before handing it back.
		CmeServerConfig cmeServerConfig = Tools::Json::Deserialize<CmeServerConfig>(buffer.str());
		cmeServerConfig.Validate();
		return cmeServerConfig;
	}

	// Read the settings for one environment, from where that environment stages them.
	static CmeServerConfig Load(ILink3::Environment environment)
	{
		CmeServerConfig staged;
		staged.Environment = environment;
		return Load(staged.GetCmeServerConfigFilePath());
	}

	std::string ToString() const
	{
		return Tools::Json::Serialize(*this);
	}

	struct glaze
	{
		using T = CmeServerConfig;
		static constexpr auto value = glz::object(
			"Environment", &T::Environment,
			"ServerName", &T::ServerName,
			"MarketDataInterfaceIp", &T::MarketDataInterfaceIp,
			"MarketDataInterfaceIpB", &T::MarketDataInterfaceIpB,
			"ILink3Transport", &T::ILink3Transport,
			"MarketDataTransport", &T::MarketDataTransport,
			"SessionEventDirectoryPath", &T::SessionEventDirectoryPath,
			"IsCalendarRequired", &T::IsCalendarRequired);
	};
};

// Make sure this trading week's CME files are staged, downloading them once if they are not. The
// week's own copy existing is the record that the download ran — no marker file to fall out of step
// with what is on disk — so the first start of a week pays for the fetch and every restart after it
// reads exactly the files the catalog was built from. Cold start-up path: it shells out to the
// script that owns the download rather than reimplementing a conditional fetch, a gzip, and an
// atomic rename in the trading process.
inline void StageWeeklyConfigFiles(ILink3::Environment environment)
{
	CmeServerConfig staged;
	staged.Environment = environment;
	const std::string week = CmeWeekOpen().ToDateString();

	// Step 1: Report what is already there. Nothing to do if the week has been fetched.
	std::cout << "Reading week " << week << " configs and secdef... ";
	if (staged.IsWeekStaged())
	{
		std::cout << "success\n";
		return;
	}
	std::cout << "failed\n";

	// Step 2: A new week (or a first run) — fetch CME's current copy into this week's directory.
	std::cout << "Downloading latest configs....\n";
	if (!std::filesystem::exists(CmeServerConfig::GetFetchConfigScriptFilePath()))
		throw std::runtime_error("CmeServerConfig: " + std::filesystem::absolute(CmeServerConfig::GetFetchConfigScriptFilePath()).string()
			+ " not found; start the server from the repository root so it can reach the download script");
	const std::string command = CmeServerConfig::GetFetchConfigScriptFilePath().string() + " "
		+ std::string(magic_enum::enum_name(environment)) + " " + staged.GetWeeklyDirectoryPath().string();
	if (std::system(command.c_str()) != 0)
		throw std::runtime_error("CmeServerConfig: '" + command + "' failed");

	// Step 3: The download claims success; only the files on disk settle it.
	std::cout << "Reading week " << week << " configs and secdef... ";
	if (!staged.IsWeekStaged())
	{
		std::cout << "failed\n";
		throw std::runtime_error("CmeServerConfig: " + staged.GetSecDefFilePath().string() + " is still missing after the download");
	}
	std::cout << "success\n";
}

// One downloaded rate: dollars for one unit of a currency.
struct DownloadedExchangeRate
{
	std::string Currency;
	double UsdRate = 0;

	struct glaze
	{
		using T = DownloadedExchangeRate;
		static constexpr auto value = glz::object("Currency", &T::Currency, "UsdRate", &T::UsdRate);
	};
};

// Scripts/exchange-rates.py's file: the source, its own update time, and every rate.
struct DownloadedExchangeRates
{
	std::string Source;
	int64_t UpdatedUnixSeconds = 0;
	std::vector<DownloadedExchangeRate> Rates;

	struct glaze
	{
		using T = DownloadedExchangeRates;
		static constexpr auto value = glz::object("Source", &T::Source, "UpdatedUnixSeconds", &T::UpdatedUnixSeconds, "Rates", &T::Rates);
	};
};

// The currencies the week's instruments pay in that need a rate: every one the library names, but USD and US cents, conversions it
// seeds itself. Currencies only the library names (crypto, the calendar's) have no CME contract, and no rate source quotes them all.
inline std::vector<Data::Currency> GetExchangeRateCurrencies(const SecDef::SecDefFile& secdef)
{
	std::array<bool, 256> isPaid{};   // by the currency's byte: Currency::All (255) is past the library's rate capacity
	for (const SecDef::SecDef& instrument : secdef.Instruments())
		if (instrument.IsCurrencyKnown)
			isPaid[static_cast<size_t>(instrument.InstrumentHeader.Definition.Currency)] = true;
	std::vector<Data::Currency> currencies;
	for (const Data::Currency currency : magic_enum::enum_values<Data::Currency>())
		if (isPaid[static_cast<size_t>(currency)] && currency != Data::Currency::USD && currency != Data::Currency::USc)
			currencies.push_back(currency);
	return currencies;
}

// Before the hub starts, bring the server's exchange-rate files up to date: download today's dollar rate of every currency the
// week's instruments pay in (GetExchangeRateCurrencies), and append each as one ExchangeRate line to
// <server>/ExchangeRates/<currency>.exchangerate, whose last line the hub loads. A line is added only when the source has a
// newer rate than the file's last, so restarts in one day add nothing. A failed download keeps the rates already on file, with
// a warning; with none on file for some currency the start-up stops, since that currency's contracts could not be allocated.
inline void StageExchangeRates(const CmeServerConfig& config, const SecDef::SecDefFile& secdef)
{
	// Step 1: The currencies to fetch, those the week's instruments pay in.
	const std::vector<Data::Currency> exchangeRateCurrencies = GetExchangeRateCurrencies(secdef);
	std::string currencies;
	for (const Data::Currency currency : exchangeRateCurrencies)
		currencies += " " + std::string(magic_enum::enum_name(currency));
	const std::filesystem::path ratesDirectoryPath = config.GetServerDirectoryPath() / "ExchangeRates";
	std::filesystem::create_directories(ratesDirectoryPath);

	// Step 2: The download; on failure, the rates already on file stand, when there are any for every currency.
	std::cout << "Downloading exchange rates for" << currencies << "...\n";
	const std::string command = CmeServerConfig::GetExchangeRatesScriptFilePath().string() + " " + config.GetExchangeRatesFilePath().string() + currencies;
	if (std::system(command.c_str()) != 0)
	{
		for (const Data::Currency currency : exchangeRateCurrencies)
			if (!std::filesystem::exists(Provider::Context::GetExchangeRateFilePath(config.GetServerDirectoryPath(), currency)))
				throw std::runtime_error("CmeServerConfig: '" + command + "' failed and " + std::string(magic_enum::enum_name(currency)) + " has no rate on file");
		std::cout << "WARNING: the exchange-rate download failed; trading on the rates already on file.\n";
		return;
	}

	// Step 3: Each rate onto its currency's file, as the library's own ExchangeRate line, when newer than the file's last.
	std::ifstream stream(config.GetExchangeRatesFilePath());
	std::stringstream buffer;
	buffer << stream.rdbuf();
	const DownloadedExchangeRates downloaded = Tools::Json::Deserialize<DownloadedExchangeRates>(buffer.str());
	const Tools::Timestamp updated(downloaded.UpdatedUnixSeconds * 1'000'000'000LL);
	for (const DownloadedExchangeRate& rate : downloaded.Rates)
	{
		Data::ExchangeRate exchangeRate;
		exchangeRate.Currency = Data::Currencies::FromString(rate.Currency);
		exchangeRate.Timestamp = updated;
		exchangeRate.UsdRate = rate.UsdRate;
		const std::filesystem::path filePath = Provider::Context::GetExchangeRateFilePath(config.GetServerDirectoryPath(), exchangeRate.Currency);
		const std::optional<std::string> lastLine = Tools::ReadLastLine(filePath.string());
		if (lastLine && !(Tools::Json::Deserialize<Data::ExchangeRate>(*lastLine).Timestamp < updated))
			continue;
		std::ofstream(filePath, std::ios::app) << exchangeRate.ToString() << "\n";
	}
}

// The hub's shared-memory identity, built from the settings and the two files they name: its
// directory-path name, which core groups exist (the admin channel plus each segment's), and room for
// every instrument with headroom for what a later security-definition file adds. Kept beside the
// settings rather than inside the server, so whoever owns the hub can build it before the server does.
inline Provider::ServerHeader MakeServerHeader(const CmeServerConfig& cmeServerConfig, const MarketSegmentAllocations& marketSegmentAllocations, const SecDef::SecDefFile& secDefFile)
{
	Provider::ServerHeader serverHeader = Provider::Server::DefaultServerHeader;
	serverHeader.ServerName = Tools::String256(cmeServerConfig.GetServerDirectoryPath().string());
	serverHeader.InstrumentsCapacity = static_cast<int32_t>(secDefFile.Instruments().size()) + 1024;
	serverHeader.CoreGroupIds.Set(Socket::SocketChannel::Admin);
	for (const MarketSegmentAllocation& marketSegmentAllocation : marketSegmentAllocations.Segments)
		serverHeader.CoreGroupIds.Set(marketSegmentAllocation.CoreGroupId);
	return serverHeader;
}

} // namespace Server
