#pragma once

// All the per-account settings needed to log in to CME and route orders: the identity and
// secret from the credential sheet CME issues, plus the list of market-segment gateways to
// connect to. It is loaded once at start-up from a settings file and never touched on the
// fast path.
//
// Field names deliberately match CME's credential sheet exactly. One settings file per environment,
// at Config/<Environment>/ILink3.json: Load() reads and checks it; Save() writes it back in full
// (secret included, so those files stay out of version control); ToString() is the log-safe, masked view.

#include "Json.hpp"
#include "MsgwConfig.hpp"      // Tools::Json (reads/writes these structs as text)
#include "String.hpp"    // Tools::StringN (fixed-width text fields)
#include "Context.hpp"   // Provider::Context::RootDirectoryPath (the machine's durable root)

#include <magic_enum.hpp>   // environment enum -> directory name

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace ILink3
{

// Which CME environment a settings file targets; the names match the sheet's own wording.
enum class Environment : uint8_t
{
	Cert = 0, NewRelease = 1, Production = 2,
};

// Everything this venue keeps on disk — message logs, session state — lives under one directory,
// itself under the machine's single durable root. Derived here so no caller spells out either.
inline std::filesystem::path GetCmeDirectoryPath()
{
	return Provider::Context::RootDirectoryPath / "CME";
}

// One directory per environment, named by the enum through magic_enum so there is no table to keep in sync.
inline std::filesystem::path GetEnvironmentDirectoryPath(Environment environment)
{
	return GetCmeDirectoryPath() / std::string(magic_enum::enum_name(environment));
}

// The newest staged week's copy of one of CME's files for an environment: the weekly directories
// under its Config, the latest one holding that file. Throws when none is staged.
inline std::filesystem::path FindNewestStagedPath(Environment environment, const std::string& fileName)
{
	const std::filesystem::path configDirectory = GetEnvironmentDirectoryPath(environment) / "Config";
	std::filesystem::path newest;
	for (const std::filesystem::directory_entry& entry : std::filesystem::directory_iterator(configDirectory))
		if (entry.is_directory() && std::filesystem::exists(entry.path() / fileName) && (newest.empty() || newest.filename().string() < entry.path().filename().string()))
			newest = entry.path();
	if (newest.empty())
		throw std::runtime_error("ILink3Config: no staged week with a " + fileName + " under " + configDirectory.string() + "; run Scripts/fetch-config.sh");
	return newest / fileName;
}

// The newest staged week's security-definition file for an environment.
inline std::filesystem::path FindNewestSecDefPath(Environment environment) { return FindNewestStagedPath(environment, "secdef.dat"); }

// The newest staged week's gateway configuration for an environment: where every segment's gateway is.
inline std::filesystem::path FindNewestMsgwConfigPath(Environment environment) { return FindNewestStagedPath(environment, "MSGW.json"); }

// Holds the account secret: read and written at full fidelity (the key survives a load/save
// round trip), but masked by the owning config's ToString() so a stray log line never leaks it.
struct Secret
{
	std::string Value;

	// Take the value read in from the settings file.
	void Set(const std::string& value)
	{
		Value = value;
	}

	// Hand the value back when writing the settings file.
	std::string Get() const
	{
		return Value;
	}

	// A safe-to-print form: first few characters plus the length, never the whole key.
	std::string Masked() const
	{
		if (Value.empty())
			return "(unset)";
		return Value.substr(0, 4) + "****(redacted, length " + std::to_string(Value.size()) + ")";
	}

	// True once a real key has been loaded.
	bool IsSet() const
	{
		return !Value.empty();
	}

	// Text mapping: read through Set(), write through Get().
	struct glaze
	{
		static constexpr auto value = glz::custom<&Secret::Set, &Secret::Get>;
	};
};

// One market-segment gateway as CME publishes it: its id and label, the primary and backup
// addresses serving that group of products, and the schema versions it speaks — all from CME's
// gateway configuration, adopted when the settings are loaded. Every firm dials the same
// addresses, so they are CME's to publish, not ours to type. Each connection talks to exactly one.
struct MarketSegment
{
	int32_t MarketSegmentID = 0;
	std::string Description;               // CME's label for the segment
	std::string PrimaryIPAddress;
	std::string SecondaryIPAddress;
	std::vector<uint16_t> ToCMESchemaVersion;     // the iLink schema versions the gateway reads from us, from the same file
	std::vector<uint16_t> FromCMESchemaVersion;   // and the ones it writes to us

	// Does the gateway speak one schema version, reading it from us and writing it to us?
	bool Speaks(uint16_t schemaVersion) const
	{
		const auto has = [schemaVersion](const std::vector<uint16_t>& versions) { for (const uint16_t version : versions) if (version == schemaVersion) return true; return false; };
		return has(ToCMESchemaVersion) && has(FromCMESchemaVersion);
	}

	// This segment as text.
	std::string ToString() const
	{
		return Tools::Json::Serialize(*this);
	}

	// Text mapping (keys equal the member names), for printing: the settings file holds no segments.
	struct glaze
	{
		using T = MarketSegment;
		static constexpr auto value = glz::object(
			"MarketSegmentID", &T::MarketSegmentID,
			"Description", &T::Description,
			"PrimaryIPAddress", &T::PrimaryIPAddress,
			"SecondaryIPAddress", &T::SecondaryIPAddress);
	};
};

// The name, version, and vendor of our trading application. CME wants this identity in the
// second logon message, and it is also part of that message's signing string.
struct TradingSystemConfig
{
	Tools::StringN<30> Name = std::string("CelerityMarkets");
	Tools::StringN<10> Version = std::string("1.0");
	Tools::StringN<10> Vendor = std::string("Celerity");

	// This identity as text.
	std::string ToString() const
	{
		return Tools::Json::Serialize(*this);
	}

	// Text mapping (keys equal the member names).
	struct glaze
	{
		using T = TradingSystemConfig;
		static constexpr auto value = glz::object(
			"Name", &T::Name,
			"Version", &T::Version,
			"Vendor", &T::Vendor);
	};
};

// Who is trading and how the trade clears: registered once per session (a PartyDetailsDefinitionRequest)
// and referenced by every order, not sent on each. Names are the firm's own from its CME registration.
struct PartyDetailsConfig
{
	std::string AlgoOperatorId;    // the registered tag 50 for automated orders: each algo order's SenderID, the server's own requests, and the registration's party role Operator
	std::string ManualOperatorId;  // the registered tag 50 for manual orders: each manual order's SenderID (ManualOrderIndicator Manual)
	std::string ExecutingFirm;     // party role ExecutingFirm
	std::string CustomerAccount;   // party role CustomerAccount
	std::string TakeUpFirm;        // party role TakeUpFirm (clearing firm on a give-up); empty = none
	std::string TakeUpAccount;     // party role TakeUpAccount (clearing account on a give-up); empty = none
	std::string Location;          // each order's Location field (sender's desk / geography)
	uint64_t SelfMatchPreventionID = 0;

	// Compliance codes as raw values (no enum names needed); every one is a required registration field.
	uint8_t CustOrderCapacity = 2;             // 1 member-own, 2 firm-prop, 3 member-other, 4 all-other
	uint8_t ClearingAccountType = 0;           // 0 customer, 1 firm
	char SelfMatchPreventionInstruction = 'O'; // O cancel-oldest, N cancel-newest
	uint8_t AvgPxIndicator = 0;                // 0 no average pricing, 1 avg-price group, 3 notional avg-price group
	uint8_t ClearingTradePriceType = 0;        // 0 clear at execution price, 1 clear at alternate price
	char CustOrderHandlingInst = 'Y';          // order source: Y client-electronic, H algo-engine, W desk-electronic

	std::string ToString() const
	{
		return Tools::Json::Serialize(*this);
	}

	struct glaze
	{
		using T = PartyDetailsConfig;
		static constexpr auto value = glz::object(
			"AlgoOperatorId", &T::AlgoOperatorId,
			"ManualOperatorId", &T::ManualOperatorId,
			"ExecutingFirm", &T::ExecutingFirm,
			"CustomerAccount", &T::CustomerAccount,
			"TakeUpFirm", &T::TakeUpFirm,
			"TakeUpAccount", &T::TakeUpAccount,
			"Location", &T::Location,
			"SelfMatchPreventionID", &T::SelfMatchPreventionID,
			"CustOrderCapacity", &T::CustOrderCapacity,
			"ClearingAccountType", &T::ClearingAccountType,
			"SelfMatchPreventionInstruction", &T::SelfMatchPreventionInstruction,
			"AvgPxIndicator", &T::AvgPxIndicator,
			"ClearingTradePriceType", &T::ClearingTradePriceType,
			"CustOrderHandlingInst", &T::CustOrderHandlingInst);
	};
};

// The full settings for one environment: identity, secret, gateways, and session tuning.
// Everything a session needs to connect and log in comes from one of these.
struct ILink3Config
{
	// ---- straight from the credential sheet, same names ----
	ILink3::Environment Environment = ILink3::Environment::Cert;
	Tools::StringN<5> GFID;          // Globex firm id, sent as the logon "Firm" field
	Tools::StringN<3> SessionID;     // sent as the logon "Session" field
	Tools::StringN<20> AccessKeyID;  // sent as the logon AccessKeyID field
	Secret SecretKey;                // decoded from url-safe base64 to get the signing key
	uint16_t Port = 0;               // one port shared by every gateway in the environment
	std::string CreationDate;
	std::string ExpirationDate;
	std::vector<MarketSegment> MarketSegments;   // every market segment CME lists for the environment, from its gateway configuration at load and never from this file: a session is valid on all of them

	// ---- session settings (the second logon message also signs over these) ----
	TradingSystemConfig TradingSystem;
	uint16_t KeepAliveIntervalMs = 30000;   // CME allows 5000..60000

	// The Order Entry Service Gateway's market segment (12 on every CME environment) where party
	// details are registered once for every order to reference; must be a segment CME lists. 0 = do not register.
	int32_t ServiceGatewayMarketSegmentID = 0;

	// ---- who is trading (registered once per session, referenced by every order) ----
	PartyDetailsConfig Parties;

	// Find the gateway entry for a market-segment id, or null if the config has none.
	const MarketSegment* TryGetMarketSegment(int32_t marketSegmentId) const
	{
		// Step 1: Linear scan — the list is short (a couple dozen entries at most).
		for (const MarketSegment& segment : MarketSegments)
			if (segment.MarketSegmentID == marketSegmentId)
				return &segment;

		// Step 2: No match.
		return nullptr;
	}

	// Check every required field is present and sane; throws with the exact reason if not.
	void Validate() const
	{
		// Step 1: The identity fields must all be filled in.
		if (GFID.ToString().empty())
			throw std::invalid_argument("ILink3Config: GFID is required (up to 5 chars)");
		if (SessionID.ToString().empty())
			throw std::invalid_argument("ILink3Config: SessionID is required (3 chars)");
		if (AccessKeyID.ToString().empty())
			throw std::invalid_argument("ILink3Config: AccessKeyID is required (20 chars)");
		if (!SecretKey.IsSet())
			throw std::invalid_argument("ILink3Config: SecretKey is required");

		// Step 2: There must be a port and at least one gateway to connect to.
		if (Port == 0)
			throw std::invalid_argument("ILink3Config: Port is required");
		if (MarketSegments.empty())
			throw std::invalid_argument("ILink3Config: CME's gateway configuration lists no market segment");

		// Step 3: Each gateway entry must have an id and a primary address.
		for (const MarketSegment& segment : MarketSegments)
		{
			if (segment.MarketSegmentID <= 0 || segment.PrimaryIPAddress.empty())
				throw std::invalid_argument("ILink3Config: MarketSegment " + std::to_string(segment.MarketSegmentID) + " needs a MarketSegmentID that CME's gateway configuration lists");
		}

		// Step 4: The keep-alive interval must be within CME's accepted range.
		if (KeepAliveIntervalMs < 5000 || KeepAliveIntervalMs > 60000)
			throw std::invalid_argument("ILink3Config: KeepAliveIntervalMs must be 5000..60000");

		// Step 5: A configured service gateway must be addressable like any other segment.
		if (ServiceGatewayMarketSegmentID != 0 && TryGetMarketSegment(ServiceGatewayMarketSegmentID) == nullptr)
			throw std::invalid_argument("ILink3Config: ServiceGatewayMarketSegmentID " + std::to_string(ServiceGatewayMarketSegmentID) + " is not a segment CME lists");

		// Step 6: Every message carries an operator id, and CME refuses a blank one.
		if (Parties.AlgoOperatorId.empty() || Parties.ManualOperatorId.empty())
			throw std::invalid_argument("ILink3Config: Parties.AlgoOperatorId and Parties.ManualOperatorId are both required (the registered tag 50 ids)");
	}

	// Read a settings file, check it, and return the config; throws on a bad file.
	// Read the settings file, take every market segment with its gateway addresses from CME's gateway configuration (the week's staged copy when the caller names one, else the environment's newest), and validate; throws on a bad file.
	static ILink3Config Load(const std::filesystem::path& filePath, const std::filesystem::path& msgwConfigPath = {})
	{
		// Step 1: Open the file.
		std::ifstream stream(filePath);
		if (!stream.is_open())
			throw std::runtime_error("ILink3Config::Load: cannot open " + filePath.string());

		// Step 2: Read it whole into memory.
		std::stringstream buffer;
		buffer << stream.rdbuf();

		// Step 3: Parse the text into a config, take the market segments from CME, and validate before handing it back.
		ILink3Config config = Tools::Json::Deserialize<ILink3Config>(buffer.str());
		config.AdoptGateways(MsgwConfigs::Load(msgwConfigPath.empty() ? FindNewestMsgwConfigPath(config.Environment) : msgwConfigPath));
		config.Validate();
		return config;
	}

	// The market segments are CME's: every one its gateway configuration lists, with the addresses and schema versions it publishes. Which of them a server serves is the allocation file's business; which one registers parties is ServiceGatewayMarketSegmentID.
	void AdoptGateways(const MsgwConfigs& msgwConfigs)
	{
		MarketSegments.clear();
		for (const MsgwMarketSegment& published : msgwConfigs.MarketSegments)
		{
			MarketSegment marketSegment;
			marketSegment.MarketSegmentID = published.MarketSegmentID;
			marketSegment.Description = published.Label;
			marketSegment.PrimaryIPAddress = published.PrimaryHostIp;
			marketSegment.SecondaryIPAddress = published.BackupHostIp;
			marketSegment.ToCMESchemaVersion = published.ToCMESchemaVersion;
			marketSegment.FromCMESchemaVersion = published.FromCMESchemaVersion;
			MarketSegments.push_back(std::move(marketSegment));
		}
	}

	// Write the config back to a file at full fidelity (secret in clear) — never for logs.
	void Save(const std::filesystem::path& filePath) const
	{
		// Step 1: Open (or truncate) the target file.
		std::ofstream stream(filePath, std::ios::out | std::ios::trunc);
		if (!stream.is_open())
			throw std::runtime_error("ILink3Config::Save: cannot open " + filePath.string());

		// Step 2: Serialize the whole config as text.
		stream << Tools::Json::Serialize(*this);
	}

	// A log-safe view of the config: identical to Save() output, but with the secret masked.
	std::string ToString() const
	{
		// Step 1: Copy, then overwrite the copy's secret with its masked form.
		ILink3Config copy = *this;
		copy.SecretKey.Value = SecretKey.Masked();

		// Step 2: Serialize the redacted copy.
		return Tools::Json::Serialize(copy);
	}

	// Text mapping (keys equal the member names, matching the credential sheet).
	struct glaze
	{
		using T = ILink3Config;
		static constexpr auto value = glz::object(
			"Environment", &T::Environment,
			"GFID", &T::GFID,
			"SessionID", &T::SessionID,
			"AccessKeyID", &T::AccessKeyID,
			"SecretKey", &T::SecretKey,
			"Port", &T::Port,
			"CreationDate", &T::CreationDate,
			"ExpirationDate", &T::ExpirationDate,
			"TradingSystem", &T::TradingSystem,
			"KeepAliveIntervalMs", &T::KeepAliveIntervalMs,
			"ServiceGatewayMarketSegmentID", &T::ServiceGatewayMarketSegmentID,
			"Parties", &T::Parties);
	};
};

} // namespace ILink3
