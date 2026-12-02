#pragma once

// CME Globex front-end audit trail (Rule 536.B, Market Regulation Advisory Notice RA2009-5): a
// day's iLink 3 wire logs rendered as the 54-column CSV that Market Regulation certifies through
// AutoCert+ and audits in production. This runs off the trading path. The session threads keep
// writing the JSON wire log, and this reads it back: every field the audit trail wants is already on
// those lines under CME's own field name, so the CSV is a pure function of the log and can be
// regenerated for any day, and again whenever CME changes its column rules. The column definitions
// and each message type's column set come from the Client Systems Wiki, "iLink 3 - Minimum
// Acceptable Audit Trail Elements - Data Definitions and Validation Rules" and its child pages.
//
// One row per business message in either direction (the session layer has no rows), in the order
// the system processed them; an Order Mass Action Report becomes one row per cancelled order. Two
// renderings: a UTC day across every gateway of the environment, which certification uploads; and
// the production sample Market Regulation asks for — one trade date, one iLink session, with the
// party registration that session's messages reference even when it was sent on an earlier day.

#include "CmeLogger.hpp"      // the log layout and the direction text, shared with the writer of the log
#include "CmeServerConfig.hpp"   // the trade date's window, on the server's own Chicago-time boundary
#include "ILink3Config.hpp"
#include "ILink3Sbe.hpp"      // the schema's enums: every CME code is the value behind a logged name
#include "Json.hpp"
#include "Timestamp.hpp"
#include <magic_enum.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <format>
#include <fstream>
#include <functional>
#include <initializer_list>
#include <iostream>
#include <limits>
#include <map>
#include <ostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace AuditTrail
{

// The instrument universe's exchange symbols by SecurityID, from a staged security-definition
// file (tags 48 and 55 only). The portal names contracts by symbol, so the Instrument column
// carries the symbol wherever the catalog knows the id and the id itself otherwise.
using Symbols = std::unordered_map<int32_t, std::string>;
inline Symbols LoadSymbols(const std::filesystem::path& secdefPath)
{
	Symbols symbols;
	std::ifstream file(secdefPath);
	if (!file.is_open())
		throw std::runtime_error("AuditTrail: cannot read " + secdefPath.string());
	for (std::string line; std::getline(file, line);)
	{
		const size_t idAt = line.find("\x01" "48=");
		const size_t symbolAt = line.find("\x01" "55=");
		if (idAt == std::string::npos || symbolAt == std::string::npos)
			continue;
		const int32_t securityId = std::stoi(line.substr(idAt + 4, line.find('\x01', idAt + 4) - idAt - 4));
		symbols[securityId] = line.substr(symbolAt + 4, line.find('\x01', symbolAt + 4) - symbolAt - 4);
	}
	return symbols;
}

// The 54 columns in CME's order: the enum indexes a row, ColumnNames is the header text. Columns
// 31 to 38 belong to mass quoting, which this system does not do, and stay blank on every row.
enum class Column : uint8_t
{
	SendingTimestamps, MessageDirection, OperatorId, SessionId, ManualOrderIndicator, MessageType, Instrument, OrderFlowId, GlobexOrderId, ClientOrderId,
	OrderRequestId, BuySellIndicator, Quantity, LimitPrice, StopPrice, OrderType, OrderQualifier, IfmFlag, DisplayQuantity, MinimumQuantity,
	CountryOfOrigin, FillPrice, FillQuantity, CumulativeQuantity, RemainingQuantity, AggressorFlag, SourceOfCancellation, RejectReason, GlobexMessageId, CrossId,
	QuoteRequestId, MessageQuoteId, QuoteSetId, QuoteEntryId, BidPrice, BidSize, OfferPrice, OfferSize, ProcessedEntries, PartyDetailsListRequestId,
	ListUpdateAction, SelfMatchPreventionId, SelfMatchPreventionInstruction, CustomerTypeIndicator, AvgPxGroupId, AveragePxIndicator, CmtaGiveUpCd, Origin, ClearingTradePriceType, CustomerHandlingInstruction,
	ExecutingFirmId, AccountNumber, TakeUpFirm, TakeUpAccount,
};
constexpr size_t ColumnCount = magic_enum::enum_count<Column>();
constexpr std::array<std::string_view, ColumnCount> ColumnNames = {
	"Sending Timestamps", "Message Direction", "Operator ID", "Session ID", "Manual Order Indicator", "Message Type", "Instrument", "Order Flow ID", "CME Globex Order ID", "Client Order ID",
	"Order Request ID", "Buy/Sell Indicator", "Quantity", "Limit Price", "Stop Price", "Order Type", "Order Qualifier", "IFM Flag", "Display Quantity", "Minimum Quantity",
	"Country of Origin", "Fill Price", "Fill Quantity", "Cumulative Quantity", "Remaining Quantity", "Aggressor Flag", "Source of Cancellation", "Reject Reason", "CME Globex Message ID", "Cross ID",
	"Quote Request ID", "Message Quote ID", "Quote Set ID", "Quote Entry ID", "Bid Price", "Bid Size", "Offer Price", "Offer Size", "Processed Entries", "Party Details List Request ID",
	"ListUpdateAction", "Self-Matching Prevention ID", "Self-Match Prevention Instr", "Customer Type Indicator", "AvgPxGroupID", "Average Px Ind", "CmtaGiveUpCD", "Origin", "Clearing Trade Price Type", "Customer Handling Instr",
	"Executing Firm ID", "Account Number", "Take Up Firm", "Take up Account",
};
static_assert(ColumnCount == 54, "CME's audit trail has 54 columns");

// ---- the text forms the spec prescribes ----

// A timestamp as the audit trail wants it: UTC, YYYYMMDD-hh:mm:ss.sss.
inline std::string ToCmeTimestamp(int64_t nanosSinceEpoch)
{
	using namespace std::chrono;
	return std::format("{:%Y%m%d-%H:%M:%S}", floor<milliseconds>(sys_time<nanoseconds>{nanoseconds(nanosSinceEpoch)}));
}

// A schema price (a mantissa with exponent -9) as plain decimal text with no trailing zeros: 36482.5, not 36482.500000000.
inline std::string ToDecimal(int64_t mantissa)
{
	// Step 1: Split the magnitude into whole and fractional parts; the sign belongs to the text, not to either part.
	constexpr int64_t Scale = 1'000'000'000;
	const int64_t magnitude = std::abs(mantissa);
	std::string text = (mantissa < 0 ? "-" : "") + std::to_string(magnitude / Scale);

	// Step 2: Append the fraction only when there is one, trimmed of its trailing zeros.
	if (magnitude % Scale != 0)
	{
		std::string fraction = std::format("{:09}", magnitude % Scale);
		fraction.erase(fraction.find_last_not_of('0') + 1);
		text += '.' + fraction;
	}
	return text;
}

// A CSV cell: quoted when it holds a comma, a quote, or a line break, with inner quotes doubled.
inline std::string ToCsvCell(std::string_view text)
{
	// Step 1: Plain text needs no quoting.
	if (text.find_first_of(",\"\n") == std::string_view::npos)
		return std::string(text);

	// Step 2: Otherwise wrap it in quotes, doubling any quote inside.
	std::string quoted = "\"";
	for (char c : text)
		quoted += c == '"' ? "\"\"" : std::string(1, c);
	return quoted + '"';
}

// Cells joined into one CSV line, in order.
template <class Cells>
std::string JoinCsv(const Cells& cells)
{
	std::string line;
	for (size_t i = 0; i < cells.size(); ++i)
	{
		if (i != 0)
			line += ',';
		line += ToCsvCell(cells[i]);
	}
	return line;
}

// The first candidate that is not blank, or blank.
inline std::string FirstNonEmpty(std::initializer_list<std::string> candidates)
{
	for (const std::string& candidate : candidates)
		if (!candidate.empty())
			return candidate;
	return "";
}

// Two parts joined by a separator, or whichever one is present.
inline std::string Joined(std::string_view separator, const std::string& first, const std::string& second)
{
	if (first.empty() || second.empty())
		return first + second;
	return first + std::string(separator) + second;
}

// One line of the wire log: CME's field names to their raw JSON text, each read on demand as the
// type the schema gives that field, so a 64-bit id is read from its exact digits. The schema's "not
// present" value (the maximum of the field's type, or an enum value with no name) reads as blank, so
// an absent or null field lands in the CSV as an empty cell. The market segment comes from the log's
// directory, not from the line.
class LoggedMessage
{
	std::map<std::string, glz::raw_json, std::less<>> _fields;
	int32_t _marketSegmentId = 0;
	const Symbols* _symbols = nullptr;

public:
	// Parse one log line; throws naming the fault when the line is not a JSON object.
	static LoggedMessage Parse(std::string_view line, int32_t marketSegmentId, const Symbols& symbols)
	{
		LoggedMessage message;
		message._marketSegmentId = marketSegmentId;
		message._symbols = &symbols;
		if (const glz::error_ctx error = glz::read_json(message._fields, line); error)
			throw std::runtime_error("AuditTrail: unreadable log line: " + glz::format_error(error, line));
		return message;
	}

	int32_t MarketSegmentId() const { return _marketSegmentId; }

	// The message's contract as the portal names it: the exchange symbol when the catalog knows the SecurityID, else the id; blank when absent or null.
	std::string Instrument() const
	{
		const std::string securityId = Number<int32_t>("SecurityID");
		if (securityId.empty())
			return "";
		const auto symbol = _symbols->find(std::stoi(securityId));
		return symbol == _symbols->end() ? securityId : symbol->second;
	}
	bool Has(std::string_view field) const { return _fields.contains(field); }
	std::string ObjectType() const { return Text("ObjectType"); }
	bool SentToCme() const { return Text("Direction") == ILink3::ToText(ILink3::Direction::Send); }
	int64_t SoftwareTimestamp() const { return Tools::Timestamp::FromString(Text("SoftwareTimestamp")).NanosSinceEpoch; }
	int64_t SendingTime() const { return Has("SendingTimeEpoch") ? static_cast<int64_t>(As<uint64_t>("SendingTimeEpoch")) : 0; }   // a session-layer or hex-dumped line has none: 0, which renders no cell

	// A text field, or blank when absent.
	std::string Text(std::string_view field) const
	{
		return Has(field) ? As<std::string>(field) : "";
	}

	// An integer field as text, or blank when absent or null (the type's maximum: the schema's "not present").
	template <class Integer>
	std::string Number(std::string_view field) const
	{
		if (!Has(field))
			return "";
		const Integer value = As<Integer>(field);
		return value == std::numeric_limits<Integer>::max() ? "" : std::to_string(value);
	}

	// A price field ({"Mantissa": n}, exponent -9) as decimal text, or blank when absent or null.
	std::string Price(std::string_view field) const
	{
		if (!Has(field))
			return "";
		const int64_t mantissa = As<ILink3::PRICENULL9>(field).Mantissa;
		return mantissa == std::numeric_limits<int64_t>::max() ? "" : ToDecimal(mantissa);
	}

	// An enum field, logged by name, as CME's code: the schema value behind the name. Blank when absent or null (a value the schema has no name for is logged as a bare number).
	template <class Enum>
	std::string Code(std::string_view field) const
	{
		// Step 1: Absent, or a bare number: blank.
		if (!Has(field) || !_fields.find(field)->second.str.starts_with('"'))
			return "";

		// Step 2: The name back to its schema value; case-insensitive, since the request and report enums spell a few names differently.
		const auto value = magic_enum::enum_cast<Enum>(As<std::string>(field), magic_enum::case_insensitive);
		if (!value)
			return "";

		// Step 3: A character-typed code is the character itself; a numeric code is its number.
		if constexpr (std::is_same_v<std::underlying_type_t<Enum>, char>)
			return std::string(1, static_cast<char>(*value));
		else
			return std::to_string(magic_enum::enum_integer(*value));
	}

	// A repeating group's entries, each read like a message of its own.
	std::vector<LoggedMessage> Group(std::string_view field) const
	{
		std::vector<LoggedMessage> entries;
		if (Has(field))
			for (const glz::raw_json& entry : As<std::vector<glz::raw_json>>(field))
				entries.push_back(Parse(entry.str, _marketSegmentId, *_symbols));
		return entries;
	}

	// The id registered under a party role in this message's party details, or blank.
	std::string PartyId(ILink3::PartyDetailRole role) const
	{
		for (const LoggedMessage& party : Group("NoPartyDetails"))
			if (party.Text("PartyDetailRole") == magic_enum::enum_name(role))
				return party.Text("PartyDetailID");
		return "";
	}

private:
	// A field's raw text read as a type; throws naming the field when the text is not that type.
	template <class T>
	T As(std::string_view field) const
	{
		const std::string& raw = _fields.find(field)->second.str;
		T value{};
		if (const glz::error_ctx error = glz::read_json(value, raw); error)
			throw std::runtime_error("AuditTrail: field " + std::string(field) + " is not the type expected: " + raw);
		return value;
	}
};

// One audit trail row: a cell per column, written as one CSV line.
struct Row
{
	std::array<std::string, ColumnCount> Cells;

	std::string& operator[](Column column) { return Cells[magic_enum::enum_integer(column)]; }
	const std::string& operator[](Column column) const { return Cells[magic_enum::enum_integer(column)]; }

	// The row as a CSV line: every cell in column order, quoted where needed.
	std::string ToCsvLine() const
	{
		return JoinCsv(Cells);
	}
};

// Where a column's value comes from on a logged message, one line per column: the CME field the spec
// names for it, read as the schema's type. A column takes the same field on every message type that
// carries it, so this one table serves every row, and a message without the field leaves the cell
// blank. The four columns not on the message (direction, session, order flow, message type) the
// writer fills. Two columns read more than one field: Instrument is the contract, or for a mass
// action its group or its market segment; Reject Reason is the reason code the message carries, then
// what it refers to (the reject text, or a Business Reject's reference to the rejected request).
using ColumnSource = std::function<std::string(const LoggedMessage&)>;
inline const std::map<Column, ColumnSource> ColumnSources = {
	{Column::SendingTimestamps,              [](const LoggedMessage& m) { return ToCmeTimestamp(m.SendingTime()); }},
	{Column::OperatorId,                     [](const LoggedMessage& m) { return FirstNonEmpty({m.Text("SenderID"), m.PartyId(ILink3::PartyDetailRole::Operator)}); }},
	{Column::ManualOrderIndicator,           [](const LoggedMessage& m) { return m.Code<ILink3::ManualOrdIndReq>("ManualOrderIndicator"); }},
	{Column::Instrument,                     [](const LoggedMessage& m) { return FirstNonEmpty({m.Instrument(), m.Text("SecurityGroup"), std::to_string(m.MarketSegmentId())}); }},
	{Column::GlobexOrderId,                  [](const LoggedMessage& m) { return m.Number<uint64_t>("OrderID"); }},
	{Column::ClientOrderId,                  [](const LoggedMessage& m) { return m.Text("ClOrdID"); }},
	{Column::OrderRequestId,                 [](const LoggedMessage& m) { return m.Number<uint64_t>("OrderRequestID"); }},
	{Column::BuySellIndicator,               [](const LoggedMessage& m) { return m.Code<ILink3::SideReq>("Side"); }},
	{Column::Quantity,                       [](const LoggedMessage& m) { return m.Number<uint32_t>("OrderQty"); }},
	{Column::LimitPrice,                     [](const LoggedMessage& m) { return m.Price("Price"); }},
	{Column::StopPrice,                      [](const LoggedMessage& m) { return m.Price("StopPx"); }},
	{Column::OrderType,                      [](const LoggedMessage& m) { return m.Code<ILink3::OrderTypeReq>("OrdType"); }},
	{Column::OrderQualifier,                 [](const LoggedMessage& m) { return m.Code<ILink3::TimeInForce>("TimeInForce"); }},
	{Column::IfmFlag,                        [](const LoggedMessage& m) { return m.Code<ILink3::OFMOverrideReq>("OFMOverride"); }},
	{Column::DisplayQuantity,                [](const LoggedMessage& m) { return m.Number<uint32_t>("DisplayQty"); }},
	{Column::MinimumQuantity,                [](const LoggedMessage& m) { return m.Number<uint32_t>("MinQty"); }},
	{Column::CountryOfOrigin,                [](const LoggedMessage& m) { return m.Text("Location"); }},
	{Column::FillPrice,                      [](const LoggedMessage& m) { return m.Price("LastPx"); }},
	{Column::FillQuantity,                   [](const LoggedMessage& m) { return m.Number<uint32_t>("LastQty"); }},
	{Column::CumulativeQuantity,             [](const LoggedMessage& m) { return m.Number<uint32_t>("CumQty"); }},
	{Column::RemainingQuantity,              [](const LoggedMessage& m) { return m.Number<uint32_t>("LeavesQty"); }},
	{Column::AggressorFlag,                  [](const LoggedMessage& m) { return m.Code<ILink3::BooleanFlag>("AggressorIndicator"); }},
	{Column::SourceOfCancellation,           [](const LoggedMessage& m) { return m.Code<ILink3::ExecReason>("ExecRestatementReason"); }},
	{Column::RejectReason,                   [](const LoggedMessage& m) { return Joined("--", FirstNonEmpty({m.Number<uint16_t>("OrdRejReason"), m.Number<uint16_t>("CxlRejReason"), m.Number<uint16_t>("BusinessRejectReason")}), FirstNonEmpty({m.Number<uint64_t>("BusinessRejectRefID"), m.Text("Text")})); }},
	{Column::GlobexMessageId,                [](const LoggedMessage& m) { return m.Number<uint32_t>("SideTradeID"); }},
	{Column::CrossId,                        [](const LoggedMessage& m) { return m.Number<uint64_t>("CrossID"); }},
	{Column::ProcessedEntries,               [](const LoggedMessage& m) { return m.Number<uint32_t>("TotalAffectedOrders"); }},
	{Column::PartyDetailsListRequestId,      [](const LoggedMessage& m) { return m.Number<uint64_t>("PartyDetailsListReqID"); }},
	{Column::ListUpdateAction,               [](const LoggedMessage& m) { return m.Code<ILink3::ListUpdAct>("ListUpdateAction"); }},
	{Column::SelfMatchPreventionId,          [](const LoggedMessage& m) { return m.Number<uint64_t>("SelfMatchPreventionID"); }},
	{Column::SelfMatchPreventionInstruction, [](const LoggedMessage& m) { return m.Code<ILink3::SMPI>("SelfMatchPreventionInstruction"); }},
	{Column::CustomerTypeIndicator,          [](const LoggedMessage& m) { return m.Code<ILink3::CustOrderCapacity>("CustOrderCapacity"); }},
	{Column::AvgPxGroupId,                   [](const LoggedMessage& m) { return m.Text("AvgPxGroupID"); }},
	{Column::AveragePxIndicator,             [](const LoggedMessage& m) { return m.Code<ILink3::AvgPxInd>("AvgPxIndicator"); }},
	{Column::CmtaGiveUpCd,                   [](const LoggedMessage& m) { return m.Code<ILink3::CmtaGiveUpCD>("CmtaGiveupCD"); }},
	{Column::Origin,                         [](const LoggedMessage& m) { return m.Code<ILink3::ClearingAcctType>("ClearingAccountType"); }},
	{Column::ClearingTradePriceType,         [](const LoggedMessage& m) { return m.Code<ILink3::SLEDS>("ClearingTradePriceType"); }},
	{Column::CustomerHandlingInstruction,    [](const LoggedMessage& m) { return m.Code<ILink3::CustOrdHandlInst>("CustOrderHandlingInst"); }},
	{Column::ExecutingFirmId,                [](const LoggedMessage& m) { return m.PartyId(ILink3::PartyDetailRole::ExecutingFirm); }},
	{Column::AccountNumber,                  [](const LoggedMessage& m) { return m.PartyId(ILink3::PartyDetailRole::CustomerAccount); }},
	{Column::TakeUpFirm,                     [](const LoggedMessage& m) { return m.PartyId(ILink3::PartyDetailRole::TakeUpFirm); }},
	{Column::TakeUpAccount,                  [](const LoggedMessage& m) { return m.PartyId(ILink3::PartyDetailRole::TakeUpAccount); }},
};

// What the spec asks of each message type: its Message Type code, and the columns its row carries
// (that type's child page, cell by cell). Message types not listed have no audit trail row: the
// session layer, status requests and their reports, pending states, mass quoting. The column sets
// are built from three the spec shares: the identity of every row, the keys that name an order, and
// the terms of an order. The codes that vary with the message: a fill is 8--1 partial or 8--2 full
// (the order status's own values), a trade addendum 8--G correction or 8--H cancel (the execution
// type's own characters), and a mass action CA or BZ followed by its scope (1 instrument, 9 market
// segment, 10 instrument group).
using MessageTypeSource = std::function<std::string(const LoggedMessage&)>;
struct MessageKind
{
	MessageTypeSource MessageType;
	std::vector<Column> Columns;
};

// The column sets concatenated.
inline std::vector<Column> Columns(std::initializer_list<std::vector<Column>> sets)
{
	std::vector<Column> all;
	for (const std::vector<Column>& set : sets)
		all.insert(all.end(), set.begin(), set.end());
	return all;
}

// A message type code that is the same on every message of the kind.
inline MessageTypeSource Fixed(std::string code)
{
	return [code](const LoggedMessage&) { return code; };
}

// A mass action code followed by the message's scope.
inline MessageTypeSource Scoped(std::string code)
{
	return [code](const LoggedMessage& m) { return code + "--" + m.Code<ILink3::MassActionScope>("MassActionScope"); };
}

inline const MessageTypeSource FillMessageType = [](const LoggedMessage& m) { return "8--" + m.Code<ILink3::OrdStatusTrd>("OrdStatus"); };
inline const MessageTypeSource AddendumMessageType = [](const LoggedMessage& m) { return "8--" + m.Code<ILink3::ExecTypTrdCxl>("ExecType"); };

inline const std::vector<Column> IdentityColumns = {Column::SendingTimestamps, Column::MessageDirection, Column::OperatorId, Column::SessionId, Column::ManualOrderIndicator, Column::MessageType, Column::PartyDetailsListRequestId};
inline const std::vector<Column> OrderKeyColumns = {Column::Instrument, Column::OrderFlowId, Column::GlobexOrderId, Column::ClientOrderId, Column::OrderRequestId, Column::BuySellIndicator};
inline const std::vector<Column> OrderTermColumns = {Column::Quantity, Column::LimitPrice, Column::StopPrice, Column::OrderType, Column::OrderQualifier, Column::DisplayQuantity, Column::MinimumQuantity, Column::CountryOfOrigin};
inline const std::vector<Column> FillColumns = Columns({IdentityColumns, OrderKeyColumns, {Column::FillPrice, Column::FillQuantity, Column::CumulativeQuantity, Column::RemainingQuantity, Column::AggressorFlag, Column::GlobexMessageId}});
inline const std::vector<Column> AddendumColumns = Columns({IdentityColumns, {Column::Instrument, Column::OrderFlowId, Column::GlobexOrderId, Column::ClientOrderId, Column::CountryOfOrigin, Column::FillPrice, Column::FillQuantity, Column::GlobexMessageId}});
inline const std::vector<Column> RequestRejectColumns = Columns({IdentityColumns, {Column::OrderFlowId, Column::GlobexOrderId, Column::ClientOrderId, Column::OrderRequestId, Column::CountryOfOrigin, Column::RejectReason}});

inline const std::map<std::string_view, MessageKind> MessageKinds = {
	{ILink3::NewOrderSingle::ObjectType,                       {Fixed("D"),    Columns({IdentityColumns, OrderKeyColumns, OrderTermColumns})}},
	{ILink3::OrderCancelReplaceRequest::ObjectType,            {Fixed("G"),    Columns({IdentityColumns, OrderKeyColumns, OrderTermColumns, {Column::IfmFlag}})}},
	{ILink3::OrderCancelRequest::ObjectType,                   {Fixed("F"),    Columns({IdentityColumns, OrderKeyColumns, {Column::CountryOfOrigin}})}},
	{ILink3::PartyDetailsDefinitionRequest::ObjectType,        {Fixed("CX"),   Columns({IdentityColumns, {Column::ListUpdateAction, Column::SelfMatchPreventionId, Column::SelfMatchPreventionInstruction, Column::CustomerTypeIndicator, Column::AvgPxGroupId, Column::AveragePxIndicator, Column::CmtaGiveUpCd, Column::Origin, Column::ClearingTradePriceType, Column::CustomerHandlingInstruction, Column::ExecutingFirmId, Column::AccountNumber, Column::TakeUpFirm, Column::TakeUpAccount}})}},
	{ILink3::BusinessReject::ObjectType,                       {Fixed("j"),    Columns({IdentityColumns, {Column::OrderFlowId, Column::CountryOfOrigin, Column::RejectReason}})}},
	{ILink3::ExecutionReportNew::ObjectType,                   {Fixed("8--0"), Columns({IdentityColumns, OrderKeyColumns, OrderTermColumns})}},
	{ILink3::ExecutionReportModify::ObjectType,                {Fixed("8--5"), Columns({IdentityColumns, OrderKeyColumns, OrderTermColumns})}},
	{ILink3::ExecutionReportCancel::ObjectType,                {Fixed("8--4"), Columns({IdentityColumns, OrderKeyColumns, {Column::SourceOfCancellation, Column::CrossId}})}},
	{ILink3::ExecutionReportReject::ObjectType,                {Fixed("8--8"), Columns({IdentityColumns, {Column::OrderFlowId, Column::GlobexOrderId, Column::ClientOrderId, Column::OrderRequestId, Column::RejectReason}})}},
	{ILink3::ExecutionReportElimination::ObjectType,           {Fixed("8--C"), Columns({IdentityColumns, OrderKeyColumns, {Column::CumulativeQuantity, Column::CrossId}})}},
	{ILink3::ExecutionReportTradeOutright::ObjectType,         {FillMessageType, FillColumns}},
	{ILink3::ExecutionReportTradeSpread::ObjectType,           {FillMessageType, FillColumns}},
	{ILink3::ExecutionReportTradeSpreadLeg::ObjectType,        {FillMessageType, FillColumns}},
	{ILink3::ExecutionReportTradeAddendumOutright::ObjectType, {AddendumMessageType, AddendumColumns}},
	{ILink3::ExecutionReportTradeAddendumSpread::ObjectType,   {AddendumMessageType, AddendumColumns}},
	{ILink3::ExecutionReportTradeAddendumSpreadLeg::ObjectType,{AddendumMessageType, AddendumColumns}},
	{ILink3::OrderCancelReject::ObjectType,                    {Fixed("9--1"), RequestRejectColumns}},
	{ILink3::OrderCancelReplaceReject::ObjectType,             {Fixed("9--2"), RequestRejectColumns}},
	{ILink3::OrderMassActionRequest::ObjectType,               {Scoped("CA"),  Columns({IdentityColumns, {Column::Instrument, Column::OrderRequestId, Column::BuySellIndicator, Column::CountryOfOrigin}})}},
	{ILink3::OrderMassActionReport::ObjectType,                {Scoped("BZ"),  Columns({IdentityColumns, {Column::Instrument, Column::GlobexOrderId, Column::OrderRequestId, Column::BuySellIndicator, Column::OrderType, Column::OrderQualifier, Column::CountryOfOrigin, Column::ProcessedEntries}})}},
};

// Order Flow IDs: the audit trail's own key linking every message of one order, unique per order
// within the file. A ClOrdID names an order for its life, so the flow is the ClOrdID with an
// ordinal: a certification program restarts its numbering on every run, so one day's file can see a
// client order id twice (production ids carry a clock generation and never repeat). A NewOrderSingle
// opens a new flow; every other message joins the id's current one, opened on first sight when the
// order predates the day. A request's OrderRequestID is remembered so a Business Reject, which
// names only that, still finds its order.
class OrderFlows
{
	std::map<std::string, uint32_t> _flowsOpened;                  // ClOrdID -> how many flows it has opened
	std::map<std::string, std::string> _flowByOrderRequestId;

public:
	// The flow this message belongs to, or blank when nothing on it names an order.
	std::string FlowOf(const LoggedMessage& message)
	{
		// Step 1: A Business Reject names the rejected request, not the order.
		if (!message.Has("ClOrdID"))
		{
			const auto flow = _flowByOrderRequestId.find(message.Number<uint64_t>("BusinessRejectRefID"));
			return flow == _flowByOrderRequestId.end() ? "" : flow->second;
		}

		// Step 2: A new order opens a flow; anything else joins the current one, opening it if this is the first sight of the id.
		const std::string clientOrderId = message.Text("ClOrdID");
		uint32_t& opened = _flowsOpened[clientOrderId];
		if (message.ObjectType() == ILink3::NewOrderSingle::ObjectType || opened == 0)
			++opened;
		const std::string flow = clientOrderId + "-" + std::to_string(opened);

		// Step 3: Remember the flow by the request id our own requests carry, for the Business Reject case.
		if (message.SentToCme())
			_flowByOrderRequestId[message.Number<uint64_t>("OrderRequestID")] = flow;
		return flow;
	}
};

// The day's audit trail for one environment: every configured gateway's wire log for the date,
// read back, kept to the message types with rows, contracts named by symbol from the catalog given,
// ordered as the system processed them, and written as the CSV.
class AuditTrailWriter
{
	ILink3::ILink3Config _config;
	Symbols _symbols;
	OrderFlows _orderFlows;

public:
	AuditTrailWriter(const ILink3::ILink3Config& config, Symbols symbols) : _config(config), _symbols(std::move(symbols)) {}

	// One gateway's messages from one UTC day's log, in log order (a gateway without traffic that day has no file); one message per non-blank line.
	std::vector<LoggedMessage> ReadLog(int32_t marketSegmentId, Tools::Timestamp date) const
	{
		std::vector<LoggedMessage> messages;
		std::ifstream log(ILink3::GetLogDirectoryPath(_config.Environment, marketSegmentId) / (date.ToDateString() + ".log"));
		for (std::string line; std::getline(log, line);)
			if (!line.empty())
				messages.push_back(LoggedMessage::Parse(line, marketSegmentId, _symbols));
		return messages;
	}

	// Every gateway's messages for the UTC date, in the order of their Sending Timestamps column (the clock the file shows, so it runs sequentially; ours at send, CME's at send for what we received).
	std::vector<LoggedMessage> ReadDay(Tools::Timestamp date) const
	{
		std::vector<LoggedMessage> messages;
		for (const ILink3::MarketSegment& segment : _config.MarketSegments)
			for (LoggedMessage& message : ReadLog(segment.MarketSegmentID, date))
				messages.push_back(std::move(message));
		SortBySendingTime(messages);
		return messages;
	}

	// One gateway's messages whose Sending Timestamp lies inside a time window, in log order, gathered from every UTC day's log the window touches.
	std::vector<LoggedMessage> ReadWindow(int32_t marketSegmentId, Tools::Timestamp open, Tools::Timestamp close) const
	{
		std::vector<LoggedMessage> messages;
		for (Tools::Timestamp date = open.Date(); date <= close.Date(); date = date.AddDays(1))
			for (LoggedMessage& message : ReadLog(marketSegmentId, date))
				if (const int64_t at = message.SendingTime(); at >= open.NanosSinceEpoch && at < close.NanosSinceEpoch)
					messages.push_back(std::move(message));
		return messages;
	}

	// The party registrations (the CX messages) a set of messages reference, found on the Service Gateway's logs: within the window first, then day by day back to the trading week's open, since the production server registers once at startup. Each is returned once; one not found is reported on stderr.
	std::vector<LoggedMessage> ReferencedRegistrations(const std::vector<LoggedMessage>& messages, Tools::Timestamp open, Tools::Timestamp close) const
	{
		// Step 1: The ids referenced by the messages the file renders — a registration defines its id rather than referencing it, and a message without a row, such as a party details query, names no registration; id 0 is an on-demand definition sent inline on the order session itself.
		std::vector<std::string> wanted;
		for (const LoggedMessage& message : messages)
			if (const std::string id = message.Number<uint64_t>("PartyDetailsListReqID"); MessageKinds.contains(message.ObjectType()) && message.ObjectType() != ILink3::PartyDetailsDefinitionRequest::ObjectType && !id.empty() && id != "0" && std::find(wanted.begin(), wanted.end(), id) == wanted.end())
				wanted.push_back(id);

		// Step 2: Less the ids whose registration the file already holds — the Service Gateway's own window, when it is among the sampled segments (every configured one is, for "all").
		for (const LoggedMessage& message : messages)
			if (message.ObjectType() == ILink3::PartyDetailsDefinitionRequest::ObjectType)
				std::erase(wanted, message.Number<uint64_t>("PartyDetailsListReqID"));

		// Step 3: Search the Service Gateway's logs from the window's last day back to the week's open, keeping the registration that defined each id.
		std::vector<LoggedMessage> registrations;
		const Tools::Timestamp weekOpen = Server::CmeWeekOpen(open);
		for (Tools::Timestamp date = close.Date(); !wanted.empty() && date >= weekOpen.Date(); date = date.AddDays(-1))
			for (LoggedMessage& message : ReadLog(_config.ServiceGatewayMarketSegmentID, date))
			{
				if (message.ObjectType() != ILink3::PartyDetailsDefinitionRequest::ObjectType)
					continue;
				const auto id = std::find(wanted.begin(), wanted.end(), message.Number<uint64_t>("PartyDetailsListReqID"));
				if (id == wanted.end())
					continue;
				wanted.erase(id);
				registrations.push_back(std::move(message));
			}
		for (const std::string& id : wanted)
			std::cerr << "AuditTrail: no registration found for party details list id " << id << " back to the week's open\n";
		return registrations;
	}

	// The message's audit rows: none for a type the spec does not list, one otherwise, or one per cancelled order for a mass action report.
	std::vector<Row> RowsOf(const LoggedMessage& message)
	{
		// Step 1: Only listed message types have rows.
		const auto kind = MessageKinds.find(message.ObjectType());
		if (kind == MessageKinds.end())
			return {};

		// Step 2: The kind's columns from their sources; the four the message cannot supply come from here.
		Row row;
		for (Column column : kind->second.Columns)
			if (const auto source = ColumnSources.find(column); source != ColumnSources.end())
				row[column] = source->second(message);
		row[Column::MessageDirection] = message.SentToCme() ? "TO CME" : "FROM CME";
		row[Column::SessionId] = _config.SessionID.ToString();
		row[Column::MessageType] = kind->second.MessageType(message);
		if (std::find(kind->second.Columns.begin(), kind->second.Columns.end(), Column::OrderFlowId) != kind->second.Columns.end())
			row[Column::OrderFlowId] = _orderFlows.FlowOf(message);

		// Step 3: A mass action report is decomposed: the same row once per cancelled order, naming that order; a report that cancelled nothing keeps its one row.
		std::vector<Row> rows;
		if (message.ObjectType() == ILink3::OrderMassActionReport::ObjectType)
			for (const LoggedMessage& cancelled : message.Group("NoAffectedOrders"))
			{
				row[Column::GlobexOrderId] = cancelled.Number<uint64_t>("AffectedOrderID");
				rows.push_back(row);
			}
		if (rows.empty())
			rows.push_back(row);
		return rows;
	}

	// The whole UTC day, every gateway, as CSV: the header, then every row.
	void Write(Tools::Timestamp date, std::ostream& out)
	{
		WriteRows(ReadDay(date), out);
	}

	// The production sample for one trade date and the iLink session: the market segments given (every configured one when none), plus the registrations their messages reference, all in one time order so the timestamps run sequentially (a registration from an earlier day falls first by itself).
	void WriteProductionSample(Tools::Timestamp tradeDate, std::vector<int32_t> marketSegmentIds, std::ostream& out)
	{
		const auto [open, close] = Server::CmeTradeDateWindow(tradeDate);
		if (marketSegmentIds.empty())
			for (const ILink3::MarketSegment& segment : _config.MarketSegments)
				marketSegmentIds.push_back(segment.MarketSegmentID);
		std::vector<LoggedMessage> messages;
		for (const int32_t marketSegmentId : marketSegmentIds)
			for (LoggedMessage& message : ReadWindow(marketSegmentId, open, close))
				messages.push_back(std::move(message));
		for (LoggedMessage& registration : ReferencedRegistrations(messages, open, close))
			messages.push_back(std::move(registration));
		SortBySendingTime(messages);
		WriteRows(messages, out);
	}

private:
	// The order the file shows: its Sending Timestamps column; equal stamps keep log order.
	static void SortBySendingTime(std::vector<LoggedMessage>& messages)
	{
		std::stable_sort(messages.begin(), messages.end(), [](const LoggedMessage& a, const LoggedMessage& b) { return a.SendingTime() < b.SendingTime(); });
	}

	// The header, then every row of every message, as CSV; each file numbers its order flows from the start.
	void WriteRows(const std::vector<LoggedMessage>& messages, std::ostream& out)
	{
		_orderFlows = OrderFlows{};
		out << JoinCsv(ColumnNames) << '\n';
		for (const LoggedMessage& message : messages)
			for (const Row& row : RowsOf(message))
				out << row.ToCsvLine() << '\n';
	}
};

} // namespace AuditTrail
