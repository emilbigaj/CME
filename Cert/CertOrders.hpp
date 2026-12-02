#pragma once

// Order-test support for the certification programs: find the portal-locked instrument in the
// staged weekly secdef, price a limit that rests inside today's band, pre-register the party
// card on the Service Gateway, and hold polling windows while every business reply prints as
// evidence for the portal's Yes/No steps. All trading goes through the production
// MarketSegmentGateway.

#include <algorithm>
#include "CertProgram.hpp"
#include "MarketSegmentGateway.hpp"
#include "SecDefFile.hpp"
#include "Timestamp.hpp"
#include "Wire.hpp"

#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace Cert
{

// One instrument ready to trade: its identity plus a limit price resting inside today's band.
struct RestingInstrument
{
	int32_t SecurityId = 0;
	int32_t MarketSegmentId = 0;
	std::string Symbol;
	double PriceDisplay = 0.0;
	int64_t PriceMantissa = 0;        // the wire price of a RESTING buy: Globex units as a PRICE9 mantissa
	int64_t MarketableMantissa = 0;   // the wire price of a MARKETABLE buy — the daily high limit, crossing whatever the engine's book shows
	int64_t MarketableSellMantissa = 0;   // the wire price of a MARKETABLE sell — the daily low limit, crossing any resting bid
	int64_t TickMantissa = 0;         // one tick in the same wire units, for the price-changing tests
	int32_t Channel = 0;              // the market-data channel carrying it, for a live look at its band and book
	double DisplayFactor = 1.0;       // display price = Globex wire price x this
};

// Look the portal-locked contract up (exchange symbol, or SecurityID when all digits) and price a
// resting buy. The dynamic band hugs the last trade but can never sit below the daily low limit,
// so low-limit-plus-a-few-ticks is inside every band and too deep to fill by accident.
inline RestingInstrument FindRestingInstrument(const std::filesystem::path& secdefPath, const std::string& symbolOrId)
{
	// Step 1: Load the file and find the instrument either way the caller named it.
	SecDef::SecDefFile secdef = SecDef::SecDefFile::Load(secdefPath);
	const bool isId = !symbolOrId.empty() && symbolOrId.find_first_not_of("0123456789") == std::string::npos;
	const SecDef::SecDef* instrument = isId ? secdef.GetBySecurityId(std::stoi(symbolOrId)) : secdef.GetBySymbol(symbolOrId);
	if (instrument == nullptr)
		throw std::runtime_error("CertOrders: instrument '" + symbolOrId + "' not in " + secdefPath.string());

	// Step 2: Price just above the daily low limit and convert to the wire's PRICE9 mantissa.
	const double tickSize = instrument->InstrumentHeader256.AsInstrumentHeader().TickSize;
	const double anchor = instrument->LowLimitPrice > 0.0 ? instrument->LowLimitPrice : (instrument->LowLimitPrice + instrument->HighLimitPrice) / 2.0;
	RestingInstrument resting;
	resting.SecurityId = instrument->SecurityID();
	resting.MarketSegmentId = instrument->MarketSegmentID;
	resting.Symbol = symbolOrId;
	resting.PriceDisplay = (std::floor(anchor / tickSize) + 4.0) * tickSize;
	resting.PriceMantissa = std::llround(resting.PriceDisplay / instrument->DisplayFactor()) * 1'000'000'000LL;
	// The engine fills by script, not by book, but only an order that could trade in its simulator draws a fill: a buy at the daily high limit crosses anything.
	const double marketable = instrument->HighLimitPrice > 0.0 ? instrument->HighLimitPrice : instrument->ReferencePrice;
	resting.MarketableMantissa = std::llround(marketable / instrument->DisplayFactor()) * 1'000'000'000LL;
	const double marketableSell = instrument->LowLimitPrice > 0.0 ? instrument->LowLimitPrice : instrument->ReferencePrice;
	resting.MarketableSellMantissa = std::llround(marketableSell / instrument->DisplayFactor()) * 1'000'000'000LL;
	resting.TickMantissa = std::llround(tickSize / instrument->DisplayFactor() * 1'000'000'000.0);
	resting.Channel = instrument->Channel;
	resting.DisplayFactor = instrument->DisplayFactor();
	std::cout << "Instrument " << symbolOrId << " (SecurityID " << resting.SecurityId << ") on segment " << resting.MarketSegmentId
	          << ": resting buy at " << resting.PriceDisplay << ", marketable buy at " << marketable << " (band [" << instrument->LowLimitPrice << ", " << instrument->HighLimitPrice << "])\n";
	return resting;
}

// The common opening of an order test: require the locked-instrument argument, set the keep-alive
// pace, wait the head start, and resolve the instrument. False means the argument is missing.
inline bool BeginOrderTest(ILink3::ILink3Config& config, const std::vector<std::string>& extraArgs, int waitSeconds, uint16_t keepAliveMs, RestingInstrument& instrument)
{
	if (extraArgs.empty())
	{
		std::cerr << "pass the portal-locked instrument as the 4th argument (exchange symbol or SecurityID)\n";
		return false;
	}
	config.KeepAliveIntervalMs = keepAliveMs;
	instrument = FindRestingInstrument(ILink3::FindNewestSecDefPath(config.Environment), extraArgs[0]);
	std::cout << "Waiting " << waitSeconds << "s (START TEST must already be clicked)...\n";
	std::this_thread::sleep_for(std::chrono::seconds(waitSeconds));
	return true;
}

// Pre-register the party card on the Service Gateway; returns the registered id (0 means the
// registration failed and orders fall back to on-demand parties).
inline uint64_t RegisterParties(const ILink3::ILink3Config& config, ILink3::CmeLoggerManager& loggerManager)
{
	if (config.ServiceGatewayMarketSegmentID == 0)
		return 0;
	ILink3::CmeLogger& serviceLogger = loggerManager.NewLogger(config.Environment, config.ServiceGatewayMarketSegmentID);
	ILink3::MarketSegmentGateway serviceGateway(config, config.ServiceGatewayMarketSegmentID, &serviceLogger);
	serviceGateway.Connect();
	uint64_t partyDetailsListId = 0;
	if (serviceGateway.Logon() && serviceGateway.RegisterPartyDetails())
		partyDetailsListId = serviceGateway.PartyDetailsListId();
	serviceGateway.Disconnect();
	std::cout << (partyDetailsListId != 0 ? "Parties pre-registered on the Service Gateway.\n" : "Party pre-registration FAILED; orders fall back to on-demand.\n");
	return partyDetailsListId;
}

// Prints every business reply as evidence, counts them by kind, and remembers the venue's order id
// from each New Order acknowledgment, for the tests that then modify or cancel by tag 37.
struct ReportPrinter
{
	uint64_t LastOrderId = 0;
	int FillCount = 0;           // trade reports seen (outright, spread, and spread leg), the signal a gap scenario is watching for
	int ReplayedFillCount = 0;   // outright fills that came back in a retransmission: proof a gap was recovered, whatever the session state between polls
	std::map<uint16_t, int> ReceivedByTemplateId;   // how many of each report kind have arrived, for a scenario waiting on a particular one
	std::map<std::string, int> FillsByClientOrderId;             // how many outright or spread fills each order has had, for a scenario watching one order among several
	std::map<std::string, uint32_t> LeavesQtyByClientOrderId;    // what each order's last outright or spread fill left working: non-zero means partially filled and still resting

	// How many fills an order has had, and what its last one left working.
	int FillsOf(uint64_t clientOrderId) const { const auto fills = FillsByClientOrderId.find(std::to_string(clientOrderId)); return fills == FillsByClientOrderId.end() ? 0 : fills->second; }
	uint32_t LeavesQtyOf(uint64_t clientOrderId) const { const auto leaves = LeavesQtyByClientOrderId.find(std::to_string(clientOrderId)); return leaves == LeavesQtyByClientOrderId.end() ? 0 : leaves->second; }

	// How many reports of one kind have arrived.
	int Received(uint16_t templateId) const
	{
		const auto count = ReceivedByTemplateId.find(templateId);
		return count == ReceivedByTemplateId.end() ? 0 : count->second;
	}

	// One more fill for an order, and what it left working.
	void RecordFill(const std::string& clientOrderId, uint32_t leavesQty)
	{
		++FillsByClientOrderId[clientOrderId];
		LeavesQtyByClientOrderId[clientOrderId] = leavesQty;
	}

	void operator()(const ILink3::FramedMessage& message)
	{
		std::cout << "CME: " << ILink3::ToObjectType(message.TemplateId) << ": " << ILink3::ToJsonLine(message.TemplateId, message.Body) << "\n";
		++ReceivedByTemplateId[message.TemplateId];
		if (message.TemplateId == ILink3::ExecutionReportNew::TemplateId)
			LastOrderId = message.As<ILink3::ExecutionReportNew>()->OrderID;
		if (message.TemplateId == ILink3::ExecutionReportTradeOutright::TemplateId || message.TemplateId == ILink3::ExecutionReportTradeSpread::TemplateId || message.TemplateId == ILink3::ExecutionReportTradeSpreadLeg::TemplateId)
			++FillCount;
		if (message.TemplateId == ILink3::ExecutionReportTradeOutright::TemplateId && message.As<ILink3::ExecutionReportTradeOutright>()->PossRetransFlag == ILink3::BooleanFlag::True)
			++ReplayedFillCount;
		if (message.TemplateId == ILink3::ExecutionReportTradeOutright::TemplateId)
			RecordFill(message.As<ILink3::ExecutionReportTradeOutright>()->ClOrdID.ToString(), message.As<ILink3::ExecutionReportTradeOutright>()->LeavesQty);
		if (message.TemplateId == ILink3::ExecutionReportTradeSpread::TemplateId)
			RecordFill(message.As<ILink3::ExecutionReportTradeSpread>()->ClOrdID.ToString(), message.As<ILink3::ExecutionReportTradeSpread>()->LeavesQty);
	}
};

// Wire the evidence printer in, log on, and attach the party card the caller registered once for
// the whole program. The production paced reconnect does the connecting: it rides out the venue's
// brief refusal of new connections after a recent Terminate, and drains any recovery replay
// before handing the session over. False when no session came up within 30 seconds.
inline bool OpenTradingSession(ILink3::MarketSegmentGateway& gateway, ReportPrinter& printer, uint64_t partyDetailsListId)
{
	gateway.BusinessMessage = [&printer](const ILink3::FramedMessage& message) { printer(message); };
	const int64_t start = Tools::Timestamp::UtcNow().NanosSinceEpoch;
	while (!gateway.MaybeReconnect(partyDetailsListId))
		if (Tools::Timestamp::UtcNow().NanosSinceEpoch - start > 30'000'000'000LL)
			return false;
	return true;
}

// Poll for this many seconds (the evidence printer reports whatever arrives); false when the session died.
inline bool PollFor(ILink3::MarketSegmentGateway& gateway, int seconds)
{
	const int64_t start = Tools::Timestamp::UtcNow().NanosSinceEpoch;
	while (Tools::Timestamp::UtcNow().NanosSinceEpoch - start < static_cast<int64_t>(seconds) * 1'000'000'000LL)
	{
		if (gateway.State() == ILink3::SessionState::Disconnected)
			return false;
		gateway.Poll();
	}
	return true;
}

// Poll until the condition holds, or the seconds run out; true only when it held (false when the session died or time ran out).
template <class Condition>
bool PollUntil(ILink3::MarketSegmentGateway& gateway, int seconds, Condition condition)
{
	const int64_t deadline = Tools::Timestamp::UtcNow().NanosSinceEpoch + static_cast<int64_t>(seconds) * 1'000'000'000LL;
	while (!condition())
	{
		if (gateway.State() == ILink3::SessionState::Disconnected || Tools::Timestamp::UtcNow().NanosSinceEpoch >= deadline)
			return false;
		gateway.Poll();
	}
	return true;
}

// Submit one limit order at an explicit wire price and give the venue a window to respond; the client order id doubles as the order request id.
inline bool SubmitLimitAt(ILink3::MarketSegmentGateway& gateway, const ILink3::ILink3Config& config, const RestingInstrument& instrument, ILink3::SideReq side, uint32_t quantity, int64_t priceMantissa, ILink3::TimeInForce timeInForce, uint64_t clientOrderId, int pollSeconds, bool manual = false)
{
	std::cout << "\nSubmitting limit " << (side == ILink3::SideReq::Sell ? "sell" : "buy") << " (clOrdId " << clientOrderId << ", quantity " << quantity << ", price " << static_cast<double>(priceMantissa) * 1e-9 * instrument.DisplayFactor << (manual ? ", manual" : "") << ")...\n";
	if (!gateway.SendOrder(ILink3::NewLimitOrder(instrument.SecurityId, side, quantity, priceMantissa, timeInForce, clientOrderId, manual ? config.Parties.ManualOperatorId : config.Parties.AlgoOperatorId, /*partyDetailsListReqId*/ 0, /*orderRequestId*/ clientOrderId, config.Parties.Location, manual)))
		return false;
	return PollFor(gateway, pollSeconds);
}

// Submit one limit buy for the instrument — resting by default, marketable when the script expects a
// fill — at the price the instrument's band gives that intent.
inline bool SubmitLimit(ILink3::MarketSegmentGateway& gateway, const ILink3::ILink3Config& config, const RestingInstrument& instrument, uint32_t quantity, ILink3::TimeInForce timeInForce, uint64_t clientOrderId, int pollSeconds, bool manual = false, bool marketable = false, ILink3::SideReq side = ILink3::SideReq::Buy)
{
	const int64_t priceMantissa = !marketable ? instrument.PriceMantissa : side == ILink3::SideReq::Sell ? instrument.MarketableSellMantissa : instrument.MarketableMantissa;
	return SubmitLimitAt(gateway, config, instrument, side, quantity, priceMantissa, timeInForce, clientOrderId, pollSeconds, manual);
}

// The shared shape of the gap-and-recovery order tests: log on with pre-registered parties,
// submit `orderCount` limit orders for the locked instrument, then hold the session while the
// venue gaps the stream and the gateway's recovery digs it back out (RetransmitRequests,
// holdback, Sequence gap fill on Not Applied — all production machinery). Passing means the
// session is Established with no recovery outstanding at the end.
inline int RunOrderGapScenario(ILink3::ILink3Config config, int32_t marketSegmentId, ILink3::CmeLoggerManager& loggerManager, ILink3::CmeLogger& logger, int waitSeconds, const std::vector<std::string>& extraArgs,
	uint32_t orderCount, uint32_t quantity, ILink3::TimeInForce timeInForce, uint16_t keepAliveMs, int holdSeconds, int orderSpacingSeconds = 1)
{
	// Step 1: The common opening, then a session with the evidence printer.
	RestingInstrument instrument;
	if (!BeginOrderTest(config, extraArgs, waitSeconds, keepAliveMs, instrument))
		return 2;
	if (instrument.MarketSegmentId != marketSegmentId)
	{
		std::cerr << "instrument " << instrument.Symbol << " lives on segment " << instrument.MarketSegmentId << ", not " << marketSegmentId << "\n";
		return 2;
	}
	const uint64_t partyDetailsListId = RegisterParties(config, loggerManager);
	ILink3::MarketSegmentGateway gateway(config, marketSegmentId, &logger);
	ReportPrinter printer;
	if (!OpenTradingSession(gateway, printer, partyDetailsListId))
		return 1;

	// Step 2: Submit the orders spaced apart so the venue scripts each one separately — fired together, two
	// intended holdbacks merge into one gap; marketable, since every gap script fills them. A trailing "sell"
	// argument sends marketable sells (at the low limit) instead of buys, to probe the engine's other side.
	const ILink3::SideReq side = extraArgs.size() > 1 && extraArgs[1] == "sell" ? ILink3::SideReq::Sell : ILink3::SideReq::Buy;
	std::cout << (side == ILink3::SideReq::Sell ? "Sending marketable SELLS at the low limit.\n" : "");
	for (uint32_t i = 0; i < orderCount; ++i)
		if (!SubmitLimit(gateway, config, instrument, quantity, timeInForce, 1000 + i, /*pollSeconds*/ orderSpacingSeconds, /*manual*/ false, /*marketable*/ true, side))
			return 1;

	// Step 3: Hold while the venue gaps the stream and the gateway recovers it: the hold ends once a
	// replayed fill has reached us and the session is back to Established with nothing owed — or at
	// holdSeconds, the run's length. A replayed fill is the proof of recovery; the Recovering state is
	// not, since a whole recovery can start and finish inside one poll. The session must end caught up.
	std::cout << "\nOrders sent; holding while the gateway recovers the gap and its fill reaches us (up to " << holdSeconds << "s; Ctrl+C to stop)...\n";
	const int64_t holdDeadline = Tools::Timestamp::UtcNow().NanosSinceEpoch + static_cast<int64_t>(holdSeconds) * 1'000'000'000LL;
	while (true)
	{
		if (gateway.State() == ILink3::SessionState::Disconnected)
			return 1;
		gateway.Poll();
		if (printer.ReplayedFillCount > 0 && gateway.State() == ILink3::SessionState::Established && !gateway.IsClientBehindExchangeInboundSeqNum())
			break;
		if (Tools::Timestamp::UtcNow().NanosSinceEpoch >= holdDeadline)
		{
			std::cout << "Hold over: " << printer.FillCount << " fill(s) arrived, " << printer.ReplayedFillCount << " of them replayed; recovery " << (gateway.IsClientBehindExchangeInboundSeqNum() ? "still" : "not") << " outstanding.\n";
			break;
		}
	}
	if (gateway.State() != ILink3::SessionState::Established || gateway.IsClientBehindExchangeInboundSeqNum())
	{
		std::cout << "Session did not resolve the gap (state not Established or recovery still outstanding).\n";
		return 1;
	}
	if (printer.FillCount == 0)
		std::cout << "WARNING: recovery resolved but no fill arrived within " << holdSeconds << "s; the venue may not have scripted one this attempt.\n";

	// Step 3b: The scripted Sequence exchange — ours, CME's within its interval, ours again — sent on demand rather than waited for.
	std::cout << "Recovered; Sequence exchange...\n";
	gateway.SendSequence();
	if (!PollFor(gateway, keepAliveMs / 1000 + 3))
		return 1;
	gateway.SendSequence();
	if (!PollFor(gateway, 2))
		return 1;

	// Step 4: The scripted steps are done; close the binding cleanly.
	std::cout << "\n(scripted steps done; closing the binding cleanly)\n";
	gateway.Disconnect("certification");
	std::cout << "\nALL STEPS COMPLETE — check the portal's step list.\n";
	return 0;
}

} // namespace Cert
