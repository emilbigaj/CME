// Offline unit test of the InstrumentRouter's spread path: it hands the router a synthetic
// ExecutionReportTradeSpread carrying a two-leg NoLegs group and checks that one event comes back:
// the spread order state with three fills in booking order — the spread's own, then each leg's —
// and no state on its own — each leg fill booked to the leg's own instrument (the spread order
// id with only its instrument id overwritten, its generation kept as the back-link), priced in the
// leg's tick scale, signed by its LegSide — every event carrying the report's arrival stamp, since the
// server keeps whatever stamp it is handed. Then a refusal the router makes itself, stamped when it is
// made rather than with the client's send time. No network: neither path touches the gateway, so a null
// gateway is enough.
//
//   RouterSpreadTests   (no arguments)

#include "InstrumentRouter.hpp"
#include "SbeGroup.hpp"
#include "Order.hpp"

#include <cmath>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <span>
#include <string>
#include <vector>

namespace
{
	int g_failures = 0;

	// Report one price comparison; prices are doubles off the wire, so nearness is the test.
	void CheckClose(const char* what, double actual, double expected)
	{
		if (std::abs(actual - expected) < 1e-9)
			std::cout << "  ok:   " << what << " = " << actual << "\n";
		else
		{
			std::cout << "  FAIL: " << what << " = " << actual << " (expected " << expected << ")\n";
			++g_failures;
		}
	}

	// Report one comparison; a mismatch fails the run.
	template <typename A, typename B>
	void Check(const char* what, const A& actual, const B& expected)
	{
		if (actual == static_cast<A>(expected))
			std::cout << "  ok:   " << what << " = " << actual << "\n";
		else
		{
			std::cout << "  FAIL: " << what << " = " << actual << " (expected " << expected << ")\n";
			++g_failures;
		}
	}
}

int main()
{
	using namespace ILink3;

	// Step 1: A spread router with its two legs — spread instrument 7 / SecurityID 5000, long leg
	// instrument 3 / SecurityID 100, short leg instrument 4 / SecurityID 200; every scale a 0.25
	// display tick at display factor 0.01, so one tick is 25e9 wire units.
	InstrumentRouter router(/*instrumentId*/ 7, /*securityId*/ 5000, /*gateway*/ nullptr, /*tickSize*/ 0.25, /*displayFactor*/ 0.01, /*algoOperatorId*/ "OP", /*manualOperatorId*/ "MANUAL", /*location*/ "LOC");
	router.SetSpreadLegs(/*longSecurityId*/ 100, /*longInstrumentId*/ 3, /*displayFactor*/ 0.01, /*shortSecurityId*/ 200, /*shortInstrumentId*/ 4, /*displayFactor*/ 0.01);

	std::vector<Execution::Fill> fills;
	std::vector<Execution::OrderState> states;
	// A spread trade is one event: the spread order state with its fills; no state arrives on its own.
	std::vector<Execution::OrderState> loneStates;
	router.Fill = [&](const Execution::OrderState& state, std::span<Execution::Fill> eventFills)
	{
		states.push_back(state);
		fills.insert(fills.end(), eventFills.begin(), eventFills.end());
	};
	router.OrderState = [&](const Execution::OrderState& state) { loneStates.push_back(state); };
	router.OrderRejected = [&](const Execution::OrderRejected&, const std::string&) { std::cout << "  FAIL: unexpected reject\n"; ++g_failures; };

	// Step 2: The spread order whose fills we expect back — instrument 7, generation 12345.
	Execution::OrderId spreadOrderId{};
	spreadOrderId.LocalIndex(2).ClientId(3).StrategyId(3).InstrumentId(7).Generation(12345);

	// Step 3: The wire message: root block, empty NoFills, a two-leg NoLegs, empty NoOrderEvents.
	const int64_t tickStep = 25'000'000'000LL;   // 0.25 / 0.01 * 1e9
	ExecutionReportTradeSpread root{};
	SetClientOrderId(root.ClOrdID, spreadOrderId.ClientOrderId);
	root.SecurityID = 5000;
	root.OrderID = 99;
	root.Price.Mantissa = 20 * tickStep;   // the spread itself priced at 20 ticks (5.00 conventional)
	root.LastPx.Mantissa = 20 * tickStep;  // and traded there
	root.OrderQty = 3;
	root.LastQty = 3;
	root.CumQty = 3;
	root.LeavesQty = 0;                    // nothing left -> the spread order is Done
	root.Side = SideReq::Buy;
	root.AggressorIndicator = BooleanFlag::True;
	root.TransactTime = 1;

	ExecutionReportTradeSpread_NoLegs legs[2]{};
	legs[0].LegSecurityID = 100;           // the long leg — bought, at 200 ticks
	legs[0].LegLastPx.Mantissa = 200 * tickStep;
	legs[0].LegLastQty = 3;
	legs[0].LegSide = SideReq::Buy;
	legs[0].LegTradeID = 7001;
	legs[1].LegSecurityID = 200;           // the short leg — sold, at 180 ticks
	legs[1].LegLastPx.Mantissa = 180 * tickStep;
	legs[1].LegLastQty = 3;
	legs[1].LegSide = SideReq::Sell;
	legs[1].LegTradeID = 7002;

	alignas(8) uint8_t buffer[512]{};
	std::memcpy(buffer, &root, sizeof(root));
	size_t offset = ExecutionReportTradeSpread::BlockLength;
	offset += Sbe::WriteGroup<ExecutionReportTradeSpread_NoFills>(buffer + offset, nullptr, 0);
	offset += Sbe::WriteGroup<ExecutionReportTradeSpread_NoLegs>(buffer + offset, legs, 2);
	offset += Sbe::WriteGroup<ExecutionReportTradeSpread_NoOrderEvents>(buffer + offset, nullptr, 0);

	FramedMessage message{};
	message.TemplateId = ExecutionReportTradeSpread::TemplateId;
	message.BlockLength = ExecutionReportTradeSpread::BlockLength;
	message.Body = buffer;
	message.TotalLength = offset;
	message.NicTimestamp = Tools::Timestamp(1'790'000'000'123'456'789LL);   // the arrival the gateway stamped

	// Step 4: Feed it and check the three events fall out.
	router.OnBusinessMessage(message);

	std::cout << "Fills (booking order):\n";
	Check("fill count", fills.size(), size_t{3});
	if (fills.size() == 3)
	{
		// The spread's own fill first: instrument 7, +3 units at 5.00 (20 ticks of 0.25).
		Check("spread fill instrument", fills[0].OrderHeader.OrderId.InstrumentId(), 7);
		Check("spread fill quantity", fills[0].Quantity, 3);
		CheckClose("spread fill price", fills[0].Price, 5.0);
		Check("spread fill id", fills[0].FillId, uint64_t{0});
		// Long leg: booked to instrument 3, +3 lots at 50.00 (200 ticks), the spread's generation kept.
		Check("long leg instrument", fills[1].OrderHeader.OrderId.InstrumentId(), 3);
		Check("long leg generation", fills[1].OrderHeader.OrderId.Generation(), uint32_t{12345});
		CheckClose("long leg price", fills[1].Price, 50.0);
		Check("long leg quantity", fills[1].Quantity, 3);
		Check("long leg fill id", fills[1].FillId, uint64_t{7001});
		// Short leg: booked to instrument 4, -3 lots at 45.00 (180 ticks).
		Check("short leg instrument", fills[2].OrderHeader.OrderId.InstrumentId(), 4);
		CheckClose("short leg price", fills[2].Price, 45.0);
		Check("short leg quantity", fills[2].Quantity, -3);
		Check("short leg fill id", fills[2].FillId, uint64_t{7002});
	}

	std::cout << "Spread order state:\n";
	Check("event count", states.size(), size_t{1});
	Check("lone state count", loneStates.size(), size_t{0});
	if (states.size() == 1)
	{
		Check("spread instrument", states[0].OrderHeader.OrderId.InstrumentId(), 7);
		Check("spread status done", static_cast<int>(states[0].OrderStateStatus), static_cast<int>(Execution::OrderStateStatus::Done));
		Check("spread ticks", states[0].OrderProfile.Ticks, 20);
		Check("spread filled", states[0].QuantityFilled, 3);
	}

	std::cout << "Arrival stamps (the report's, on the state and every fill):\n";
	if (states.size() == 1)
		Check("state stamp", states[0].OrderHeader.NicTimestamp.NanosSinceEpoch, message.NicTimestamp.NanosSinceEpoch);
	for (const Execution::Fill& fill : fills)
		Check("fill stamp", fill.OrderHeader.NicTimestamp.NanosSinceEpoch, message.NicTimestamp.NanosSinceEpoch);

	// Step 5: A target the router refuses itself (an auction time in force has no Globex equivalent), sent with an old client stamp: the rejection is stamped when it is made.
	std::cout << "Router refusal:\n";
	std::vector<Execution::OrderRejected> rejections;
	router.OrderRejected = [&](const Execution::OrderRejected& orderRejected, const std::string&) { rejections.push_back(orderRejected); };
	Execution::OrderTarget orderTarget{};
	orderTarget.OrderHeader.OrderId = spreadOrderId;
	orderTarget.OrderHeader.Seq = 4;
	orderTarget.OrderHeader.NicTimestamp = Tools::Timestamp(1'000'000'000LL);   // the client's send time
	orderTarget.OrderTargetAction = Execution::OrderTargetAction::Create;
	orderTarget.TimeInForce = Execution::TimeInForce::OpeningAuction;
	const Tools::Timestamp beforeRefusal = Tools::Timestamp::UtcNow();
	router.OnOrderTarget(orderTarget);
	Check("rejection count", rejections.size(), size_t{1});
	if (rejections.size() == 1)
	{
		Check("rejected order", static_cast<uint64_t>(rejections[0].OrderHeader.OrderId), static_cast<uint64_t>(spreadOrderId));
		Check("rejected seq", rejections[0].OrderHeader.Seq, 4);
		Check("stamped when refused", rejections[0].OrderHeader.NicTimestamp.NanosSinceEpoch >= beforeRefusal.NanosSinceEpoch, true);
	}

	std::cout << (g_failures == 0 ? "\nPASS\n" : "\nFAIL\n");
	return g_failures == 0 ? 0 : 1;
}
