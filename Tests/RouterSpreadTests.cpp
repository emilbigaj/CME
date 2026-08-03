// Offline unit test of the InstrumentRouter's spread path: it hands the router a synthetic
// ExecutionReportTradeSpread carrying a two-leg NoLegs group and checks that one spread order state
// and two leg fills come back — each leg fill booked to the leg's own instrument (the spread order
// id with only its instrument id overwritten, its generation kept as the back-link), priced in the
// leg's tick scale, signed by its LegSide. No network: the router's receive path never touches the
// gateway, so a null gateway is enough.
//
//   RouterSpreadTests   (no arguments)

#include "InstrumentRouter.hpp"
#include "SbeGroup.hpp"
#include "Order.hpp"

#include <cstdint>
#include <cstring>
#include <iostream>
#include <string>
#include <vector>

namespace
{
	int g_failures = 0;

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
	InstrumentRouter router(/*instrumentId*/ 7, /*securityId*/ 5000, /*gateway*/ nullptr, /*tickSize*/ 0.25, /*displayFactor*/ 0.01, "OP", "LOC");
	router.SetSpreadLegs(/*longSecurityId*/ 100, /*longInstrumentId*/ 3, 0.25, 0.01,
	                     /*shortSecurityId*/ 200, /*shortInstrumentId*/ 4, 0.25, 0.01);

	std::vector<Execution::Fill> fills;
	std::vector<Execution::OrderState> states;
	router.Fill = [&](const Execution::Fill& fill) { fills.push_back(fill); };
	router.OrderState = [&](const Execution::OrderState& state) { states.push_back(state); };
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
	root.Price.Mantissa = 20 * tickStep;   // the spread itself priced at 20 ticks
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

	// Step 4: Feed it and check the three events fall out.
	router.OnBusinessMessage(message);

	std::cout << "Leg fills:\n";
	Check("fill count", fills.size(), size_t{2});
	if (fills.size() == 2)
	{
		// Long leg: booked to instrument 3, +3 lots at 200 ticks, the spread's generation kept.
		Check("long leg instrument", fills[0].OrderHeader.OrderId.InstrumentId(), 3);
		Check("long leg generation", fills[0].OrderHeader.OrderId.Generation(), uint32_t{12345});
		Check("long leg ticks", fills[0].OrderProfile.Ticks, 200);
		Check("long leg quantity", fills[0].OrderProfile.Quantity, 3);
		// Short leg: booked to instrument 4, -3 lots at 180 ticks.
		Check("short leg instrument", fills[1].OrderHeader.OrderId.InstrumentId(), 4);
		Check("short leg ticks", fills[1].OrderProfile.Ticks, 180);
		Check("short leg quantity", fills[1].OrderProfile.Quantity, -3);
	}

	std::cout << "Spread order state:\n";
	Check("state count", states.size(), size_t{1});
	if (states.size() == 1)
	{
		Check("spread instrument", states[0].OrderHeader.OrderId.InstrumentId(), 7);
		Check("spread status done", static_cast<int>(states[0].OrderStateStatus), static_cast<int>(Execution::OrderStateStatus::Done));
		Check("spread ticks", states[0].OrderProfile.Ticks, 20);
		Check("spread filled", states[0].QuantityFilled, 3);
	}

	std::cout << (g_failures == 0 ? "\nPASS\n" : "\nFAIL\n");
	return g_failures == 0 ? 0 : 1;
}
