// AutoCert+ test "Multiple Cancel Replace for Pre-Registered Format": modify a working order
// several ways — quantity only (keeps book priority), price only, and both. The portal's steps:
//   1. submit a limit Day order              2. receive Execution Report - New Order
//   3. replace changing the QUANTITY         4. receive Execution Report - Modify
//   5. replace changing the PRICE            6. receive Execution Report - Modify
//   7. replace changing PRICE and QUANTITY   8. receive Execution Report - Modify
//   9. receive Execution Report - Trade Outright         (the venue fills the final shape)
// The replaces reference the venue's own order id (tag 37) captured from the acknowledgment —
// the without-OrderID flavor is its own test.
//
//   MultipleCancelReplace [settings.json] [seg=99] [wait=15] <lockedInstrument>

#include "CertOrders.hpp"

// Run the scripted scenario; returns the process exit code.
static int Run(ILink3::ILink3Config config, int32_t marketSegmentId, ILink3::CmeLoggerManager& loggerManager, ILink3::CmeLogger& logger, int waitSeconds, const std::vector<std::string>& extraArgs)
{
	// Step 0: The common opening, the party card, and a session with the evidence printer.
	Cert::RestingInstrument instrument;
	if (!Cert::BeginOrderTest(config, extraArgs, waitSeconds, 30000, instrument))
		return 2;
	const uint64_t partyDetailsListId = Cert::RegisterParties(config, loggerManager);
	ILink3::MarketSegmentGateway gateway(config, marketSegmentId, &logger);
	Cert::ReportPrinter printer;
	if (!Cert::OpenTradingSession(gateway, printer, partyDetailsListId))
		return 1;

	// Steps 1-2: The order; the acknowledgment supplies the venue's order id for the replaces.
	Cert::Step(1, "limit Day order, quantity 2");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 2, ILink3::TimeInForce::Day, /*clientOrderId*/ 6001, /*pollSeconds*/ 10))
		return 1;
	if (printer.LastOrderId == 0)
	{
		std::cout << "No New Order acknowledgment arrived; nothing to replace.\n";
		return 1;
	}

	// Steps 3-8: Three replaces — quantity only, price only, then both — each acknowledged with a Modify.
	Cert::Step(3, "replace changing the quantity (2 -> 3)");
	if (!gateway.SendOrder(ILink3::NewReplace(instrument.SecurityId, ILink3::SideReq::Buy, printer.LastOrderId, /*quantity*/ 3, instrument.PriceMantissa, ILink3::TimeInForce::Day, /*clientOrderId*/ 6001, config.Parties.AlgoOperatorId, /*orderRequestId*/ 6002, config.Parties.Location)))
		return 1;
	if (!Cert::PollFor(gateway, 10))
		return 1;
	Cert::Step(5, "replace changing the price (one tick up)");
	if (!gateway.SendOrder(ILink3::NewReplace(instrument.SecurityId, ILink3::SideReq::Buy, printer.LastOrderId, /*quantity*/ 3, instrument.PriceMantissa + instrument.TickMantissa, ILink3::TimeInForce::Day, /*clientOrderId*/ 6001, config.Parties.AlgoOperatorId, /*orderRequestId*/ 6003, config.Parties.Location)))
		return 1;
	if (!Cert::PollFor(gateway, 10))
		return 1;
	Cert::Step(7, "replace changing price and quantity (two ticks up, 3 -> 4)");
	if (!gateway.SendOrder(ILink3::NewReplace(instrument.SecurityId, ILink3::SideReq::Buy, printer.LastOrderId, /*quantity*/ 4, instrument.PriceMantissa + 2 * instrument.TickMantissa, ILink3::TimeInForce::Day, /*clientOrderId*/ 6001, config.Parties.AlgoOperatorId, /*orderRequestId*/ 6004, config.Parties.Location)))
		return 1;

	// Step 9: The venue fills the final shape; hold for the Trade Outright.
	Cert::Step(9, "processing the venue-driven Modify and Trade Outright (printed as they arrive)");
	if (!Cert::PollFor(gateway, 30) || gateway.State() != ILink3::SessionState::Established)
		return 1;

	std::cout << "\n(scripted steps done; closing the binding cleanly)\n";
	gateway.Disconnect("certification");
	std::cout << "\nALL STEPS COMPLETE — the portal should show all 9 steps green.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
