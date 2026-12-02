// AutoCert+ test "Order Cancel Replace without OrderID for Pre-Registered Format": modify a
// working order without tag 37 — the venue finds it by our client order id. The portal's steps:
//   1. submit a limit Day order              2. receive Execution Report - New Order
//   3. submit a Cancel/Replace WITHOUT OrderID
//   4. receive Execution Report - Modify
// This is the production router's pre-acknowledgment race path verbatim: tag 37 carries the
// null value until the exchange's id is known, and the replace goes out regardless.
//
//   OrderCancelReplaceWithoutOrderId [settings.json] [seg=99] [wait=15] <lockedInstrument>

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

	// Steps 1-2: The order and its acknowledgment.
	Cert::Step(1, "limit Day order (step 2 — the acknowledgment — prints when it arrives)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 2, ILink3::TimeInForce::Day, /*clientOrderId*/ 13001, /*pollSeconds*/ 10))
		return 1;

	// Steps 3-4: The replace with tag 37 null — the venue finds the order by client order id.
	Cert::Step(3, "Cancel/Replace WITHOUT OrderID (tag 37 null, quantity 2 -> 3)");
	if (!gateway.SendOrder(ILink3::NewReplace(instrument.SecurityId, ILink3::SideReq::Buy, /*exchangeOrderId: not present*/ UINT64_MAX, /*quantity*/ 3, instrument.PriceMantissa, ILink3::TimeInForce::Day, /*clientOrderId*/ 13001, config.Parties.AlgoOperatorId, /*orderRequestId*/ 13002, config.Parties.Location)))
		return 1;
	Cert::Step(4, "processing the Modify (printed when it arrives)");
	if (!Cert::PollFor(gateway, 10) || gateway.State() != ILink3::SessionState::Established)
		return 1;

	std::cout << "\n(scripted steps done; closing the binding cleanly)\n";
	gateway.Disconnect("certification");
	std::cout << "\nALL STEPS COMPLETE — the portal should show all 4 steps green.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
