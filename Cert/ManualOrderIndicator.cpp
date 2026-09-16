// AutoCert+ test "Manual Order Indicator for Semi Automated System for Pre-Registered Format":
// prove tag 1028 is set truthfully by a system that sends both kinds. The portal's steps:
//   1. submit a limit Day order with ManualOrderIndicator = 1 (a human clicked it)
//   2. receive Execution Report - New Order
//   3. submit a limit Day order with ManualOrderIndicator = 0 (the machine sent it)
//   4. receive Execution Report - New Order
// Our production router tags per order (manual for GUI clicks, automated for the algo); here
// the same wire builder sends one of each.
//
//   ManualOrderIndicator [settings.json] [seg=99] [wait=15] <lockedInstrument>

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

	// Steps 1-2: The manual order.
	Cert::Step(1, "limit Day order, ManualOrderIndicator = 1 (manual)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 8001, /*pollSeconds*/ 10, /*manual*/ true))
		return 1;

	// Steps 3-4: The automated order.
	Cert::Step(3, "limit Day order, ManualOrderIndicator = 0 (automated)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 8002, /*pollSeconds*/ 10, /*manual*/ false))
		return 1;
	if (gateway.State() != ILink3::SessionState::Established)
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
