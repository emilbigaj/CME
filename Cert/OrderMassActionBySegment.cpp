// AutoCert+ test "iLink Order Mass Action Request by Market Segment ID for Pre-Registered
// Format": the kill switch — cancel every working order on the segment with one message. The
// portal's steps:
//   1-6. submit three limit Day orders, each acknowledged with Execution Report - New Order
//   7. send an Order Mass Action Request (35=CA) scoped by Market Segment ID
//   8. receive the Order Mass Action Report (35=BZ) - Accepted
// The mass action is the production gateway's CancelAllOrders(): segment scope (tag 1374=9)
// with tag 1300 named — the MSGW-safe form we run live.
//
//   OrderMassActionBySegment [settings.json] [seg=99] [wait=15] <lockedInstrument>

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

	// Steps 1-6: Three working orders, each acknowledged.
	Cert::Step(1, "three limit Day orders (acknowledgments print as they arrive)");
	for (uint32_t i = 0; i < 3; ++i)
		if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 10001 + i, /*pollSeconds*/ 3))
			return 1;

	// Steps 7-8: The segment-scoped mass action; the venue answers with the accepted report (and the cancels).
	Cert::Step(7, "Order Mass Action Request by Market Segment ID (the production kill switch)");
	if (gateway.CancelAllOrders() == 0)
		return 1;
	Cert::Step(8, "processing the Mass Action Report and the cancels (printed as they arrive)");
	if (!Cert::PollFor(gateway, 15) || gateway.State() != ILink3::SessionState::Established)
		return 1;

	std::cout << "\n(scripted steps done; closing the binding cleanly)\n";
	gateway.Disconnect("certification");
	std::cout << "\nALL STEPS COMPLETE — the portal should show all 8 steps green.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
