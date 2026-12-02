// AutoCert+ test "Support MOSR functionality for a particular market segment for Pre-Registered
// Format": ask the venue for every working order on the segment and process the status parade.
// The portal's steps:
//   1-4. submit two limit Day orders, each acknowledged
//   5. submit an Order Mass Status Request (35=AF) with tag 585=100 (Market Segment scope)
//   6-7. receive one Execution Report - Status (35=8, 150=I) per working order
// The request is the production working-order reconcile message: segment scope with tag 1300
// named and every other filter absent, exactly as the server sends it on every connect.
//
//   MassOrderStatusBySegment [settings.json] [seg=99] [wait=15] <lockedInstrument>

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

	// Steps 1-4: Two working orders, each acknowledged.
	Cert::Step(1, "two limit Day orders (acknowledgments print as they arrive)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 11001, /*pollSeconds*/ 5))
		return 1;
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 11002, /*pollSeconds*/ 5))
		return 1;

	// Steps 5-7: The segment-scoped mass status request; one 150=I status report arrives per working order.
	Cert::Step(5, "Order Mass Status Request, tag 585=100 (the production working-order reconcile)");
	if (!gateway.SendOrder(ILink3::NewOrderMassStatusRequest(/*massStatusReqId*/ 1, marketSegmentId, config.Parties.AlgoOperatorId, config.Parties.Location)))
		return 1;
	Cert::Step(6, "processing the status reports (35=8, 150=I; printed as they arrive)");
	if (!Cert::PollFor(gateway, 15) || gateway.State() != ILink3::SessionState::Established)
		return 1;

	std::cout << "\n(scripted steps done; closing the binding cleanly)\n";
	gateway.Disconnect("certification");
	std::cout << "\nALL STEPS COMPLETE — the portal should show all 7 steps green.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
