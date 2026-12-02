// AutoCert+ test "Processing Rejects Test for Pre-Registered Format": every reject kind the
// venue can answer with, received and processed correctly. The portal's steps:
//   1. submit a limit Day order         2. receive Execution Report - Reject
//   3. submit a limit Day order         4. receive Business Reject
//   5. submit a limit Day order; receive an Execution Report or Not Applied
//   6. submit a limit Day order         7. receive Execution Report - New Order
//   8. cancel the step-6 order          9. receive Order Cancel Reject
//  10. submit a limit Day order        11. receive Execution Report - New Order
//  12. replace the step-10 order       13. receive Order Cancel Replace Reject
// Every reject is venue-scripted — the same well-formed order draws a different refusal each
// time. Business Rejects and reject reports print through the evidence printer; a Not Applied
// (step 5) is session-layer and the production gateway answers it with a Sequence gap fill.
//
//   ProcessingRejects [settings.json] [seg=99] [wait=15] <lockedInstrument>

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

	// Steps 1-5: Three orders drawing an Execution Report Reject, a Business Reject, and an Execution Report or Not Applied.
	Cert::Step(1, "limit Day order (step 2 — the Execution Report Reject — prints when it arrives)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 9001, /*pollSeconds*/ 10))
		return 1;
	Cert::Step(3, "limit Day order (step 4 — the Business Reject — prints when it arrives)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 9002, /*pollSeconds*/ 10))
		return 1;
	Cert::Step(5, "limit Day order (an Execution Report prints; a Not Applied is answered by the gateway's Sequence gap fill)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 9003, /*pollSeconds*/ 10))
		return 1;

	// Steps 6-9: A working order, then a cancel the venue rejects.
	Cert::Step(6, "limit Day order (step 7 — the acknowledgment — prints when it arrives)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 9004, /*pollSeconds*/ 10))
		return 1;
	Cert::Step(8, "cancel the step-6 order (step 9 — the Order Cancel Reject — prints when it arrives)");
	if (!gateway.SendOrder(ILink3::NewCancel(instrument.SecurityId, ILink3::SideReq::Buy, printer.LastOrderId, /*clientOrderId*/ 9004, config.Parties.AlgoOperatorId, /*orderRequestId*/ 9005, config.Parties.Location)))
		return 1;
	if (!Cert::PollFor(gateway, 10))
		return 1;

	// Steps 10-13: Another working order, then a replace the venue rejects.
	Cert::Step(10, "limit Day order (step 11 — the acknowledgment — prints when it arrives)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 9006, /*pollSeconds*/ 10))
		return 1;
	Cert::Step(12, "replace the step-10 order (step 13 — the Order Cancel Replace Reject — prints when it arrives)");
	if (!gateway.SendOrder(ILink3::NewReplace(instrument.SecurityId, ILink3::SideReq::Buy, printer.LastOrderId, /*quantity*/ 2, instrument.PriceMantissa, ILink3::TimeInForce::Day, /*clientOrderId*/ 9006, config.Parties.AlgoOperatorId, /*orderRequestId*/ 9007, config.Parties.Location)))
		return 1;
	if (!Cert::PollFor(gateway, 10) || gateway.State() != ILink3::SessionState::Established)
		return 1;

	std::cout << "\n(scripted steps done; closing the binding cleanly)\n";
	gateway.Disconnect("certification");
	std::cout << "\nALL STEPS COMPLETE — the portal should show all 13 steps green.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
