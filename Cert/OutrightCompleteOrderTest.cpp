// AutoCert+ test "Outright Complete Order Test for Pre-Registered Format": the full execution
// report family for an outright — Ack, Fill, Correction, Bust, Elimination. The portal's steps:
//   1. submit a limit Day order with quantity greater than 1 for the locked dummy instrument
//   2. receive and process Execution Report - New Order
//   3. receive and process Execution Report - Trade Outright            (the venue fills it)
//   4. receive and process Trade Addendum Outright (Correction)         (the venue corrects it)
//   5. receive and process Trade Addendum Outright (Cancellation)       (the venue busts it)
//   6. submit another limit Day order
//   7. receive and process Execution Report - Elimination               (the venue eliminates it)
// Everything after each submit is venue-driven: the program submits, then polls printing every
// report as evidence for the Yes/No steps.
//
//   OutrightCompleteOrderTest [settings.json] [seg=99] [wait=15] <lockedInstrument>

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

	// Step 1: The quantity-above-1 order; steps 2-5 (ack, fill, correction, bust) then arrive venue-driven.
	Cert::Step(1, "limit Day order, quantity 2 (steps 2-5 — ack, trade, correction, bust — print as the venue drives them)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 2, ILink3::TimeInForce::Day, /*clientOrderId*/ 3001, /*pollSeconds*/ 45, /*manual*/ false, /*marketable*/ true))
		return 1;

	// Step 6: The second order; step 7 (its elimination) arrives venue-driven.
	Cert::Step(6, "second limit Day order (step 7 — the Elimination — prints when it arrives)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 3002, /*pollSeconds*/ 45, /*manual*/ false, /*marketable*/ true))
		return 1;
	if (gateway.State() != ILink3::SessionState::Established)
		return 1;

	std::cout << "\n(scripted steps done; closing the binding cleanly)\n";
	gateway.Disconnect("certification");
	std::cout << "\nALL STEPS COMPLETE — answer the portal's Yes/No steps from the reports printed above.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
