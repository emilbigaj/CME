// AutoCert+ test "FAK Order Test for Pre-Registered Format": the Fill-and-Kill lifecycle both
// ways. The portal's steps:
//   1. submit a limit FAK order              2. receive Execution Report - New Order
//   3. receive Execution Report - Elimination            (nothing to match: killed)
//   4. submit another limit FAK order        5. receive Execution Report - New Order
//   6. receive Execution Report - Trade Outright         (the venue fills this one)
// Everything after each submit is venue-driven: the program submits and polls printing every
// report as evidence.
//
//   FakOrderTest [settings.json] [seg=99] [wait=15] <lockedInstrument>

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

	// Steps 1-3: The first FAK; the venue acknowledges and eliminates it.
	Cert::Step(1, "limit FAK order (steps 2-3 — ack and Elimination — print as the venue drives them)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::FillAndKill, /*clientOrderId*/ 5001, /*pollSeconds*/ 20, /*manual*/ false, /*marketable*/ true))
		return 1;

	// Steps 4-6: The second FAK; the venue acknowledges and fills it.
	Cert::Step(4, "second limit FAK order (steps 5-6 — ack and Trade Outright — print as the venue drives them)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::FillAndKill, /*clientOrderId*/ 5002, /*pollSeconds*/ 30, /*manual*/ false, /*marketable*/ true))
		return 1;
	if (gateway.State() != ILink3::SessionState::Established)
		return 1;

	std::cout << "\n(scripted steps done; closing the binding cleanly)\n";
	gateway.Disconnect("certification");
	std::cout << "\nALL STEPS COMPLETE — the portal should show all 6 steps green.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
