// AutoCert+ test "Mid week Connection (Binding without Initialization) for Pre-Registered
// Format": prove a mid-week reconnect resumes the SAME session id — Establish without a new
// Negotiate — with sequence numbers adjusted, not reset. The portal's steps:
//   1. on segment 99 submit two separate limit orders for the locked instrument
//   2. receive and process the Execution Report acknowledgments, then Terminate the session
//   3. submit an Establish using the SAME session id (binding without initialization)
//   4. receive and process the Establishment Acknowledgment
//   5. submit a Sequence message            6. receive and process the venue's Sequence
// This is the production persistent-session design verbatim: a session store carries the id
// and both counters across the restart, and Logon() on a resumed store skips Negotiate. The
// program starts the store fresh so the week begins at step 1, then hands the SAME store to a
// second gateway — a restart in miniature.
//
//   MidWeekConnectionBindingWithoutInitialization [settings.json] [seg=99] [wait=15] <lockedInstrument>

#include "CertOrders.hpp"

#include <filesystem>

// Run the scripted scenario; returns the process exit code.
static int Run(ILink3::ILink3Config config, int32_t marketSegmentId, ILink3::CmeLoggerManager& loggerManager, ILink3::CmeLogger& logger, int waitSeconds, const std::vector<std::string>& extraArgs)
{
	// Step 0: The common opening, plus a session store of our own started fresh so the week begins at step 1.
	Cert::RestingInstrument instrument;
	if (!Cert::BeginOrderTest(config, extraArgs, waitSeconds, 5000, instrument))
		return 2;
	const std::filesystem::path sessionDirectory = ILink3::GetEnvironmentDirectoryPath(config.Environment) / "Session" / "MidWeekTest";
	std::filesystem::remove(sessionDirectory / ("MSGW_" + std::to_string(marketSegmentId) + ".state"));
	const uint64_t partyDetailsListId = Cert::RegisterParties(config, loggerManager);

	// Steps 1-2: A persistent session, two resting orders, their acknowledgments, then a deliberate Terminate.
	Cert::Step(1, "log on (fresh week in our store) and submit two separate limit orders");
	{
		ILink3::MarketSegmentGateway gateway(config, marketSegmentId, &logger, /*useSecondary*/ false, sessionDirectory);
		Cert::ReportPrinter printer;
		if (!Cert::OpenTradingSession(gateway, printer, partyDetailsListId))
			return 1;
		if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 2001, /*pollSeconds*/ 2))
			return 1;
		if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 2002, /*pollSeconds*/ 2))
			return 1;
		Cert::Step(2, "acknowledgments processed (printed above); terminating the session");
		gateway.Disconnect("mid week test");
	}

	// Steps 3-4: A second gateway on the SAME store resumes the SAME session id — Establish without Negotiate.
	Cert::Step(3, "Establish with the same session id (binding without initialization)");
	ILink3::MarketSegmentGateway resumed(config, marketSegmentId, &logger, /*useSecondary*/ false, sessionDirectory);
	Cert::ReportPrinter printer;
	if (!Cert::OpenTradingSession(resumed, printer, partyDetailsListId))
		return 1;
	Cert::Step(4, "Establishment Acknowledgment received and processed (same UUID, counters continued)");

	// Steps 5-6: The keep-alive clock drives the Sequence exchange; the session must hold.
	Cert::Step(5, "Sequence exchange (the gateway's keep-alive clock drives both directions)");
	if (!Cert::PollFor(resumed, 8) || resumed.State() != ILink3::SessionState::Established)
		return 1;
	Cert::Step(6, "venue Sequence received and processed (session held)");

	std::cout << "\n(scripted steps done; closing the binding cleanly)\n";
	resumed.Disconnect("certification");
	std::cout << "\nALL STEPS COMPLETE — the portal should show all 6 steps green.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
