// AutoCert+ test "MSGW failover from primary to backup components (Binding without
// Initialization) for Pre-Registered Format" — WINDOW-BOUND: runs only during a New Release
// Weekly Failover Testing Window, because the venue really kills the primary component. The
// portal's steps:
//   1-2. Establish (bind) on the primary and process the Acknowledgment
//   3-4. Sequence exchange
//   5-6. submit a limit Day order and process its acknowledgment
//   7.   submit another order (its response is lost in the failover)
//        — the venue kills the primary; the backup is promoted —
//   8-9. re-connect to the newly promoted primary and Establish with the SAME session id
//  10-11. Retransmit Request, and process the resent execution reports
//  12-13. after the market reopens, submit an order and process its report
//  14-15. Sequence exchange              16-17. Terminate exchange
// All of it is the production reconnect path: MaybeReconnect() alternates addresses, resumes
// the stored session id, and drains the retransmit replay before reporting the session back.
//
//   MsgwFailoverBindingWithoutInitialization [settings.json] [seg=99] [wait=15] <lockedInstrument>

#include "CertOrders.hpp"

#include <filesystem>

// Run the scripted scenario; returns the process exit code.
static int Run(ILink3::ILink3Config config, int32_t marketSegmentId, ILink3::CmeLoggerManager& loggerManager, ILink3::CmeLogger& logger, int waitSeconds, const std::vector<std::string>& extraArgs)
{
	// Step 0: The common opening, a session store so the resume binds without initializing, and the party card.
	Cert::RestingInstrument instrument;
	if (!Cert::BeginOrderTest(config, extraArgs, waitSeconds, 5000, instrument))
		return 2;
	const std::filesystem::path sessionDirectory = ILink3::GetEnvironmentDirectoryPath(config.Environment) / "Session" / "FailoverTest";
	const uint64_t partyDetailsListId = Cert::RegisterParties(config, loggerManager);

	// Steps 1-4: Bind on the primary (the store makes a later run Establish-only) and hold a Sequence exchange.
	Cert::Step(1, "bind on the primary (Establish; a stored session skips Negotiate) and exchange Sequence");
	ILink3::MarketSegmentGateway gateway(config, marketSegmentId, &logger, /*useSecondary*/ false, sessionDirectory);
	Cert::ReportPrinter printer;
	if (!Cert::OpenTradingSession(gateway, printer, partyDetailsListId))
		return 1;
	if (!Cert::PollFor(gateway, 8))
		return 1;
	Cert::Step(3, "Sequence exchange done (steps 3-4)");

	// Steps 5-7: One acknowledged order, then the order whose response the failover swallows.
	Cert::Step(5, "limit Day order (step 6 — its acknowledgment — prints when it arrives)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 12001, /*pollSeconds*/ 5))
		return 1;
	Cert::Step(7, "second limit Day order; the venue now fails the primary over");
	gateway.SendOrder(ILink3::NewLimitOrder(instrument.SecurityId, ILink3::SideReq::Buy, /*quantity*/ 1, instrument.PriceMantissa, ILink3::TimeInForce::Day, /*clientOrderId*/ 12002, config.Parties.AlgoOperatorId, /*partyDetailsListReqId*/ 0, /*orderRequestId*/ 12002, config.Parties.Location));

	// The kill: poll until the connection dies (the venue takes the primary down).
	std::cout << "\nWaiting for the venue to kill the primary (up to 90s)...\n";
	const int64_t killStart = Tools::Timestamp::UtcNow().NanosSinceEpoch;
	while (gateway.State() != ILink3::SessionState::Disconnected && Tools::Timestamp::UtcNow().NanosSinceEpoch - killStart < 90'000'000'000LL)
		gateway.Poll();
	if (gateway.State() != ILink3::SessionState::Disconnected)
	{
		std::cout << "The primary never went down — is the failover window active and the test running?\n";
		gateway.Disconnect();
		return 1;
	}

	// Steps 8-11: The production reconnect path — alternate to the promoted primary, Establish the
	// same session id, retransmit-request the swallowed response, and drain the replay.
	Cert::Step(8, "reconnecting to the newly promoted primary (same session id; retransmit drains — steps 8-11)");
	const int64_t reconnectStart = Tools::Timestamp::UtcNow().NanosSinceEpoch;
	while (!gateway.MaybeReconnect(partyDetailsListId))
	{
		if (Tools::Timestamp::UtcNow().NanosSinceEpoch - reconnectStart > 120'000'000'000LL)
		{
			std::cout << "Could not reconnect within 120s.\n";
			return 1;
		}
	}
	Cert::Step(10, "retransmit replay drained (resent execution reports printed above)");

	// Steps 12-13: After the market reopens on the promoted primary, one more acknowledged order.
	std::cout << "\nGiving the promoted primary a moment to reopen the market...\n";
	if (!Cert::PollFor(gateway, 15))
		return 1;
	Cert::Step(12, "limit Day order after the reopen (step 13 — its report — prints when it arrives)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 12003, /*pollSeconds*/ 10))
		return 1;

	// Steps 14-17: A final Sequence exchange, then the Terminate handshake; the portal reverts the primary after.
	Cert::Step(14, "Sequence exchange (steps 14-15)");
	if (!Cert::PollFor(gateway, 8) || gateway.State() != ILink3::SessionState::Established)
		return 1;
	Cert::Step(16, "Terminate exchange (steps 16-17)");
	gateway.Disconnect("certification");

	std::cout << "\nALL STEPS COMPLETE — the portal should show all 17 steps green.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
