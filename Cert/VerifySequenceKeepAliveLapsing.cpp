// AutoCert+ test "Verify Sequence Warning KeepAliveInterval Lapsing Procedure/Methodology":
// prove the system reacts correctly when CME goes silent. After START TEST the venue stops
// answering; the portal's steps are then exactly the production gateway's escalation ladder:
//   1. submit a Sequence message                          (the routine keep-alive, not lapsed)
//   2. submit another Sequence flagged lapsed             (the peer has been silent one interval)
//   3. submit a Terminate with error code 39012=20        (silent two intervals: dead by contract)
// The program only logs on and polls — MaybeSendKeepAlive() does every step on its own clock.
// With a 5-second keep-alive the whole ladder takes about ten seconds.
//
//   VerifySequenceKeepAliveLapsing [settings.json] [marketSegmentId=99] [waitSeconds=15]

#include "CertProgram.hpp"
#include "MarketSegmentGateway.hpp"
#include "Timestamp.hpp"

#include <chrono>
#include <cstdint>
#include <iostream>
#include <thread>

// Run the scripted scenario; returns the process exit code.
static int Run(ILink3::ILink3Config config, int32_t marketSegmentId, ILink3::CmeLoggerManager&, ILink3::CmeLogger& logger, int waitSeconds, const std::vector<std::string>&)
{
	// Step 0: A short keep-alive so the ladder runs in seconds, then the head start.
	config.KeepAliveIntervalMs = 5000;
	std::cout << "Waiting " << waitSeconds << "s (START TEST must already be clicked)...\n";
	std::this_thread::sleep_for(std::chrono::seconds(waitSeconds));

	// Setup (unscored): log on so there is a session for the venue to go silent on.
	ILink3::MarketSegmentGateway gateway(config, marketSegmentId, &logger);
	gateway.Connect();
	if (!gateway.Logon())
		return 1;
	std::cout << "Session established; the venue should now go silent.\n";

	// Steps 1-3: Poll and let the keep-alive clock escalate — routine Sequence at half an
	// interval, the lapsed flag past one, Terminate error 20 past two. Disconnected means the
	// ladder completed; still Established after four intervals means the venue never went silent.
	Cert::Step(1, "keep-alive ladder (Sequence -> lapsed Sequence -> Terminate error 20), driven by the gateway's clock");
	const int64_t start = Tools::Timestamp::UtcNow().NanosSinceEpoch;
	while (Tools::Timestamp::UtcNow().NanosSinceEpoch - start < 25'000'000'000LL && gateway.State() != ILink3::SessionState::Disconnected)
		gateway.Poll();
	if (gateway.State() != ILink3::SessionState::Disconnected)
	{
		std::cout << "\nThe venue kept answering — the silence simulation never started. Is the test running?\n";
		gateway.Disconnect();
		return 1;
	}

	std::cout << "\nALL STEPS COMPLETE — the ladder ran (see the terminate line above); check the portal.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
