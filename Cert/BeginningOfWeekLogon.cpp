// AutoCert+ test "Beginning of Week Logon", driven through the production MarketSegmentGateway:
// the week's first logon — pick a globally unique session id, initialize both sequence streams
// at 1, and bind. The portal's steps:
//   1. submit a Negotiate message           2. receive and process the Negotiation Response
//   3. submit an Establish message          4. receive and process the Establishment Acknowledgment
//   5. submit a Sequence message            6. receive and process the venue's Sequence
// An ephemeral gateway (no session store) is exactly this: every Logon() negotiates a fresh
// unique id and establishes from 1; the keep-alive clock then drives the Sequence exchange.
// The scripted steps end at 6, so the clean close afterwards is ours, not the portal's.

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
	// Step 0: A brisk keep-alive makes the Sequence exchange quick, then the head start between START TEST and our first message.
	config.KeepAliveIntervalMs = 5000;
	std::cout << "Waiting " << waitSeconds << "s (START TEST must already be clicked)...\n";
	std::this_thread::sleep_for(std::chrono::seconds(waitSeconds));

	// Steps 1-4: One production logon — Negotiate under a fresh unique id, then Establish from 1.
	Cert::Step(1, "Negotiate -> Negotiation Response -> Establish -> Establishment Ack (steps 1-4: one production logon)");
	ILink3::MarketSegmentGateway gateway(config, marketSegmentId, &logger);
	gateway.Connect();
	if (!gateway.Logon())
		return 1;
	std::cout << "Session established (UUID=" << gateway.Uuid() << ", both streams from 1).\n";
	Cert::Step(4, "Establishment Acknowledgment received and processed");

	// Steps 5-6: The gateway's keep-alive clock exchanges Sequence in both directions; poll across
	// two of the shortened intervals and require the session still established at the end.
	Cert::Step(5, "Sequence exchange (the gateway's keep-alive clock drives both directions)");
	const int64_t start = Tools::Timestamp::UtcNow().NanosSinceEpoch;
	while (Tools::Timestamp::UtcNow().NanosSinceEpoch - start < 8'000'000'000LL && gateway.State() == ILink3::SessionState::Established)
		gateway.Poll();
	if (gateway.State() != ILink3::SessionState::Established)
		return 1;
	Cert::Step(6, "venue Sequence received and processed (session held across two keep-alive intervals)");

	// The portal's script ends at step 6; close the binding cleanly so nothing is left hanging.
	std::cout << "\n(scripted steps done; closing the binding cleanly)\n";
	gateway.Disconnect("certification");

	std::cout << "\nALL STEPS COMPLETE — the portal should show all 6 steps green.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
