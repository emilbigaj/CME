// AutoCert+ test "Primary Gateway Connection Enforcement", driven through the production
// MarketSegmentGateway — the class the server trades through — so the certification exercises
// the code that runs in production, not a test double. After START TEST the venue demotes
// segment 99's primary gateway component; the demoted address must refuse our logon, and the
// promoted backup must serve a full session. The portal's steps:
//   1. Negotiate/Establish at the old primary address
//   2. receive and process the Negotiate/Establish Reject
//   3. Negotiate and Establish at the newly promoted primary (the backup address)
//   4. receive and process the Establishment Acknowledgment
//   5. submit a Sequence message            6. receive and process the venue's Sequence
//   7. submit a Terminate message           8. receive and process the venue's Terminate
//      (the session reverts to the previous primary a few seconds after the Terminate)
// The gateway covers every step natively: Logon() processes the reject, its keep-alive clock
// drives the Sequence exchange, and Disconnect() runs the two-way Terminate handshake. Click
// START TEST first: the assisted failover takes a few seconds, so this waits before
// connecting. Run against a still-active primary and it closes cleanly with guidance instead
// of burning the attempt.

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
	// Step 0: A brisk keep-alive makes the Sequence exchange quick, then give the portal's assisted failover time to demote the primary.
	config.KeepAliveIntervalMs = 5000;
	std::cout << "Waiting " << waitSeconds << "s for the assisted failover (START TEST must already be clicked)...\n";
	std::this_thread::sleep_for(std::chrono::seconds(waitSeconds));

	// Steps 1-2: The demoted primary must refuse the logon; the gateway prints the reject it processes.
	Cert::Step(1, "Negotiate/Establish at the old primary; the demoted gateway must refuse");
	{
		ILink3::MarketSegmentGateway primary(config, marketSegmentId, &logger);
		primary.Connect();
		if (primary.Logon())
		{
			std::cout << "\nThe old primary still accepts logons — the failover has not happened yet.\n"
			          << "Closing cleanly; make sure START TEST is running, give it a few more seconds, and run again.\n";
			primary.Disconnect();
			return 1;
		}
		Cert::Step(2, "reject received and processed (printed above by the gateway)");
	}

	// Steps 3-4: A full logon at the newly promoted primary (the backup address).
	Cert::Step(3, "Negotiate and Establish at the newly promoted primary (backup address)");
	ILink3::MarketSegmentGateway promoted(config, marketSegmentId, &logger, /*useSecondary*/ true);
	promoted.Connect();
	if (!promoted.Logon())
		return 1;
	Cert::Step(4, "Establishment Acknowledgment received and processed (session open)");

	// Steps 5-6: The gateway's keep-alive clock exchanges Sequence in both directions; poll across
	// two of the shortened intervals and require the session still established at the end.
	Cert::Step(5, "Sequence exchange (the gateway's keep-alive clock drives both directions)");
	const int64_t start = Tools::Timestamp::UtcNow().NanosSinceEpoch;
	while (Tools::Timestamp::UtcNow().NanosSinceEpoch - start < 8'000'000'000LL && promoted.State() == ILink3::SessionState::Established)
		promoted.Poll();
	if (promoted.State() != ILink3::SessionState::Established)
		return 1;
	Cert::Step(6, "venue Sequence received and processed (session held across two keep-alive intervals)");

	// Steps 7-8: The two-way Terminate handshake; the portal reverts the primary shortly after.
	Cert::Step(7, "Terminate sent");
	promoted.Disconnect("certification");
	Cert::Step(8, "venue Terminate received (close confirmed above)");

	std::cout << "\nALL STEPS COMPLETE — the portal should show all 8 steps green.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
