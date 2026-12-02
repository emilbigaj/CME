// AutoCert+ test "Re-Setting UUID": the last-resort recovery — when sequence numbers cannot be
// re-synced, abandon the session id and initialize a new one intra-week. The portal's steps:
//   1. on segment 99 submit an Establish message          2. receive and process a Terminate
//   3. submit a Negotiate with a NEW session id           4. receive the Negotiation Response
//   5. submit an Establish to bind                        6. receive the Establishment Ack
//   7. submit a Sequence message                          8. receive the venue's Sequence
// Step 2 must be the venue terminating a REAL session over its numbers (a Terminate for an id it
// never negotiated is a session-less error and fails the step). So before the head start this
// stages one: a session on segment 99 sends two messages and closes, then its stored outbound
// number is rewound to 1. Step 1 resumes it — an Establish claiming numbers the venue already
// consumed — and the venue's refusal is step 2; if it binds anyway, the first message on the
// rewound number draws the Terminate. A fresh ephemeral logon then covers steps 3-8.
//
//   ReSettingUuid [settings.json] [marketSegmentId=99] [waitSeconds=15]

#include "CertProgram.hpp"
#include "MarketSegmentGateway.hpp"
#include "SessionStore.hpp"
#include "Timestamp.hpp"
#include "Wire.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <thread>

// Poll a session for this many seconds; false when it dropped.
static bool PollFor(ILink3::MarketSegmentGateway& gateway, int seconds)
{
	const int64_t start = Tools::Timestamp::UtcNow().NanosSinceEpoch;
	while (Tools::Timestamp::UtcNow().NanosSinceEpoch - start < static_cast<int64_t>(seconds) * 1'000'000'000LL)
	{
		if (gateway.State() == ILink3::SessionState::Disconnected)
			return false;
		gateway.Poll();
	}
	return true;
}

// Run the scripted scenario; returns the process exit code.
static int Run(ILink3::ILink3Config config, int32_t marketSegmentId, ILink3::CmeLoggerManager&, ILink3::CmeLogger& logger, int waitSeconds, const std::vector<std::string>&)
{
	// Step 0: A brisk keep-alive, and a staged session whose stored numbers lie: two mass-status
	// requests carry its outbound number to 3, it closes cleanly, and the store is rewound to 1.
	config.KeepAliveIntervalMs = 5000;
	const std::filesystem::path sessionDirectory = ILink3::GetEnvironmentDirectoryPath(config.Environment) / "Session" / "ReSettingUuidTest";
	std::filesystem::remove(sessionDirectory / ("MSGW_" + std::to_string(marketSegmentId) + ".state"));
	{
		ILink3::MarketSegmentGateway staged(config, marketSegmentId, &logger, /*useSecondary*/ false, sessionDirectory);
		staged.Connect();
		if (!staged.Logon())
			return 1;
		for (uint64_t massStatusReqId = 1; massStatusReqId <= 2; ++massStatusReqId)
			if (!staged.SendOrder(ILink3::NewOrderMassStatusRequest(massStatusReqId, marketSegmentId, config.Parties.AlgoOperatorId, config.Parties.Location)))
				return 1;
		PollFor(staged, 2);
		staged.Disconnect("staging an out-of-sync session");
		std::cout << "Staged session " << staged.Uuid() << " with two messages sent; rewinding its stored outbound number to 1.\n";
	}
	{
		ILink3::SessionStore rewound;
		rewound.Open(sessionDirectory, marketSegmentId);
		rewound.State().OutboundSeqNo = 1;
	}

	std::cout << "Waiting " << waitSeconds << "s (START TEST must already be clicked)...\n";
	std::this_thread::sleep_for(std::chrono::seconds(waitSeconds));

	// Steps 1-2: Resume the staged session on its rewound number; the venue must refuse it — at the
	// Establish, or on the first message that reuses a number it already consumed.
	Cert::Step(1, "Establish on the staged session, claiming an outbound number the venue already consumed");
	{
		ILink3::MarketSegmentGateway resumed(config, marketSegmentId, &logger, /*useSecondary*/ false, sessionDirectory);
		resumed.Connect();
		if (resumed.Logon())
		{
			std::cout << "The venue bound the rewound session; sending a message on the consumed number to draw its Terminate...\n";
			resumed.SendOrder(ILink3::NewOrderMassStatusRequest(/*massStatusReqId*/ 3, marketSegmentId, config.Parties.AlgoOperatorId, config.Parties.Location));
			PollFor(resumed, 10);
			if (resumed.State() != ILink3::SessionState::Disconnected)
			{
				std::cout << "The venue accepted a consumed sequence number — unexpected; closing.\n";
				resumed.Disconnect();
				return 1;
			}
		}
		Cert::Step(2, "venue Terminate received and processed (printed above by the gateway)");
	}

	// Steps 3-6: A fresh ephemeral logon — Negotiate under a NEW session id, then Establish from 1.
	// The venue refuses new connections for a moment after terminating a binding, so this uses the
	// production paced reconnect rather than a single raw attempt.
	Cert::Step(3, "Negotiate with a new session id -> Response -> Establish -> Ack (steps 3-6: one production logon)");
	ILink3::MarketSegmentGateway gateway(config, marketSegmentId, &logger);
	const int64_t reconnectStart = Tools::Timestamp::UtcNow().NanosSinceEpoch;
	while (!gateway.MaybeReconnect(/*partyDetailsListId*/ 0))
		if (Tools::Timestamp::UtcNow().NanosSinceEpoch - reconnectStart > 30'000'000'000LL)
		{
			std::cout << "Could not log on with a fresh session id within 30s.\n";
			return 1;
		}
	std::cout << "Session established (new UUID=" << gateway.Uuid() << ", both streams from 1).\n";
	Cert::Step(6, "Establishment Acknowledgment received and processed");

	// Steps 7-8: The keep-alive clock drives the Sequence exchange; the session must hold.
	Cert::Step(7, "Sequence exchange (the gateway's keep-alive clock drives both directions)");
	const int64_t start = Tools::Timestamp::UtcNow().NanosSinceEpoch;
	while (Tools::Timestamp::UtcNow().NanosSinceEpoch - start < 8'000'000'000LL && gateway.State() == ILink3::SessionState::Established)
		gateway.Poll();
	if (gateway.State() != ILink3::SessionState::Established)
		return 1;
	Cert::Step(8, "venue Sequence received and processed (session held)");

	std::cout << "\n(scripted steps done; closing the binding cleanly)\n";
	gateway.Disconnect("certification");
	std::cout << "\nALL STEPS COMPLETE — the portal should show all 8 steps green.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
