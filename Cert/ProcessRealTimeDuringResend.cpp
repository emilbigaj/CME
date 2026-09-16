// AutoCert+ test "Process real-time messages during a Resend Response from CME Globex for
// Pre-Registered Format": receive out-of-sequence messages with interleaving — real-time
// execution reports arriving in the middle of a retransmission replay. The portal's steps:
// submit 3 limit Day orders; detect the gap; retransmit-request; process the interleaved
// replay and live flow; finish with a live Sequence exchange. The production gateway's
// holdback is exactly this discipline: replays deliver in order while new flow waits behind
// them, so nothing is dropped or reordered.
//
//   ProcessRealTimeDuringResend [settings.json] [seg=99] [wait=15] <lockedInstrument>

#include "CertOrders.hpp"

static int Run(ILink3::ILink3Config config, int32_t marketSegmentId, ILink3::CmeLoggerManager& loggerManager, ILink3::CmeLogger& logger, int waitSeconds, const std::vector<std::string>& extraArgs)
{
	return Cert::RunOrderGapScenario(std::move(config), marketSegmentId, loggerManager, logger, waitSeconds, extraArgs,
		/*orderCount*/ 3, /*quantity*/ 1, ILink3::TimeInForce::Day, /*keepAliveMs*/ 30000, /*holdSeconds — safety only; recovery resolves on its own*/ 900);
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
