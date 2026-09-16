// AutoCert+ test "Process real-time messages for FAK during a Resend Response from CME Globex
// for Pre-Registered Format": the FAK flavor of the interleaving test — Fill-and-Kill orders'
// reports arriving mixed into a retransmission replay. The portal's steps: submit 3 FAK
// orders; detect the gap; retransmit-request; process the interleaved replay and live flow;
// finish with a live Sequence exchange. Same production holdback discipline as the Day flavor.
//
//   ProcessRealTimeFakDuringResend [settings.json] [seg=99] [wait=15] <lockedInstrument>

#include "CertOrders.hpp"

static int Run(ILink3::ILink3Config config, int32_t marketSegmentId, ILink3::CmeLoggerManager& loggerManager, ILink3::CmeLogger& logger, int waitSeconds, const std::vector<std::string>& extraArgs)
{
	return Cert::RunOrderGapScenario(std::move(config), marketSegmentId, loggerManager, logger, waitSeconds, extraArgs,
		/*orderCount*/ 3, /*quantity*/ 1, ILink3::TimeInForce::FillAndKill, /*keepAliveMs*/ 30000, /*holdSeconds — safety only; recovery resolves on its own*/ 900);
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
