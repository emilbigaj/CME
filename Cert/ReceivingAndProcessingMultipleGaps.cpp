// AutoCert+ test "Receiving and Processing Multiple Gaps for Pre-Registered Format": prove the
// system handles a NEW gap detected while already recovering from one. The portal's steps:
// submit 5 limit orders with quantity 1; detect a gap in the acknowledgment stream and
// retransmit-request it; detect another gap during/after that resend and retransmit-request
// again; finish with a live Sequence exchange. The production gateway re-detects jumps inside
// the holdback flush and opens the next recovery round — the shared scenario holds the session
// while it converges.
//
//   ReceivingAndProcessingMultipleGaps [settings.json] [seg=99] [wait=15] <lockedInstrument>

#include "CertOrders.hpp"

static int Run(ILink3::ILink3Config config, int32_t marketSegmentId, ILink3::CmeLoggerManager& loggerManager, ILink3::CmeLogger& logger, int waitSeconds, const std::vector<std::string>& extraArgs)
{
	return Cert::RunOrderGapScenario(std::move(config), marketSegmentId, loggerManager, logger, waitSeconds, extraArgs,
		/*orderCount*/ 5, /*quantity*/ 1, ILink3::TimeInForce::Day, /*keepAliveMs*/ 30000, /*holdSeconds — safety only*/ 900, /*orderSpacingSeconds*/ 6);
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
