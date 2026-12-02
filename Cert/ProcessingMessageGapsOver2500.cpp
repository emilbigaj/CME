// AutoCert+ test "Processing Message Gaps of More than 2500 Messages for Pre-Registered Format":
// prove the system does not enter an infinite resend loop when the inbound gap is larger than the
// 2500 messages CME serves per retransmit request. The portal's steps: with a keep-alive of at
// least 30 seconds, submit 3 limit Day orders at the same price with quantity 850; receive the New
// Order acknowledgment and a full-fill Trade Outright and detect the gap; retransmit-request to
// obtain all messages; receive the fill; finish with a live Sequence exchange. The production
// gateway bounds every request to 2500 (RetransmitBatchLimit) and never re-sends one still owed —
// a slow phantom hole is closed by CME's Sequence gap-fill, not by asking again — so an oversized
// gap converges instead of looping. The shared scenario holds the session while it does.
//
//   ProcessingMessageGapsOver2500 [settings.json] [seg=99] [wait=15] <lockedInstrument>

#include "CertOrders.hpp"

static int Run(ILink3::ILink3Config config, int32_t marketSegmentId, ILink3::CmeLoggerManager& loggerManager, ILink3::CmeLogger& logger, int waitSeconds, const std::vector<std::string>& extraArgs)
{
	return Cert::RunOrderGapScenario(std::move(config), marketSegmentId, loggerManager, logger, waitSeconds, extraArgs,
		/*orderCount*/ 3, /*quantity*/ 850, ILink3::TimeInForce::Day, /*keepAliveMs — the portal asks for at least 30s on this test*/ 30000, /*holdSeconds — run for 10 minutes*/ 600, /*orderSpacingSeconds — 5s apart*/ 5);
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
