// AutoCert+ test "Bi-Directional Gap Scenario (Sequence Gap Fill) - (Day or FAK orders) for
// Pre-Registered Format": gaps in BOTH directions at once. The portal's steps: submit 4 limit
// Day orders; detect the inbound gap the venue fabricates and retransmit-request it; receive a
// Not Applied (the venue claims a gap in OUR numbering) and answer with a Sequence gap fill —
// never by resending orders; finish with a live Sequence exchange. Both halves are production
// rules: mid-session gap recovery, and the Not Applied dispatch that answers with a Sequence
// carrying our current next number.
//
//   BiDirectionalGapSequenceGapFill [settings.json] [seg=99] [wait=15] <lockedInstrument>

#include "CertOrders.hpp"

static int Run(ILink3::ILink3Config config, int32_t marketSegmentId, ILink3::CmeLoggerManager& loggerManager, ILink3::CmeLogger& logger, int waitSeconds, const std::vector<std::string>& extraArgs)
{
	return Cert::RunOrderGapScenario(std::move(config), marketSegmentId, loggerManager, logger, waitSeconds, extraArgs,
		/*orderCount*/ 4, /*quantity*/ 1, ILink3::TimeInForce::Day, /*keepAliveMs*/ 30000, /*holdSeconds — safety only; recovery resolves on its own*/ 900);
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
