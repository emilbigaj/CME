// AutoCert+ audit trail test "Party Details Definition Request for Pre-Registered Format": the
// file must show the administrative information registered on the Service Gateway — clearing
// instructions, order source, self-match parameters, the Party Details List Request ID. The
// portal's one row: a Party Details Definition Request (CX). This is the production party path
// verbatim: an ephemeral logon on the Service Gateway segment and RegisterPartyDetails().
//
//   AuditTrailPartyDetails [settings.json] [marketSegmentId ignored] [waitSeconds=15]

#include "CertAuditTrail.hpp"

// Run the scripted scenario; returns the process exit code.
static int Run(ILink3::ILink3Config config, int32_t, ILink3::CmeLoggerManager& loggerManager, ILink3::CmeLogger&, int waitSeconds, const std::vector<std::string>&)
{
	// Step 0: The head start; the Service Gateway must be configured.
	if (config.ServiceGatewayMarketSegmentID == 0)
	{
		std::cerr << "no ServiceGatewayMarketSegmentID in the settings\n";
		return 2;
	}
	std::cout << "Waiting " << waitSeconds << "s (START TEST must already be clicked)...\n";
	std::this_thread::sleep_for(std::chrono::seconds(waitSeconds));

	// Step 1: The party card registered on the Service Gateway — the one CX row the file must carry.
	Cert::Step(1, "Party Details Definition Request (35=CX) on the Service Gateway");
	if (Cert::RegisterParties(config, loggerManager) == 0)
		return 1;

	std::cout << "\nALL STEPS COMPLETE — upload the audit trail file.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunAuditTrailProgram(argc, argv, Run);
}
