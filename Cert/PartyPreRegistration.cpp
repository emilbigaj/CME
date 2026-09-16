// AutoCert+ test "Pre-registration of administrative information in Service Gateway for
// Pre-Registered Format": prove the party workflow on the Order Entry Service Gateway. The
// portal's steps (sequence numbers reset to one to simulate the week's start):
//   1. over a Service Gateway connection, submit a Negotiate
//   2. receive and process the Negotiation Response
//   3. submit an Establish to bind                 4. receive the Establishment Acknowledgment
//   5. submit a Party Details Definition Request (35=CX)
//   6. receive and process its Acknowledgment
//   7. submit a Party Details List Request (35=CF)
//   8. receive and process the Party Details List Report — copy its fields into the portal
// This is the production party path verbatim: an ephemeral logon on the Service Gateway
// segment, RegisterPartyDetails(), then the list request; the reports print for step 8's form.
//
//   PartyPreRegistration [settings.json] [marketSegmentId ignored] [waitSeconds=15]

#include "CertOrders.hpp"

// Run the scripted scenario; returns the process exit code.
static int Run(ILink3::ILink3Config config, int32_t, ILink3::CmeLoggerManager& loggerManager, ILink3::CmeLogger&, int waitSeconds, const std::vector<std::string>&)
{
	// Step 0: This test lives on the Service Gateway segment, with its own wire logger.
	config.KeepAliveIntervalMs = 5000;
	const int32_t serviceSegmentId = config.ServiceGatewayMarketSegmentID;
	if (serviceSegmentId == 0)
	{
		std::cerr << "no ServiceGatewayMarketSegmentID in the settings\n";
		return 2;
	}
	ILink3::CmeLogger& serviceLogger = loggerManager.NewLogger(config.Environment, serviceSegmentId);
	std::cout << "Waiting " << waitSeconds << "s (START TEST must already be clicked)...\n";
	std::this_thread::sleep_for(std::chrono::seconds(waitSeconds));

	// Steps 1-4: A fresh logon on the Service Gateway — Negotiate, Response, Establish, Acknowledgment.
	Cert::Step(1, "Negotiate -> Response -> Establish -> Ack on the Service Gateway (steps 1-4: one production logon)");
	ILink3::MarketSegmentGateway gateway(config, serviceSegmentId, &serviceLogger);
	Cert::ReportPrinter printer;
	gateway.BusinessMessage = [&printer](const ILink3::FramedMessage& message) { printer(message); };
	gateway.Connect();
	if (!gateway.Logon())
		return 1;
	Cert::Step(4, "Establishment Acknowledgment received and processed");

	// Steps 5-6: The Party Details Definition Request and its acknowledgment.
	Cert::Step(5, "Party Details Definition Request (35=CX)");
	if (!gateway.RegisterPartyDetails())
		return 1;
	Cert::Step(6, "acknowledgment received and processed");
	std::cout << "Registered PartyDetailsListID: " << gateway.PartyDetailsListId() << "\n";

	// Steps 7-8: The Party Details List Request; the reports print for the portal's form.
	Cert::Step(7, "Party Details List Request (35=CF)");
	if (!gateway.RequestPartyDetailsList())
		return 1;
	Cert::Step(8, "processing the Party Details List Report (printed below; copy its fields into the portal)");
	if (!Cert::PollFor(gateway, 10))
		return 1;

	std::cout << "\n(scripted steps done; closing the binding cleanly)\n";
	gateway.Disconnect("certification");
	std::cout << "\nALL STEPS COMPLETE — fill the portal's step-8 form from the report above.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
