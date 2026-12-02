// AutoCert+ audit trail test "Fill and Kill Orders for Pre-Registered Format": the file must show
// a fill-and-kill order's submission, partial fill, and elimination. The portal's rows:
//   1. New Order (D) with Order Qualifier 3   2. Execution Report - Acknowledgement (8--0)
//   3. Execution Report - Partial Fill (8--1)   4. Execution Report - Elimination (8--C)
// The data must come from real trading on New Release, so the partial fill comes from the
// liquidity resting there: a fill-and-kill order for more than the best level's size, at its
// price, fills what is there and is eliminated for the rest.
//
//   AuditTrailFillAndKill <NewRelease settings.json> <segment> [wait=0] <liquidInstrument>

#include "CertAuditTrail.hpp"

// Run the scripted scenario; returns the process exit code.
static int Run(ILink3::ILink3Config config, int32_t marketSegmentId, ILink3::CmeLoggerManager& loggerManager, ILink3::CmeLogger& logger, int waitSeconds, const std::vector<std::string>& extraArgs)
{
	// Step 0: The common opening, the party card, a session with the evidence printer, and the live book.
	Cert::RestingInstrument instrument;
	if (!Cert::BeginOrderTest(config, extraArgs, waitSeconds, 30000, instrument))
		return 2;
	const uint64_t partyDetailsListId = Cert::RegisterParties(config, loggerManager);
	ILink3::MarketSegmentGateway gateway(config, marketSegmentId, &logger);
	Cert::ReportPrinter printer;
	Cert::LiveBook book;
	if (!Cert::OpenTradingSession(gateway, printer, partyDetailsListId) || !Cert::PrepareToTradeLive(gateway, printer, config, instrument, book))
		return 1;

	// Rows 1-4: A fill-and-kill order for more than the best level holds, at its price: acknowledged, partially filled, the rest eliminated.
	const Cert::Take take = Cert::PartialFillOrder(book, 1);
	Cert::Step(1, "limit fill-and-kill order that draws a partial fill (rows 2-4 — acknowledgment, partial fill, elimination — follow)");
	if (!Cert::SubmitLimitAt(gateway, config, instrument, take.Side, take.Quantity, take.PriceMantissa, ILink3::TimeInForce::FillAndKill, /*clientOrderId*/ 22001, /*pollSeconds*/ 2))
		return 1;
	if (!Cert::PollUntil(gateway, 60, [&printer] { return printer.Received(ILink3::ExecutionReportElimination::TemplateId) > 0; }) || printer.FillsOf(22001) == 0)
	{
		std::cout << "The order was not both partially filled and eliminated (" << printer.FillsOf(22001) << " fills, " << printer.Received(ILink3::ExecutionReportElimination::TemplateId) << " eliminations). Rerun.\n";
		return 1;
	}

	return Cert::CloseAuditTrailScenario(gateway, printer);
}

int main(int argc, char** argv)
{
	return Cert::RunAuditTrailProgram(argc, argv, Run);
}
