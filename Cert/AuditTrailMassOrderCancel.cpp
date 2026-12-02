// AutoCert+ audit trail test "Mass Order Cancel for Pre-Registered Format": the file must show two
// working orders and their mass cancellation, the venue's one report decomposed into one row per
// cancelled order. The portal's rows:
//   1-2. New Order (D), twice              3-4. Execution Report - Acknowledgement (8--0), twice
//   5. Mass Action Request (CA--9)         6-7. Mass Action Report (BZ--9), one row per cancelled order
// Two orders resting one tick off the top of the live book, then the production kill switch: the
// segment-scoped mass action.
//
//   AuditTrailMassOrderCancel <NewRelease settings.json> <segment> [wait=0] <liquidInstrument>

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

	// Rows 1-4: Two resting orders, each acknowledged.
	const Cert::RestingOrder resting = Cert::RestingOffTheTop(book, instrument);
	Cert::Step(1, "two resting limit Day orders one tick off the top of the book (rows 3-4 — the acknowledgments — follow)");
	for (uint32_t i = 0; i < 2; ++i)
		if (!Cert::SubmitLimitAt(gateway, config, instrument, resting.Side, /*quantity*/ 1, resting.PriceMantissa, ILink3::TimeInForce::Day, /*clientOrderId*/ 24001 + i, /*pollSeconds*/ 2))
			return 1;
	if (!Cert::PollUntil(gateway, 30, [&printer] { return printer.Received(ILink3::ExecutionReportNew::TemplateId) >= 2; }))
	{
		std::cout << "Both acknowledgments did not arrive; nothing to mass cancel.\n";
		return 1;
	}

	// Rows 5-7: The segment-scoped mass action; the venue's report names each cancelled order.
	Cert::Step(5, "Order Mass Action Request by Market Segment ID (rows 6-7 — the report, one per cancelled order — follow)");
	if (gateway.CancelAllOrders() == 0)
		return 1;
	if (!Cert::PollUntil(gateway, 30, [&printer] { return printer.Received(ILink3::OrderMassActionReport::TemplateId) > 0; }))
	{
		std::cout << "No Mass Action Report arrived.\n";
		return 1;
	}

	return Cert::CloseAuditTrailScenario(gateway, printer);
}

int main(int argc, char** argv)
{
	return Cert::RunAuditTrailProgram(argc, argv, Run);
}
