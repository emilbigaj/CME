// AutoCert+ audit trail test "New Order for Pre-Registered Format": the file must show the
// submission, partial fill, and cancellation of one order. The portal's rows:
//   1. New Order (D)                         2. Execution Report - Acknowledgement (8--0)
//   3. Execution Report - Partial Fill (8--1)
//   4. Cancel Request (F)                    5. Execution Report - Cancel Confirmation (8--4)
// The data must come from real trading on New Release, not the certification engine, so the
// partial fill comes from the liquidity resting there: an order for more than the best level's
// size, at its price, fills what is there and rests the remainder, which the cancel then pulls
// by the venue's order id.
//
//   AuditTrailNewOrder <NewRelease settings.json> <segment> [wait=0] <liquidInstrument>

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

	// Rows 1-3: An order for more than the best level holds, at its price: acknowledged, then partially filled, the remainder resting.
	const Cert::Take take = Cert::PartialFillOrder(book, 1);
	Cert::Step(1, "limit Day order that draws a partial fill (rows 2-3 — the acknowledgment and the partial fill — follow)");
	if (!Cert::SubmitLimitAt(gateway, config, instrument, take.Side, take.Quantity, take.PriceMantissa, ILink3::TimeInForce::Day, /*clientOrderId*/ 20001, /*pollSeconds*/ 2))
		return 1;
	if (!Cert::PollUntil(gateway, 60, [&printer] { return printer.LastOrderId != 0 && printer.FillsOf(20001) > 0; }) || printer.LeavesQtyOf(20001) == 0)
	{
		std::cout << (printer.FillsOf(20001) == 0 ? "The order did not fill at all; the level was gone. Rerun.\n" : "The order filled completely; the level had grown. Rerun.\n");
		return 1;
	}

	// Rows 4-5: Cancel the remainder by the venue's order id; the venue confirms.
	Cert::Step(4, "cancel request for the remainder (row 5 — the cancel confirmation — follows)");
	if (!gateway.SendOrder(ILink3::NewCancel(instrument.SecurityId, take.Side, printer.LastOrderId, /*clientOrderId*/ 20001, config.Parties.AlgoOperatorId, /*orderRequestId*/ 20002, config.Parties.Location)))
		return 1;
	if (!Cert::PollUntil(gateway, 30, [&printer] { return printer.Received(ILink3::ExecutionReportCancel::TemplateId) > 0; }))
	{
		std::cout << "No cancel confirmation arrived.\n";
		return 1;
	}

	return Cert::CloseAuditTrailScenario(gateway, printer);
}

int main(int argc, char** argv)
{
	return Cert::RunAuditTrailProgram(argc, argv, Run);
}
