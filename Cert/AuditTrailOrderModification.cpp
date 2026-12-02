// AutoCert+ audit trail test "Order Modification Request for Pre-Registered Format": the file
// must show an order's submission and two modifications. The portal's rows:
//   1. New Order (D)                            2. Execution Report - Acknowledgement (8--0)
//   3. Order Modification Request (G)           4. Execution Report - Modification Confirmation (8--5)
//   5. Order Modification Request (G)           6. Execution Report - Modification Confirmation (8--5)
// An order resting one tick off the top of the live book, then a replace changing the quantity
// and a replace moving the price one tick toward the market, each naming the venue's order id.
//
//   AuditTrailOrderModification <NewRelease settings.json> <segment> [wait=0] <liquidInstrument>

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

	// Rows 1-2: The resting order; the acknowledgment supplies the venue's order id for the replaces.
	const Cert::RestingOrder resting = Cert::RestingOffTheTop(book, instrument);
	Cert::Step(1, "resting limit Day order one tick off the top of the book, quantity 2 (row 2 — the acknowledgment — follows)");
	if (!Cert::SubmitLimitAt(gateway, config, instrument, resting.Side, /*quantity*/ 2, resting.PriceMantissa, ILink3::TimeInForce::Day, /*clientOrderId*/ 23001, /*pollSeconds*/ 2))
		return 1;
	if (!Cert::PollUntil(gateway, 30, [&printer] { return printer.LastOrderId != 0; }))
	{
		std::cout << "No New Order acknowledgment arrived; nothing to modify.\n";
		return 1;
	}

	// Rows 3-6: Two replaces — the quantity, then the price one tick toward the market — each confirmed with a Modify.
	Cert::Step(3, "replace changing the quantity (2 -> 3)");
	if (!gateway.SendOrder(ILink3::NewReplace(instrument.SecurityId, resting.Side, printer.LastOrderId, /*quantity*/ 3, resting.PriceMantissa, ILink3::TimeInForce::Day, /*clientOrderId*/ 23001, config.Parties.AlgoOperatorId, /*orderRequestId*/ 23002, config.Parties.Location)))
		return 1;
	if (!Cert::PollUntil(gateway, 30, [&printer] { return printer.Received(ILink3::ExecutionReportModify::TemplateId) >= 1; }))
		return 1;
	Cert::Step(5, "replace moving the price one tick toward the market");
	if (!gateway.SendOrder(ILink3::NewReplace(instrument.SecurityId, resting.Side, printer.LastOrderId, /*quantity*/ 3, resting.PriceMantissa + Cert::TickTowardMarket(resting, instrument), ILink3::TimeInForce::Day, /*clientOrderId*/ 23001, config.Parties.AlgoOperatorId, /*orderRequestId*/ 23003, config.Parties.Location)))
		return 1;
	if (!Cert::PollUntil(gateway, 30, [&printer] { return printer.Received(ILink3::ExecutionReportModify::TemplateId) >= 2; }))
		return 1;

	return Cert::CloseAuditTrailScenario(gateway, printer);
}

int main(int argc, char** argv)
{
	return Cert::RunAuditTrailProgram(argc, argv, Run);
}
