// AutoCert+ audit trail test "Order on spread instruments for Pre-Registered Format": the file
// must show a spread order's submission, partial fill, and fill — the spread's own reports and
// every leg's. The portal's rows:
//   1. New Order on a spread (D)             2. Execution Report - Acknowledgement on the spread (8--0)
//   3. Partial Fill on the spread (8--1)     4. N Partial Fills on the legs (8--1)
//   5. Fill on the spread (8--2)             6. N Fills on the legs (8--2)
// The data must come from real trading on New Release, so both fills come from the liquidity
// resting there: an order for one more than the best level's size, priced through the second
// level, fills partially at the first and completely at the second; the legs' reports come
// with each spread fill.
//
//   AuditTrailSpreadOrder <NewRelease settings.json> <segment> [wait=0] <liquidSpread>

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

	// Rows 1-6: One order through two levels of the spread's book: acknowledged, partially filled at the first level, filled at the second, legs included.
	const Cert::Take take = Cert::PartialFillOrder(book, 2);
	Cert::Step(1, "limit Day order on the spread that draws a partial fill and then its fill (rows 2-6 — acknowledgment, partial fill, fill, each with its legs — follow)");
	if (!Cert::SubmitLimitAt(gateway, config, instrument, take.Side, take.Quantity, take.PriceMantissa, ILink3::TimeInForce::Day, /*clientOrderId*/ 21001, /*pollSeconds*/ 2))
		return 1;
	if (!Cert::PollUntil(gateway, 90, [&printer] { return printer.FillsOf(21001) >= 2 && printer.LeavesQtyOf(21001) == 0; }))
	{
		std::cout << "The spread order was not both partially filled and filled (" << printer.FillsOf(21001) << " spread fills, " << printer.LeavesQtyOf(21001) << " left). Rerun.\n";
		return 1;
	}

	return Cert::CloseAuditTrailScenario(gateway, printer);
}

int main(int argc, char** argv)
{
	return Cert::RunAuditTrailProgram(argc, argv, Run);
}
