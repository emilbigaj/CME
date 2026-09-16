// AutoCert+ test "Spread Complete Order Test for Pre-Registered Format": the full execution
// report family for a spread — the summary fill plus one report per leg, and the addendums
// (Correction, Cancellation) at both levels. The portal's steps:
//   1. submit a limit order for the locked spread dummy instrument
//   2. receive and process Execution Report - Elimination               (the venue eliminates it)
//   3. submit a limit order with quantity 1 for the spread
//   4. receive and process Execution Report - New Order
//   5. receive Trade Spread (full fill)   6-7. receive Trade Spread Leg (each leg's full fill)
//   8. receive Trade Addendum Spread (Cancellation) for the spread and each leg
//   9. submit 4 separate limit orders with quantity 1
//  10. receive Trade Spread and Trade Spread Leg full fills for all 4
//  11-14. receive Trade Addendum corrections in the venue's combinations (some legs, spread and
//         some legs, spread and all legs, all legs only) — count them for the Yes/No steps
// Everything after each submit is venue-driven: the program submits on the portal's cadence and
// polls printing every report as evidence. This is also our first live look at the spread fill
// shape (summary + legs), processed by the production gateway.
//
//   SpreadCompleteOrderTest [settings.json] [seg=99] [wait=15] <lockedSpreadInstrument>

#include "CertOrders.hpp"

// Run the scripted scenario; returns the process exit code.
static int Run(ILink3::ILink3Config config, int32_t marketSegmentId, ILink3::CmeLoggerManager& loggerManager, ILink3::CmeLogger& logger, int waitSeconds, const std::vector<std::string>& extraArgs)
{
	// Step 0: The common opening, the party card, and a session with the evidence printer.
	Cert::RestingInstrument instrument;
	if (!Cert::BeginOrderTest(config, extraArgs, waitSeconds, 30000, instrument))
		return 2;
	const uint64_t partyDetailsListId = Cert::RegisterParties(config, loggerManager);
	ILink3::MarketSegmentGateway gateway(config, marketSegmentId, &logger);
	Cert::ReportPrinter printer;
	if (!Cert::OpenTradingSession(gateway, printer, partyDetailsListId))
		return 1;

	// A fifth argument "from9" resumes a test whose steps 1-8 are already green: the four orders must
	// go out only after the portal's step-8 prompt is answered, which the first session may not have outlived.
	const bool fromStep9 = extraArgs.size() > 1 && extraArgs[1] == "from9";
	if (!fromStep9)
	{
		// Steps 1-2: The first spread order; the venue eliminates it.
		Cert::Step(1, "limit order for the spread (step 2 — the Elimination — prints when it arrives)");
		if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 4001, /*pollSeconds*/ 20, /*manual*/ false, /*marketable*/ true))
			return 1;

		// Steps 3-8: The quantity-1 order; the venue fills it (spread + each leg) and then busts it at both levels.
		Cert::Step(3, "limit order, quantity 1 (steps 4-8 — ack, Trade Spread, each Trade Spread Leg, Cancellation addendums — print as the venue drives them)");
		if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 4002, /*pollSeconds*/ 45, /*manual*/ false, /*marketable*/ true))
			return 1;
	}

	// Steps 9-14: Four more quantity-1 orders; the venue fills all four and sends its correction combinations.
	Cert::Step(9, "four separate limit orders, quantity 1");
	for (uint32_t i = 0; i < 4; ++i)
		if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 1, ILink3::TimeInForce::Day, /*clientOrderId*/ 4003 + i, /*pollSeconds*/ 1, /*manual*/ false, /*marketable*/ true))
			return 1;
	Cert::Step(10, "processing the venue-driven fills and correction addendums (steps 10-14; count tag 39=G/150=G reports for the Yes/No steps)");
	// The venue releases these fills only once the portal's earlier prompts are answered, so hold until all four have landed (up to ten minutes), then a minute more for the corrections.
	uint32_t spreadFills = 0;
	gateway.BusinessMessage = [&printer, &spreadFills](const ILink3::FramedMessage& message)
	{
		printer(message);
		if (message.TemplateId == ILink3::ExecutionReportTradeSpread::TemplateId)
			++spreadFills;
	};
	for (int waited = 0; spreadFills < 4 && waited < 600; waited += 5)
		if (!Cert::PollFor(gateway, 5))
			return 1;
	std::cout << "\n" << spreadFills << " spread fills received; holding for the corrections...\n";
	if (!Cert::PollFor(gateway, 60) || gateway.State() != ILink3::SessionState::Established)
		return 1;

	std::cout << "\n(scripted steps done; closing the binding cleanly)\n";
	gateway.Disconnect("certification");
	std::cout << "\nALL STEPS COMPLETE — answer the portal's Yes/No steps from the reports printed above.\n";
	return 0;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
