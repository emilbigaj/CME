// AutoCert+ test "Cancel Replace with IFM for Pre-Registered Format": quantity modifies with
// In-Flight Mitigation — booked fills count against every new total, so a replace racing a fill
// can never overfill. The portal's steps:
//   1. submit a limit Day order with quantity greater than 100
//   2. receive Execution Report - New Order      3. receive Trade Outright (Partial Fill)
//   4. replace INCREASING the quantity           5. receive Execution Report - Modify
//   6. receive Trade Outright (Partial Fill)
//   7. replace DECREASING the quantity by 2      8. receive Trade Outright (Filled)
//   9. receive Order Cancel Replace Reject       (the decrease lost the race with the last fill)
// Our replaces always carry OFMOverride=Enabled — total-order-quantity semantics — which is
// exactly what this test certifies. The program submits on cue and prints everything.
//
//   CancelReplaceWithIfm [settings.json] [seg=99] [wait=15] <lockedInstrument>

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

	// Steps 1-3: The large order; the venue acknowledges and partially fills it.
	Cert::Step(1, "limit Day order, quantity 101 (steps 2-3 — ack and Partial Fill — print as the venue drives them)");
	if (!Cert::SubmitLimit(gateway, config, instrument, /*quantity*/ 101, ILink3::TimeInForce::Day, /*clientOrderId*/ 7001, /*pollSeconds*/ 20))
		return 1;
	if (printer.LastOrderId == 0)
	{
		std::cout << "No New Order acknowledgment arrived; nothing to replace.\n";
		return 1;
	}

	// Steps 4-6: Increase the total; IFM keeps the booked fill counted against it. The venue partially fills again.
	Cert::Step(4, "replace increasing the quantity (101 -> 111; steps 5-6 print as the venue drives them)");
	if (!gateway.SendOrder(ILink3::NewReplace(instrument.SecurityId, ILink3::SideReq::Buy, printer.LastOrderId, /*quantity*/ 111, instrument.PriceMantissa, ILink3::TimeInForce::Day, /*clientOrderId*/ 7001, config.Parties.AlgoOperatorId, /*orderRequestId*/ 7002, config.Parties.Location)))
		return 1;
	if (!Cert::PollFor(gateway, 20))
		return 1;

	// Steps 7-9: Decrease by 2; the venue completes the fill and rejects the replace that lost the race.
	Cert::Step(7, "replace decreasing the quantity by 2 (111 -> 109; steps 8-9 — Filled, then the Cancel Replace Reject — print as they arrive)");
	if (!gateway.SendOrder(ILink3::NewReplace(instrument.SecurityId, ILink3::SideReq::Buy, printer.LastOrderId, /*quantity*/ 109, instrument.PriceMantissa, ILink3::TimeInForce::Day, /*clientOrderId*/ 7001, config.Parties.AlgoOperatorId, /*orderRequestId*/ 7003, config.Parties.Location)))
		return 1;
	if (!Cert::PollFor(gateway, 30) || gateway.State() != ILink3::SessionState::Established)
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
