// A live test of the InstrumentRouter: it feeds the router a server-style order intent (in ticks
// and lots) and lets the router turn it into an iLink3 order, send it, and reconcile CME's reply
// back into a server order event. It looks the instrument up in the secdef for its segment and
// price scale, and prices a resting buy near the prior settle so the order rests rather than
// fills.
//
//   ILink3Router <settings.json> <secdef.dat> <securityId>

#include "ILink3Config.hpp"
#include "CmeLogger.hpp"
#include "MarketSegmentGateway.hpp"
#include "InstrumentRouter.hpp"
#include "SecDefFile.hpp"
#include "Order.hpp"
#include "Timestamp.hpp"

#include <cmath>
#include <cstdint>
#include <iostream>
#include <string>

int main(int argc, char** argv)
{
	if (argc < 4)
	{
		std::cerr << "usage: ILink3Router <settings.json> <secdef.dat> <securityId>\n";
		return 2;
	}
	const std::string configPath = argv[1];
	const std::string secdefPath = argv[2];
	const int32_t securityId = std::stoi(argv[3]);

	try
	{
		// Step 1: Look the instrument up for its segment, tick, display factor, and settle anchor.
		SecDef::SecDefFile secdef = SecDef::SecDefFile::Load(secdefPath);
		const SecDef::SecDef* instrument = secdef.GetBySecurityId(securityId);
		if (instrument == nullptr)
		{
			std::cerr << "SecurityID " << securityId << " not found in secdef.\n";
			return 1;
		}
		const int32_t marketSegmentId = instrument->MarketSegmentID;
		const double tickSize = instrument->InstrumentHeader256.AsInstrumentHeader().TickSize;
		// Anchor at the daily low limit, not prior settle — CME's dynamic band hugs the last trade, so a
		// settle-anchored buy rejects (2179) whenever the market has fallen since the file was written.
		const double anchor = instrument->LowLimitPrice > 0.0 ? instrument->LowLimitPrice
			: (instrument->LowLimitPrice + instrument->HighLimitPrice) / 2.0;
		// The server thinks in ticks: a resting buy four ticks above the daily low limit.
		const int32_t ticks = static_cast<int32_t>(std::floor(anchor / tickSize)) + 4;

		// Step 2: Load settings, start the logger, build the gateway.
		ILink3::ILink3Config config = ILink3::ILink3Config::Load(configPath);
		ILink3::CmeLoggerManager loggerManager;
		ILink3::CmeLogger& logger = loggerManager.NewLogger(
			config.Environment, marketSegmentId);
		loggerManager.Start();

		// Register the parties on the Service Gateway, exactly as the server does at start-up — NR
		// refuses the on-demand definition outright (BusinessReject 122 on the CX, then 100 on the
		// order), so an unregistered session cannot trade at all.
		uint64_t partyDetailsListId = 0;
		if (config.ServiceGatewayMarketSegmentID != 0)
		{
			ILink3::CmeLogger& serviceLogger = loggerManager.NewLogger(
				config.Environment, config.ServiceGatewayMarketSegmentID);
			ILink3::MarketSegmentGateway serviceGateway(config, config.ServiceGatewayMarketSegmentID, &serviceLogger);
			serviceGateway.Connect();
			if (serviceGateway.Logon() && serviceGateway.RegisterPartyDetails())
				partyDetailsListId = serviceGateway.PartyDetailsListId();
			serviceGateway.Disconnect();
		}

		ILink3::MarketSegmentGateway gateway(config, marketSegmentId, &logger);

		// Step 3: Build the router for this instrument and print whatever it publishes.
		ILink3::InstrumentRouter router(/*instrumentId*/ 0, securityId, &gateway, tickSize, instrument->DisplayFactor(), config.Parties.AlgoOperatorId, config.Parties.ManualOperatorId, config.Parties.Location);
		// Stand in for the server's shared order state: capture what the router publishes and hand it back, so it can read the order's existence and exchange id.
		bool isResting = false;
		Execution::OrderState lastState{};
		router.ReadOrderState = [&](uint64_t clientOrderId)
		{
			return lastState.OrderHeader.OrderId == clientOrderId ? lastState : Execution::OrderState{};
		};
		router.OrderState = [&](const Execution::OrderState& orderState)
		{
			lastState = orderState;
			std::cout << "\n-> OrderState: " << orderState.ToString() << "\n";
			isResting = orderState.OrderStateStatus == Execution::OrderStateStatus::Active;
		};
		router.OrderRejected = [](const Execution::OrderRejected& orderRejected, const std::string& text)
		{
			std::cout << "\n-> OrderRejected (" << text << "): " << orderRejected.ToString() << "\n";
		};

		// Step 4: Feed every execution report the gateway hands back into the router.
		gateway.BusinessMessage = [&](const ILink3::FramedMessage& message)
		{
			router.OnBusinessMessage(message);
		};

		// Step 5: Log in, referencing the registered parties on every order.
		gateway.Connect();
		if (!gateway.Logon())
		{
			std::cout << "Logon failed.\n";
			loggerManager.Stop();
			return 1;
		}
		gateway.SetPartyDetailsListId(partyDetailsListId);

		// Step 6: Hand the router a create intent (buy 1 lot at the resting tick).
		Execution::OrderTarget orderTarget{};
		orderTarget.OrderTargetAction = Execution::OrderTargetAction::Create;
		orderTarget.OrderTargetStatus = Execution::OrderStateStatus::Active;
		// A unique id per run (the exchange rejects a duplicate client order id within a session or day).
		Execution::OrderId clientOrderId{};
		clientOrderId.Generation(static_cast<uint32_t>(Tools::Timestamp::UtcNow().NanosSinceEpoch));
		clientOrderId.InstrumentId(0);
		orderTarget.OrderHeader.OrderId = clientOrderId;
		orderTarget.OrderHeader.Seq = 0;
		orderTarget.OrderProfile.Ticks = ticks;
		orderTarget.OrderProfile.Quantity = 1;   // positive quantity = buy
		std::cout << "Routing create: buy 1 @ ticks " << ticks << " (" << ticks * tickSize << ")\n";
		router.OnOrderTarget(orderTarget);

		// Step 7: Walk the lifecycle as states come back: replace one tick higher once resting, then cancel once the replace confirms.
		bool replaceSent = false, cancelSent = false;
		const int64_t start = Tools::Timestamp::UtcNow().NanosSinceEpoch;
		while (gateway.State() == ILink3::SessionState::Established)
		{
			gateway.Poll();
			if (isResting && !replaceSent)
			{
				Execution::OrderTarget amend = orderTarget;
				amend.OrderTargetAction = Execution::OrderTargetAction::Replace;
				amend.OrderHeader.Seq = 1;
				amend.OrderProfile.Ticks = ticks + 1;
				std::cout << "Routing amend to ticks " << amend.OrderProfile.Ticks << "\n";
				router.OnOrderTarget(amend);
				replaceSent = true;
				isResting = false;   // wait for the modify confirmation before cancelling
			}
			else if (isResting && replaceSent && !cancelSent)
			{
				Execution::OrderTarget cancel = orderTarget;
				cancel.OrderTargetAction = Execution::OrderTargetAction::Cancel;
				cancel.OrderHeader.Seq = 2;
				std::cout << "Routing cancel for order " << cancel.OrderHeader.OrderId << "\n";
				router.OnOrderTarget(cancel);
				cancelSent = true;
			}
			if ((Tools::Timestamp::UtcNow().NanosSinceEpoch - start) / 1'000'000'000LL >= 8)
				break;
		}

		gateway.Disconnect();
		loggerManager.Stop();
		return 0;
	}
	catch (const std::exception& error)
	{
		std::cerr << "error: " << error.what() << "\n";
		return 1;
	}
}
