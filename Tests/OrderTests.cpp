// A live test that sends one real order and shows CME's response. It looks the instrument up in the
// security-definition file for its market segment and price band, logs in to that segment, sends a
// Limit buy priced below the market so the order rests rather than fills, then polls for the reply.
//
//   ILink3Order <settings.json> <secdef.dat> <securityId>

#include "ILink3Config.hpp"
#include "ILink3Sbe.hpp"
#include "CmeLogger.hpp"
#include "MarketSegmentGateway.hpp"
#include "Wire.hpp"
#include "Timestamp.hpp"
#include "SecDefFile.hpp"

#include <cmath>
#include <cstdint>
#include <iostream>
#include <string>

int main(int argc, char** argv)
{
	// Step 1: Read arguments.
	if (argc < 4)
	{
		std::cerr << "usage: ILink3Order <settings.json> <secdef.dat> <securityId>\n";
		return 2;
	}
	const std::string configPath = argv[1];
	const std::string secdefPath = argv[2];
	const int32_t securityId = std::stoi(argv[3]);

	try
	{
		// Step 2a: Look the instrument up to get its market segment and today's price band.
		SecDef::SecDefFile secdef = SecDef::SecDefFile::Load(secdefPath);
		const SecDef::SecDef* instrument = secdef.GetBySecurityId(securityId);
		if (instrument == nullptr)
		{
			std::cerr << "SecurityID " << securityId << " not found in secdef.\n";
			return 1;
		}
		const int32_t marketSegmentId = instrument->MarketSegmentID;
		const double tickSize = instrument->InstrumentHeader256.AsInstrumentHeader().TickSize;
		// A resting buy just above the daily low limit. Anchoring near prior settle breaks whenever the
		// market has moved since the file was written: CME's dynamic band hugs the LAST trade, and a buy
		// above last-plus-delta rejects (2179). The dynamic high band can never sit below the daily low
		// limit, so low-limit-plus-a-few-ticks is inside every band and deep enough that it never fills.
		const double anchor = instrument->LowLimitPrice > 0.0 ? instrument->LowLimitPrice
			: (instrument->LowLimitPrice + instrument->HighLimitPrice) / 2.0;
		const double priceDisplay = (std::floor(anchor / tickSize) + 4.0) * tickSize;
		// The wire carries the Globex price (conventional / DisplayFactor) as a PRICE9 mantissa.
		const int64_t globexPrice = std::llround(priceDisplay / instrument->DisplayFactor());
		const int64_t priceMantissa = globexPrice * 1'000'000'000LL;
		std::cout << "Instrument " << securityId << " on segment " << marketSegmentId
		          << ": resting buy at " << priceDisplay << " (globex " << globexPrice
		          << ", ref " << instrument->ReferencePrice
		          << ", band [" << instrument->LowLimitPrice << ", " << instrument->HighLimitPrice << "])\n";

		// Step 2b: Load settings and start the background logger.
		ILink3::ILink3Config config = ILink3::ILink3Config::Load(configPath);
		ILink3::CmeLoggerManager loggerManager;
		ILink3::CmeLogger& logger = loggerManager.NewLogger(
			config.Environment, marketSegmentId);
		loggerManager.Start();

		// Step 3: Register the parties on the Service Gateway if configured, so the order references the registered id; on any failure the id stays 0 and the order falls back to on-demand.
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

		// Step 4: Build the trading gateway and print each business reply it hands back.
		ILink3::MarketSegmentGateway gateway(config, marketSegmentId, &logger);
		int replyCount = 0;
		gateway.BusinessMessage = [&](const ILink3::FramedMessage& message)
		{
			std::cout << "\nCME replied with " << ILink3::ToObjectType(message.TemplateId) << ":\n"
			          << ILink3::ToJsonLine(message.TemplateId, message.Body) << "\n";
			++replyCount;
		};

		// Step 5: Connect and log in.
		gateway.Connect();
		if (!gateway.Logon())
		{
			std::cout << "Logon failed.\n";
			loggerManager.Stop();
			return 1;
		}
		gateway.SetPartyDetailsListId(partyDetailsListId);
		std::cout << "Session established. Sending a NewOrderSingle ("
		          << (partyDetailsListId != 0 ? "registered parties" : "on-demand parties") << ")...\n";

		// Step 6: Send one Limit buy of 1 lot at the resting price; registered mode sends the order alone referencing the id, on-demand pairs it with a definition (id 0).
		ILink3::NewOrderSingle order = ILink3::NewLimitOrder( securityId, ILink3::SideReq::Buy, /*quantity*/ 1, priceMantissa, ILink3::TimeInForce::Day,
			/*clientOrderId*/ 10001, /*senderId*/ config.Parties.AlgoOperatorId,
			/*partyDetailsListReqId*/ 0, /*orderRequestId*/ 1, /*location*/ config.Parties.Location);
		gateway.SendOrder(order);

		// Step 7: Poll for a fixed few seconds so every reply arrives.
		const int64_t start = Tools::Timestamp::UtcNow().NanosSinceEpoch;
		while (gateway.State() == ILink3::SessionState::Established)
		{
			gateway.Poll();
			if ((Tools::Timestamp::UtcNow().NanosSinceEpoch - start) / 1'000'000'000LL >= 5)
				break;
		}
		if (replyCount == 0)
			std::cout << "No reply within 5s.\n";

		// Step 8: Close cleanly and flush the logger.
		gateway.Disconnect();
		loggerManager.Stop();
		return replyCount > 0 ? 0 : 1;
	}
	catch (const std::exception& exception)
	{
		std::cerr << "ERROR: " << exception.what() << "\n";
		return 1;
	}
}
