// Live test of the previous session's recovery, on New Release. A session sends one resting order
// and drops before reading the venue's reports, so they are published under its id while we are
// away; its stored outbound number is then rewound, so the venue refuses the next Establish
// (Terminate 10) and the session is forgotten. The next logon negotiates a new id, and the venue's
// acknowledgment names the forgotten one and the last number it sent under it: the gateway must ask
// for that stream with LastUUID and deliver the reports before anything of the new session. Passing
// means reports carrying the old id arrived through the normal callback, and the session ended
// Established with nothing owed. The venue names as previous the latest session it sent a business
// message under (an empty one is passed over), so the order must have landed before the drop: a
// socket closed on the order's heels resets it unread, and that session is never named.
//
// With an order count above 2500, the venue's cancel-on-disconnect publishes that many cancel
// reports under the old id, and the recovery must run in batches of 2500 before the current stream.
// The orders go out one every `spacingMs`: New Release is said to allow ten messages per rolling
// three seconds before it drops the session, so the default keeps under that, and a faster pace is
// the caller's own risk.
//
//   PreviousSessionTests [settings.json] [marketSegmentId=64] [waitSeconds=0] <instrument> [orderCount=1] [spacingMs=350]

#include "CertOrders.hpp"
#include "CertProgram.hpp"
#include "MarketSegmentGateway.hpp"
#include "SessionStore.hpp"
#include "Timestamp.hpp"
#include "Wire.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace
{
	int g_failures = 0;

	// Report one condition; a false one fails the run.
	void Check(const std::string& what, bool held)
	{
		std::cout << (held ? "  ok:   " : "  FAIL: ") << what << "\n";
		if (!held)
			++g_failures;
	}
}

// Run the scenario; returns the process exit code.
static int Run(ILink3::ILink3Config config, int32_t marketSegmentId, ILink3::CmeLoggerManager& loggerManager, ILink3::CmeLogger& logger, int waitSeconds, const std::vector<std::string>& extraArgs)
{
	// Step 1: The instrument, the parties, a brisk keep-alive, and a session directory of this test's own, page and mirror both wiped so the week starts here.
	Cert::RestingInstrument instrument;
	if (!Cert::BeginOrderTest(config, extraArgs, waitSeconds, 5000, instrument))
		return 1;
	const uint32_t orderCount = extraArgs.size() > 1 ? static_cast<uint32_t>(std::stoul(extraArgs[1])) : 1;
	const int spacingMs = extraArgs.size() > 2 ? std::stoi(extraArgs[2]) : 350;
	const uint64_t partyDetailsListId = Cert::RegisterParties(config, loggerManager);
	const std::filesystem::path sessionDirectory = ILink3::GetEnvironmentDirectoryPath(config.Environment) / "Session" / "PreviousSessionTest";
	const std::filesystem::path mirrorPath = sessionDirectory / ("MSGW_" + std::to_string(marketSegmentId) + ".state");
	std::string pageName = "HFT_" + mirrorPath.string();
	std::replace(pageName.begin(), pageName.end(), '/', '_');
	std::filesystem::remove(std::filesystem::path("/dev/shm") / pageName);
	std::filesystem::remove(mirrorPath);

	// Step 2: Session A logs on (the production paced logon, which rides out the venue's brief refusal of new connections after a recent Terminate), sends one resting buy, and drops before reading the venue's reports: they are published under A while we are away.
	uint64_t firstUuid = 0;
	const uint64_t clientOrderId = static_cast<uint64_t>(Tools::Timestamp::UtcNow().NanosSinceEpoch / 1000);
	{
		ILink3::MarketSegmentGateway first(config, marketSegmentId, &logger, /*useSecondary*/ false, sessionDirectory);
		const int64_t firstStart = Tools::Timestamp::UtcNow().NanosSinceEpoch;
		while (!first.MaybeReconnect(partyDetailsListId))
			if (Tools::Timestamp::UtcNow().NanosSinceEpoch - firstStart > 60'000'000'000LL)
			{
				std::cout << "FAIL: session A could not log on within 60 s\n";
				return 1;
			}
		firstUuid = first.Uuid();
		// One order: its acknowledgment is left unread, so it and the cancel-on-disconnect report are both published while we are away. Many orders: their acknowledgments are read as they come, at a pace the venue's volume controls allow, and the drop leaves that many cancel reports to recover.
		uint32_t acknowledged = 0;
		first.BusinessMessage = [&](const ILink3::FramedMessage& message) { if (message.TemplateId == ILink3::ExecutionReportNew::TemplateId) ++acknowledged; };
		for (uint32_t i = 0; i < orderCount; ++i)
		{
			if (!first.SendOrder(ILink3::NewLimitOrder(instrument.SecurityId, ILink3::SideReq::Buy, 1, instrument.PriceMantissa, ILink3::TimeInForce::Day, clientOrderId + i, config.Parties.AlgoOperatorId, /*partyDetailsListReqId*/ 0, /*orderRequestId*/ clientOrderId + i, config.Parties.Location)))
			{
				std::cout << "FAIL: session A could not send order " << i + 1 << "\n";
				return 1;
			}
			if (orderCount > 1)
			{
				const int64_t pauseUntil = Tools::Timestamp::UtcNow().NanosSinceEpoch + static_cast<int64_t>(spacingMs) * 1'000'000LL;
				while (Tools::Timestamp::UtcNow().NanosSinceEpoch < pauseUntil)
					first.Poll();
			}
		}
		if (orderCount > 1)
		{
			Cert::PollUntil(first, 20, [&] { return acknowledged >= orderCount; });
			std::cout << "Session " << firstUuid << " sent " << orderCount << " orders and read " << acknowledged << " acknowledgments";
		}
		else
		{
			std::this_thread::sleep_for(std::chrono::seconds(1));   // the venue takes the order and its report waits unread in the socket; nothing is read before the drop
			std::cout << "Session " << firstUuid << " sent order " << clientOrderId << " without reading the reply";
		}
		first.DropConnection();
		std::cout << ", then dropped; the venue publishes what follows under " << firstUuid << " while we are away.\n";
	}

	// Step 3: Rewind the stored outbound number, so the venue refuses the next Establish and the session is forgotten; give the venue a moment to process the order and the dropped connection.
	{
		ILink3::SessionStore rewound;
		rewound.Open(sessionDirectory, marketSegmentId);
		rewound.State().OutboundSeqNo = 1;
	}
	std::this_thread::sleep_for(std::chrono::seconds(3));

	// Step 4: The production paced logon: the resume draws the Terminate and the first pause, then a new id, whose acknowledgment names A; the gateway recovers A's stream first.
	Cert::ReportPrinter printer;
	int recoveredFromFirst = 0;
	int deliveredBeforeFirstDone = 0;
	ILink3::MarketSegmentGateway gateway(config, marketSegmentId, &logger, /*useSecondary*/ false, sessionDirectory);
	gateway.BusinessMessage = [&](const ILink3::FramedMessage& message)
	{
		printer(message);
		uint64_t uuid = 0;
		std::memcpy(&uuid, message.Body + sizeof(uint32_t), sizeof(uuid));
		if (uuid == firstUuid)
			++recoveredFromFirst;
		else if (gateway.IsRecoveringPreviousSession())
			++deliveredBeforeFirstDone;
	};
	const int64_t start = Tools::Timestamp::UtcNow().NanosSinceEpoch;
	while (!gateway.MaybeReconnect(partyDetailsListId))
		if (Tools::Timestamp::UtcNow().NanosSinceEpoch - start > 150'000'000'000LL)
		{
			std::cout << "FAIL: no session within 150 s\n";
			return 1;
		}
	Cert::PollUntil(gateway, 120, [&] { return gateway.State() == ILink3::SessionState::Established && !gateway.IsClientBehindExchangeInboundSeqNum(); });

	// Step 5: Judge, then clean up: pull anything still working and close.
	std::cout << "\nVerdict:\n";
	Check("a new session id was negotiated", gateway.Uuid() != firstUuid);
	Check("reports carrying the forgotten id were delivered (" + std::to_string(recoveredFromFirst) + ")", recoveredFromFirst > 0);
	if (orderCount == 1)
		Check("the order's report is among them", printer.Received(ILink3::ExecutionReportNew::TemplateId) + printer.Received(ILink3::ExecutionReportReject::TemplateId) > 0);
	else
		Check("every order's cancel-on-disconnect report is among them (" + std::to_string(printer.Received(ILink3::ExecutionReportCancel::TemplateId)) + " of " + std::to_string(orderCount) + ")", printer.Received(ILink3::ExecutionReportCancel::TemplateId) >= static_cast<int>(orderCount));
	Check("nothing of the new session was delivered before the old stream was done", deliveredBeforeFirstDone == 0);
	Check("established with nothing owed", gateway.State() == ILink3::SessionState::Established && !gateway.IsClientBehindExchangeInboundSeqNum());
	gateway.CancelAllOrders();
	Cert::PollFor(gateway, 2);
	gateway.Disconnect("previous session test");
	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}

int main(int argc, char** argv)
{
	return Cert::RunCertProgram(argc, argv, Run);
}
