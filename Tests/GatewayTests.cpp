// A live test that the gateway's heartbeat keeps a session alive: connect, log in, poll for a
// while, and check the session is still open at the end. CME drops a session silent for two
// keep-alive intervals, so this asks for the shortest keep-alive (5s) and runs across several.
// Session messages only — no business message is sent, so nothing reaches the audit trail.
//
// The same session code runs over either transport: kernel sockets, or TCPDirect kernel bypass
// on the Solarflare port the kernel routes the gateway over (ZF_ATTR may still set other attributes):
//
//   ILink3Gateway <settings.json> [marketSegmentId = 99] [seconds = 20] [kernel | tcpdirect] [primary | secondary]
//   ILink3Gateway /mnt/S/CME/Production/Config/ILink3.json 64 60 tcpdirect secondary

#include "ILink3Config.hpp"
#include "CmeLogger.hpp"
#include "MarketSegmentGateway.hpp"
#include "ZfConnection.hpp"
#include "Timestamp.hpp"

#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>

// Log in over the chosen transport, hold the session on heartbeats, close it in pairs; returns the exit code.
template <typename Connection>
int Run(const ILink3::ILink3Config& config, int32_t marketSegmentId, int64_t seconds, bool useSecondary)
{
	// Step 1: Start the background logger for this connection.
	ILink3::CmeLoggerManager loggerManager;
	ILink3::CmeLogger& logger = loggerManager.NewLogger(config.Environment, marketSegmentId);
	loggerManager.Start();

	// Step 2: Build the gateway, connect, and log in.
	ILink3::BasicMarketSegmentGateway<Connection> gateway(config, marketSegmentId, &logger, useSecondary);
	gateway.Connect();
	std::cout << "Connected to segment " << marketSegmentId << (useSecondary ? " backup" : " primary") << "; logging in...\n";
	if (!gateway.Logon())
	{
		std::cout << "Logon failed.\n";
		loggerManager.Stop();
		return 1;
	}
	std::cout << "Session established (UUID=" << gateway.Uuid() << ", keep-alive " << config.KeepAliveIntervalMs << "ms). Holding for " << seconds << "s...\n";

	// Step 3: Poll the gateway in a loop; report every 5 seconds that the session is still up.
	const int64_t start = Tools::Timestamp::UtcNow().NanosSinceEpoch;
	int64_t nextReport = 5;
	while (gateway.State() == ILink3::SessionState::Established)
	{
		gateway.Poll();
		const int64_t elapsed = (Tools::Timestamp::UtcNow().NanosSinceEpoch - start) / 1'000'000'000LL;
		if (elapsed >= nextReport)
		{
			std::cout << "  ...alive at " << elapsed << "s\n";
			nextReport += 5;
		}
		if (elapsed >= seconds)
			break;
	}

	// Step 4: Report the outcome. Still established = the heartbeat kept it alive.
	const bool stillUp = gateway.State() == ILink3::SessionState::Established;
	std::cout << (stillUp ? "SESSION SURVIVED — keep-alive works.\n" : "SESSION DROPPED — CME closed it.\n");

	// Step 5: Close cleanly (our Terminate, then CME's) and flush the logger.
	gateway.Disconnect();
	loggerManager.Stop();
	if (logger.DroppedCount() > 0)
		std::cout << "WARNING: logger dropped " << logger.DroppedCount() << " entries\n";
	return stillUp ? 0 : 1;
}

int main(int argc, char** argv)
{
	// Step 1: Read arguments.
	if (argc < 2)
	{
		std::cerr << "usage: ILink3Gateway <settings.json> [marketSegmentId=99] [seconds=20] [kernel|tcpdirect] [primary|secondary]\n";
		return 2;
	}
	const std::string configPath = argv[1];
	const int32_t marketSegmentId = (argc > 2) ? std::stoi(argv[2]) : 99;
	const int64_t seconds = (argc > 3) ? std::stoll(argv[3]) : 20;
	const std::string transport = (argc > 4) ? argv[4] : "kernel";
	const bool useSecondary = (argc > 5) && std::string(argv[5]) == "secondary";
	if (transport != "kernel" && transport != "tcpdirect")
	{
		std::cerr << "transport must be kernel or tcpdirect\n";
		return 2;
	}

	try
	{
		// Step 2: Load settings, and ask for the shortest keep-alive so the test is quick.
		ILink3::ILink3Config config = ILink3::ILink3Config::Load(configPath);
		config.KeepAliveIntervalMs = 5000;

		// Step 3: Run the same session over the chosen transport.
		if (transport == "tcpdirect")
		{
			std::cout << "Transport: TCPDirect on the port the kernel routes the gateway over\n";
			return Run<ILink3::ZfConnection>(config, marketSegmentId, seconds, useSecondary);
		}
		std::cout << "Transport: kernel sockets\n";
		return Run<ILink3::TcpConnection>(config, marketSegmentId, seconds, useSecondary);
	}
	catch (const std::exception& exception)
	{
		std::cerr << "ERROR: " << exception.what() << "\n";
		return 1;
	}
}
