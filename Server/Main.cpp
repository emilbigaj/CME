// The CME trading server process, settings-driven: one file names the environment's pieces
// (credentials, instruments, market-data channels), the market-segment layout, and the
// order-entry transport, and the process brings them up in order — settings, trading server
// with its instrument catalog, alert wiring, then the venue sessions and pinned per-segment
// threads — then runs until asked to stop.
//
// The transport choice happens once, in step 2: it is the only place a runtime setting becomes a
// type, and the whole stack beneath it is stamped out statically for kernel sockets or for kernel
// bypass, with no indirection on the trading path.
//
// A logging server must already be listening beside this process — the hub connects out to it at
// construction, and everything the strategies and the venue exchange is recorded through that tap.
//
//   CmeServer <CmeServer.json>

#include "CmeServer.hpp"
#include "ZfConnection.hpp"
#include "EfViReceiver.hpp"
#include "AlertManager.hpp"
#include "Application.hpp"

#include <chrono>
#include <iostream>
#include <memory>
#include <thread>

int main(int argc, char** argv)
{
	if (argc < 2)
	{
		std::cerr << "usage: CmeServer <CmeServer.json>\n";
		return 2;
	}

	try
	{
		// Step 1: Settings — the server's own file, then everything it references.
		Server::CmeServerConfig config = Server::CmeServerConfig::Load(argv[1]);
		std::cout << "CmeServer settings: " << config.ToString() << "\n";
		Server::MarketSegmentAllocations marketSegmentAllocations = Server::MarketSegmentAllocations::Load(config.MarketSegmentsPath);
		ILink3::ILink3Config ilink3Config = ILink3::ILink3Config::Load(config.ILink3ConfigPath);
		SecDef::SecDefFile secdef = SecDef::SecDefFile::Load(config.SecDefPath);
		Mdp3::ChannelConfigs channels = Mdp3::ChannelConfigs::Load(config.ChannelConfigPath);

		// Step 2: The trading server, stamped for the transport the settings chose — shared-memory hub,
		// full instrument catalog, one gateway and market-data channel per segment.
		const bool bypassOrders = config.ILink3Transport == "TcpDirect";
		const bool bypassMarketData = config.MarketDataTransport == "EfVi";
		std::unique_ptr<Server::ICmeServer> cmeServer;
		if (bypassOrders && bypassMarketData)
			cmeServer = std::make_unique<Server::BasicCmeServer<ILink3::ZfConnection, Mdp3::EfViReceiver>>(config, marketSegmentAllocations, ilink3Config, secdef, channels);
		else if (bypassOrders)
			cmeServer = std::make_unique<Server::BasicCmeServer<ILink3::ZfConnection>>(config, marketSegmentAllocations, ilink3Config, secdef, channels);
		else if (bypassMarketData)
			cmeServer = std::make_unique<Server::BasicCmeServer<ILink3::TcpConnection, Mdp3::EfViReceiver>>(config, marketSegmentAllocations, ilink3Config, secdef, channels);
		else
			cmeServer = std::make_unique<Server::CmeServer>(config, marketSegmentAllocations, ilink3Config, secdef, channels);

		// Step 3: Alerts — service-thread exceptions and order rejections fan out to the operators.
		Provider::AlertManager alertManager(cmeServer->Server().Context());
		cmeServer->Exception = [&alertManager](const std::exception& error)
		{
			alertManager.OnException(error);
		};
		cmeServer->OrderRejected = [&alertManager](const Execution::OrderRejected& orderRejected, const std::string& message)
		{
			alertManager.OnOrderRejected(orderRejected, message);
		};

		// Step 4: Open the order sessions, join the market-data feeds, start the pinned per-segment threads.
		cmeServer->Start();
		std::cout << "CmeServer running (" << config.ILink3Transport << " transport). Ctrl+C stops." << std::endl;

		// Step 5: Stop cleanly when Tools::Application catches Ctrl+C (it installs the handlers), then park the main thread until it does.
		Tools::Application::AddExitAction("CmeServer.Stop", [&cmeServer]()
		{
			std::cout << "CmeServer stopping..." << std::endl;
			cmeServer->Stop();
		});
		while (!Tools::Application::IsExiting())
			std::this_thread::sleep_for(std::chrono::milliseconds(100));

		std::cout << "CmeServer stopped." << std::endl;
		return 0;
	}
	catch (const std::exception& error)
	{
		std::cerr << "CmeServer failed: " << error.what() << "\n";
		return 1;
	}
}
