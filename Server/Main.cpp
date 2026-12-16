// The CME trading server process, settings-driven: one file names the environment's pieces
// (credentials, instruments, market-data channels), the market-segment layout, and the
// order-entry transport, and the process brings them up in order — settings, trading server
// with its instrument catalog, alert wiring, then the venue sessions and pinned per-segment
// threads — then runs until asked to stop.
//
// The transport choice happens once, in step 4: it is the only place a runtime setting becomes a
// type, and the whole stack beneath it is stamped out statically for kernel sockets or for kernel
// bypass, with no indirection on the trading path.
//
// A logging server must already be listening beside this process — the hub connects out to it at
// construction, and everything the strategies and the venue exchange is recorded through that tap.
//
//   CmeServer <NewRelease|Cert|Production>

#include "CmeServer.hpp"
#include "ZfConnection.hpp"
#include "EfViReceiver.hpp"
#include "AlertManager.hpp"
#include "Application.hpp"

#include <magic_enum.hpp>

#include <chrono>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <span>
#include <thread>
#include <vector>

int main(int argc, char** argv)
{
	const std::optional<ILink3::Environment> environment = argc > 1 ? magic_enum::enum_cast<ILink3::Environment>(argv[1]) : std::nullopt;
	if (!environment)
	{
		std::cerr << "usage: CmeServer <NewRelease|Cert|Production>\n";
		return 2;
	}

	Tools::Clock::SetMode(Tools::ClockMode::Realtime);

	try
	{
		// Step 1: This week's CME files — the instrument universe and the channel map the exchange
		// publishes — downloaded once per trading week and read from that week's own directory.
		Server::StageWeeklyConfigFiles(*environment);

		// Step 2: Settings — the environment's own file, then everything it stages beside it.
		Server::CmeServerConfig config = Server::CmeServerConfig::Load(*environment);
		std::cout << "CmeServer settings: " << config.ToString() << "\n";
		Server::MarketSegmentAllocations marketSegmentAllocations = Server::MarketSegmentAllocations::Load(config.GetMarketSegmentAllocationsFilePath());
		ILink3::ILink3Config ilink3Config = ILink3::ILink3Config::Load(config.GetILink3ConfigFilePath(), config.GetMsgwConfigFilePath());
		const SecDef::Products products = SecDef::Products::Load(config.GetProductsFilePath());
		if (products.IsEmpty())
			std::cout << "CmeServer: no product summary at " << config.GetProductsFilePath().string() << " — every future is unpriced and the server will refuse to trade it; stage the week with Scripts/fetch-config.sh.\n";
		SecDef::SecDefFile secdef = SecDef::SecDefFile::Load(config.GetSecDefFilePath(), products);
		std::cout << "CmeServer: " << secdef.FutureCount() << " futures, " << secdef.SpreadCount() << " spreads; " << secdef.UnpricedFutureCount() << " futures unpriced (point value unresolved: listed, never tradeable).\n";
		Server::StageExchangeRates(config, secdef);
		Mdp3::MDP3Configs channels = Mdp3::MDP3Configs::Load(config.GetMDP3ConfigFilePath());

		// The environment is named twice — once here, once in the credentials it points at — and trading
		// one environment's session against another's staged instruments is not a mistake to discover live.
		if (ilink3Config.Environment != config.Environment)
			throw std::runtime_error("CmeServer: settings name environment " + std::string(magic_enum::enum_name(config.Environment))
				+ " but its credentials are for " + std::string(magic_enum::enum_name(ilink3Config.Environment)));

		// Step 3: The shared-memory hub the strategies connect to. It is built here, before the server
		// that drives it, so the alert wiring can attach to its context without depending on the server.
		// The server checks its CalendarPublisher runs before posting its header when the settings require one.
		const Provider::ServerHeader serverHeader = Server::MakeServerHeader(config, marketSegmentAllocations, secdef);
		Provider::Server::IsCalendarRequired = config.IsCalendarRequired;
		std::unique_ptr<Provider::Server> server = std::make_unique<Provider::Server>(serverHeader);
		Provider::AlertManager alertManager(server->Context());

		// Step 4: The trading server, stamped for the transport the settings chose — it takes the hub,
		// the full instrument catalog, and one gateway and market-data channel per segment.
		const bool bypassOrders = config.ILink3Transport == "TcpDirect";
		const bool bypassMarketData = config.MarketDataTransport == "EfVi";
		std::unique_ptr<Server::ICmeServer> cmeServer;
		if (bypassOrders && bypassMarketData)
			cmeServer = std::make_unique<Server::BasicCmeServer<ILink3::ZfConnection, Mdp3::EfViReceiver>>(std::move(server), config, marketSegmentAllocations, ilink3Config, secdef, channels);
		else if (bypassOrders)
			cmeServer = std::make_unique<Server::BasicCmeServer<ILink3::ZfConnection>>(std::move(server), config, marketSegmentAllocations, ilink3Config, secdef, channels);
		else if (bypassMarketData)
			cmeServer = std::make_unique<Server::BasicCmeServer<ILink3::TcpConnection, Mdp3::EfViReceiver>>(std::move(server), config, marketSegmentAllocations, ilink3Config, secdef, channels);
		else
			cmeServer = std::make_unique<Server::CmeServer>(std::move(server), config, marketSegmentAllocations, ilink3Config, secdef, channels);

		// Step 5: Alerts — service-thread exceptions and order rejections fan out to the operators.
		cmeServer->Exception = [&alertManager](const std::exception& error)
		{
			alertManager.OnException(error);
		};
		cmeServer->OrderRejected = [&alertManager](const Execution::OrderRejected& orderRejected, const std::string& message)
		{
			alertManager.OnOrderRejected(orderRejected, message);
		};

		// Step 6: Open the order sessions, join the market-data feeds, start the pinned per-segment threads. A start that fails is alerted before it is fatal: the operator must hear it, not just whoever is watching this console.
		try
		{
			cmeServer->Start();
		}
		catch (const std::exception& error)
		{
			alertManager.OnException(error);
			std::this_thread::sleep_for(std::chrono::seconds(2));   // the alert leaves on its own thread; give it the moment it needs before the process goes
			throw;
		}
		std::cout << "CmeServer running (" << config.ILink3Transport << " transport). Ctrl+C stops." << std::endl;

		// Step 7: Stop cleanly when Tools::Application catches Ctrl+C (it installs the handlers), then park the main thread until it does. Priority 1, ahead of the
		// library's own exit actions (all 0, run in the order added): the trading threads are joined and the orders pulled before the client rings are disposed, and the
		// message-efficiency counts are posted before the audit link closes.
		Tools::Application::AddExitAction("CmeServer.Stop", 1, [&cmeServer]()
		{
			std::cout << "CmeServer stopping..." << std::endl;
			cmeServer->Stop();
			std::cout << "CmeServer stopped." << std::endl;   // here, not after main's wait: after a signal main never returns, the signal thread ends the process
		});
		while (!Tools::Application::IsExiting())
			std::this_thread::sleep_for(std::chrono::milliseconds(100));
		// Why: the exit chain runs on the signal thread; returning before it ends would destroy the server under CmeServer.Stop. After a signal this call never returns.
		Tools::Application::OnExit();
		return 0;
	}
	catch (const std::exception& error)
	{
		std::cerr << "CmeServer failed: " << error.what() << "\n";
		return 1;
	}
}
