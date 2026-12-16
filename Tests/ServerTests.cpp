// A live test of the whole trading-server seam. It starts the CME server exactly as production
// does — the environment's own settings, segment allocations, core groups and staged files — then
// plays the strategy side through the library's own client (Provider::Client — the handshake,
// channel layout, client-side risk check and callbacks a C++ strategy uses): connect, allocate an
// instrument, set the algo live, then send order targets and read back what the server publishes.
// Every hop crosses the seam:
// strategy channel -> server -> router -> CME -> router -> server -> strategy channel.
//
// The default walk drives every order path the server has, checking each answer as it comes:
//   1. create (buy 2, two ticks under the bid)   -> acknowledged and working
//   2. reduce to 1 at the same price             -> acknowledged, quantity 1
//   3. replace one tick lower                    -> acknowledged at the new price
//   4. cancel                                    -> done, cancelled
//   5. create far outside the price band         -> done and rejected, the state ahead of the reject
//   6. buy 1 at the ask, then sell 1 at the bid  -> both filled, flat again
//   7. the server's stop                         -> cancel-all confirmed, then Terminate in pairs
// (A manual order — booked to a strategy other than its client — only comes from the C# GUI: the
// library's client always books to itself, so this walk sends algo orders only.)
// Two failure-path modes keep the older single-order walk: "leave" keeps the order working for the
// next run to recover by retransmission; "drop" kills the connection mid-run so this run must
// reconnect and recover it. A logging server must already be listening beside the hub.
//
//   CmeServerTests <NewRelease|Cert> <securityId> [walk|leave|drop]

#include "CmeServer.hpp"
#include "ILink3Config.hpp"
#include "SecDefFile.hpp"
#include "Allocate.hpp"
#include "Context.hpp"
#include "Order.hpp"
#include "OrderIdAllocator.hpp"
#include "SharedArray.hpp"
#include "MarketByPrice.hpp"
#include "Socket.hpp"
#include "Client.hpp"

#include <magic_enum.hpp>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <vector>

// The strategy side of the seam: the library's client, and what came back, in arrival order.
class StrategySide
{
	Provider::Client& _client;
	std::optional<Execution::OrderState> _lastState;

public:
	int32_t InstrumentId;
	std::vector<std::string> Arrivals;   // one line per message read, in the order the server published them
	int32_t Failures = 0;

	StrategySide(Provider::Client& client, int32_t instrumentId) : _client(client), InstrumentId(instrumentId)
	{
		_client.OrderState = [this](const Execution::OrderState& orderState)
		{
			Arrivals.push_back("OrderState " + std::string(magic_enum::enum_name(orderState.OrderStateStatus)) + "/" + std::string(magic_enum::enum_name(orderState.OrderStateReason)));
			std::cout << "   <- OrderState: " << orderState.ToString() << std::endl;
			_lastState = orderState;
		};
		_client.OrderRejected = [this](const Execution::OrderRejected& orderRejected)
		{
			Arrivals.push_back("OrderRejected " + std::string(magic_enum::enum_name(orderRejected.OrderTargetAction)));
			std::cout << "   <- OrderRejected: " << orderRejected.ToString() << std::endl;
		};
		_client.Fill = [this](const Execution::Fill& fill)
		{
			Arrivals.push_back("Fill " + std::to_string(fill.Quantity));
			std::cout << "   <- Fill: " << fill.ToString() << std::endl;
		};
	}

	// A new order on the instrument: the client allocates its id and books it to itself.
	Execution::OrderTarget NewOrder(int32_t ticks, int32_t quantity)
	{
		Execution::OrderTarget orderTarget{};
		orderTarget.OrderHeader.OrderId.InstrumentId(InstrumentId);
		orderTarget.OrderTargetAction = Execution::OrderTargetAction::Create;
		orderTarget.OrderTargetStatus = Execution::OrderStateStatus::Active;
		orderTarget.OrderProfile.Ticks = ticks;
		orderTarget.OrderProfile.Quantity = quantity;
		return orderTarget;
	}

	// Send through the client (create, or the next revision of an existing order); a refusal on the client side counts as a failure.
	void Send(Execution::OrderTarget& orderTarget, const std::string& label)
	{
		const bool sent = _client.OnOrderTarget(orderTarget);
		std::cout << "\n>> " << label << " (seq " << orderTarget.OrderHeader.Seq << ", " << magic_enum::enum_name(orderTarget.OrderTargetAction)
		          << ", ticks " << orderTarget.OrderProfile.Ticks << ", quantity " << orderTarget.OrderProfile.Quantity << ")" << (sent ? "" : " — REFUSED by the client") << std::endl;
		if (!sent)
			++Failures;
	}

	// Pump the client until an order state for this order satisfies the condition, or the time runs out.
	std::optional<Execution::OrderState> AwaitState(const Execution::OrderTarget& orderTarget, const std::function<bool(const Execution::OrderState&)>& condition, int milliseconds = 10'000)
	{
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(milliseconds);
		while (std::chrono::steady_clock::now() < deadline)
		{
			_lastState.reset();
			_client.ReadSocket();
			if (_lastState && _lastState->OrderHeader.OrderId == orderTarget.OrderHeader.OrderId && condition(*_lastState))
				return _lastState;
			if (!_lastState)
				std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
		return std::nullopt;
	}

	// Keep reading for a moment so anything published right behind the awaited state (a reject after its Done) is recorded too.
	void Drain(int milliseconds = 500)
	{
		AwaitState(Execution::OrderTarget{}, [](const Execution::OrderState&) { return false; }, milliseconds);
	}

	// One pass/fail line; failures are counted for the exit code.
	void Check(const std::string& what, bool passed)
	{
		std::cout << (passed ? "   PASS: " : "   FAIL: ") << what << std::endl;
		if (!passed)
			++Failures;
	}
};

int main(int argc, char** argv)
{
	if (argc < 3)
	{
		std::cerr << "usage: CmeServerTests <NewRelease|Cert> <securityId> [walk|leave|drop]\n";
		return 2;
	}
	const std::optional<ILink3::Environment> environment = magic_enum::enum_cast<ILink3::Environment>(argv[1]);
	if (!environment || *environment == ILink3::Environment::Production)
	{
		std::cerr << "CmeServerTests trades: NewRelease or Cert only.\n";
		return 2;
	}
	const int32_t securityId = std::stoi(argv[2]);
	const std::string mode = argc > 3 ? argv[3] : "walk";

	// This drives the real venue, so it is a realtime server: the hub refuses to build a Simulation server against a live session.
	Tools::Clock::SetMode(Tools::ClockMode::Realtime);

	try
	{
		// Step 1: Everything the server loads, from the environment's own files — the same sequence as the server's main.
		Server::StageWeeklyConfigFiles(*environment);
		const Server::CmeServerConfig serverConfig = Server::CmeServerConfig::Load(*environment);
		const Server::MarketSegmentAllocations marketSegments = Server::MarketSegmentAllocations::Load(serverConfig.GetMarketSegmentAllocationsFilePath());
		const ILink3::ILink3Config config = ILink3::ILink3Config::Load(serverConfig.GetILink3ConfigFilePath());
		SecDef::SecDefFile secdef = SecDef::SecDefFile::Load(serverConfig.GetSecDefFilePath());
		const Mdp3::MDP3Configs channels = Mdp3::MDP3Configs::Load(serverConfig.GetMDP3ConfigFilePath());

		// Step 2: The instrument, and the core group its segment runs in — the channel the strategy side talks on.
		const SecDef::SecDef* instrument = secdef.GetBySecurityId(securityId);
		if (instrument == nullptr)
			throw std::runtime_error("SecurityID " + std::to_string(securityId) + " is not in the staged security definitions");
		const int32_t instrumentHeaderId = static_cast<int32_t>(instrument - secdef.Instruments().data());   // catalog order == header id
		int32_t coreGroupId = -1;
		for (const Server::MarketSegmentAllocation& segment : marketSegments.Segments)
			if (segment.MarketSegmentId == instrument->MarketSegmentID)
				coreGroupId = segment.CoreGroupId;
		if (coreGroupId < 0)
			throw std::runtime_error("SecurityID " + std::to_string(securityId) + " is on segment " + std::to_string(instrument->MarketSegmentID) + ", which this server does not run");
		const double tickSize = instrument->InstrumentHeader.State.TickSize;

		// Step 3: Start the server.
		const Provider::ServerHeader serverHeader = Server::MakeServerHeader(serverConfig, marketSegments, secdef);
		const std::filesystem::path serverDirectory = serverHeader.ServerName.ToString();
		Server::CmeServer cme(std::make_unique<Provider::Server>(serverHeader), serverConfig, marketSegments, config, secdef, channels);
		cme.Exception = [](const std::exception& error) { std::cout << "   (server alert) " << error.what() << std::endl; };
		cme.Start();
		std::cout << "Server started." << std::endl;

		// Step 4: Connect as a strategy through the library's client — its handshake, channel layout and recovery — and allocate the instrument.
		Provider::Client client("CmeSeamTest", serverConfig.ServerName + "_" + std::string(magic_enum::enum_name(*environment)));
		client.GetInstrument(instrumentHeaderId);
		int32_t instrumentId = -1;
		if (!client.ClientContext.TryGetInstrumentId(instrumentHeaderId, instrumentId))
			throw std::runtime_error("the instrument was not allocated");
		client.GetPosition(instrumentId);   // the position row: GetInstrument is data only
		std::cout << "Connected as client " << client.ClientId << " on core group " << coreGroupId << "; allocated instrument " << instrumentId << "." << std::endl;
		StrategySide strategy(client, instrumentId);

		// Step 5: Set the algo live through the hub, as the GUI does — the hub writes the position row and echoes it to the client, whose risk check refuses algo orders while paused (an exchange reject pauses it again).
		const auto setAlgoLive = [&]()
		{
			cme.Server().OnControlAlgoStatus(client.ClientId, instrumentId, Execution::AlgoStatus::Live);
			const auto liveDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
			while (client.ClientContext.GetPositionHeader(instrumentId).GetReadonlyRef().AlgoStatus != Execution::AlgoStatus::Live)
			{
				if (std::chrono::steady_clock::now() >= liveDeadline)
					throw std::runtime_error("the algo-live echo never reached the client");
				client.ReadSocket();
				std::this_thread::sleep_for(std::chrono::milliseconds(1));
			}
			std::cout << "Algo set live." << std::endl;
		};
		setAlgoLive();

		// Step 6: Wait for a two-sided live book.
		Socket::SharedArray<Data::MarketByPrice64> books((serverDirectory / "MarketsByPrice").string(), serverHeader.InstrumentIds.Length(), Tools::Access::Read);
		Data::MarketByPrice64 book{};
		const auto bookDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
		while (book.Bids.Count() == 0 || book.Asks.Count() == 0)
		{
			if (std::chrono::steady_clock::now() >= bookDeadline)
				throw std::runtime_error("no two-sided live book within 15s");
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
			book = books[instrumentId].Read();
		}
		std::cout << "Live book: " << book.BestBid().Quantity << " x " << book.BestBid().Ticks * tickSize << " / " << book.BestAsk().Ticks * tickSize << " x " << book.BestAsk().Quantity << std::endl;

		// Step 6b: The trading status the strategy reads in its instrument header comes from the feed's security status (or the snapshot's) — never left Unknown once the book is live.
		const Data::TradingStatus tradingStatus = client.ClientContext.GetInstrument(instrumentId).Header().State.TradingStatus;
		std::cout << "Trading status: " << magic_enum::enum_name(tradingStatus) << std::endl;
		strategy.Check("0. the instrument has a trading status from the feed", tradingStatus != Data::TradingStatus::Unknown);

		const auto isWorking = [](const Execution::OrderState& state) { return state.OrderStateStatus == Execution::OrderStateStatus::Active && state.ExchangeOrderId != 0; };
		const auto isDone = [](const Execution::OrderState& state) { return state.OrderStateStatus == Execution::OrderStateStatus::Done; };

		if (mode == "leave" || mode == "drop")
		{
			// Step 7 (failure paths): one order at the bid; leave it working, or drop the connection under it and cancel on the resumed session.
			Execution::OrderTarget order = strategy.NewOrder(book.BestBid().Ticks, 1);
			strategy.Send(order, "create at the bid");
			strategy.Check("acknowledged and working", strategy.AwaitState(order, isWorking).has_value());
			if (mode == "drop")
			{
				std::cout << "Dropping the connection (reconnect test)..." << std::endl;
				cme.DropConnections();
				std::this_thread::sleep_for(std::chrono::seconds(4));
				order.OrderTargetAction = Execution::OrderTargetAction::Cancel;
				order.OrderHeader.Seq = 2;
				order.OrderProfile = Execution::OrderProfile::Cancel();
				strategy.Send(order, "cancel on the resumed session");
				strategy.Check("cancelled after the reconnect", strategy.AwaitState(order, isDone, 20'000).has_value());
			}
			else
				std::cout << "Leaving the order working (retransmission test)." << std::endl;
		}
		else
		{
			// Step 7a: Create, reduce, replace, cancel — one order through every modify path.
			const int32_t restTicks = book.BestBid().Ticks - 2;
			Execution::OrderTarget order = strategy.NewOrder(restTicks, 2);
			strategy.Send(order, "1. create buy 2, two ticks under the bid");
			const std::optional<Execution::OrderState> created = strategy.AwaitState(order, isWorking);
			strategy.Check("1. acknowledged and working with an exchange order id", created.has_value());

			order.OrderTargetAction = Execution::OrderTargetAction::Reduce;
			order.OrderHeader.Seq = 2;
			order.OrderProfile.Quantity = 1;
			strategy.Send(order, "2. reduce to 1 at the same price");
			const std::optional<Execution::OrderState> reduced = strategy.AwaitState(order, [](const Execution::OrderState& state) { return state.OrderHeader.Seq == 2; });
			strategy.Check("2. reduce acknowledged at quantity 1, same price", reduced && reduced->OrderProfile.Quantity == 1 && reduced->OrderProfile.Ticks == restTicks);

			order.OrderTargetAction = Execution::OrderTargetAction::Replace;
			order.OrderHeader.Seq = 3;
			order.OrderProfile.Ticks = restTicks - 1;
			strategy.Send(order, "3. replace one tick lower");
			const std::optional<Execution::OrderState> replaced = strategy.AwaitState(order, [](const Execution::OrderState& state) { return state.OrderHeader.Seq == 3; });
			strategy.Check("3. replace acknowledged at the new price", replaced && replaced->OrderProfile.Ticks == restTicks - 1);

			order.OrderTargetAction = Execution::OrderTargetAction::Cancel;
			order.OrderHeader.Seq = 4;
			order.OrderProfile = Execution::OrderProfile::Cancel();
			strategy.Send(order, "4. cancel");
			const std::optional<Execution::OrderState> cancelled = strategy.AwaitState(order, isDone);
			strategy.Check("4. done, cancelled", cancelled && cancelled->OrderStateReason == Execution::OrderStateReason::Canceled);

			// Step 7b: A price far outside the band: CME refuses it, and the hub publishes the Done ahead of the reject.
			Execution::OrderTarget banned = strategy.NewOrder(book.BestBid().Ticks * 8 / 10, 1);
			strategy.Send(banned, "5. create 20% under the bid (outside the price band)");
			const size_t before = strategy.Arrivals.size();
			const std::optional<Execution::OrderState> refused = strategy.AwaitState(banned, isDone);
			strategy.Drain();
			strategy.Check("5. done with reason rejected", refused && refused->OrderStateReason == Execution::OrderStateReason::Rejected);
			const auto done = std::find_if(strategy.Arrivals.begin() + static_cast<std::ptrdiff_t>(before), strategy.Arrivals.end(), [](const std::string& arrival) { return arrival.starts_with("OrderState Done"); });
			const bool stateFirst = done != strategy.Arrivals.end() && done + 1 != strategy.Arrivals.end() && (done + 1)->starts_with("OrderRejected");
			const bool singleDone = std::count_if(strategy.Arrivals.begin() + static_cast<std::ptrdiff_t>(before), strategy.Arrivals.end(), [](const std::string& arrival) { return arrival.starts_with("OrderState Done"); }) == 1;
			strategy.Check("5. the Done arrives ahead of the reject", stateFirst);
			strategy.Check("5. exactly one Done (the router no longer adds its own)", singleDone);
			setAlgoLive();   // the exchange reject paused the algo, as it should

			// Step 7c: Take the ask, then hit the bid — two fills, flat again.
			book = books[instrumentId].Read();
			Execution::OrderTarget buy = strategy.NewOrder(book.BestAsk().Ticks, 1);
			strategy.Send(buy, "6a. buy 1 at the ask");
			const std::optional<Execution::OrderState> bought = strategy.AwaitState(buy, isDone);
			strategy.Check("6a. buy filled", bought && bought->OrderStateReason == Execution::OrderStateReason::Fill && bought->QuantityFilled == 1);
			if (!bought && buy.OrderHeader.OrderId.IsAllocated())
			{
				buy.OrderTargetAction = Execution::OrderTargetAction::Cancel;
				buy.OrderHeader.Seq = 2;
				buy.OrderProfile = Execution::OrderProfile::Cancel();
				strategy.Send(buy, "6a. no fill: cancel the buy");
				strategy.AwaitState(buy, isDone);
			}
			else
			{
				book = books[instrumentId].Read();
				Execution::OrderTarget sell = strategy.NewOrder(book.BestBid().Ticks, -1);
				strategy.Send(sell, "6b. sell 1 at the bid");
				const std::optional<Execution::OrderState> sold = strategy.AwaitState(sell, isDone);
				strategy.Check("6b. sell filled, flat again", sold && sold->OrderStateReason == Execution::OrderStateReason::Fill && sold->QuantityFilled == -1);
			}
		}

		// Step 8: Shut down: the client, then the server's stop (cancel-all confirmed, Terminate in pairs).
		client.Dispose();
		std::cout << "\n>> server stop" << std::endl;
		cme.Stop();
		std::cout << (strategy.Failures == 0 ? "\nALL STEPS PASSED\n" : "\n" + std::to_string(strategy.Failures) + " STEP(S) FAILED\n");
		return strategy.Failures == 0 ? 0 : 1;
	}
	catch (const std::exception& error)
	{
		std::cerr << "error: " << error.what() << "\n";
		return 1;
	}
}
