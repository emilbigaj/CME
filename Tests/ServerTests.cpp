// A live test of the whole trading-server seam. It starts the CME server (catalog from the
// security-definition file, iLink3 session to New Release), then plays the strategy side over
// the real wire protocol — the same shared-memory messages the C# client sends: connect, get a
// client id, allocate an instrument, then write an order target and read the order states that
// come back. The order walks create -> resting -> cancel -> done, every hop crossing the seam:
// strategy channel -> server -> router -> CME -> router -> server -> strategy channel.
//
// The server side normally runs beside a logging server; here a stub accepts its feeds.
//
//   CmeServerTests <settings.json> <secdef.dat> <config.xml> <securityId>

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
#include "Timestamp.hpp"

#include <chrono>
#include <cmath>
#include <cstdint>
#include <iostream>
#include <string>
#include <thread>

// Blocking read of one message from a client-socket channel, with a time limit.
static bool ReadOne(Socket::ClientSocket& socket, int32_t channelId, std::span<const uint8_t>& message, int seconds)
{
	const int64_t start = Tools::Timestamp::UtcNow().NanosSinceEpoch;
	while (socket.TryRead(channelId, message) != Socket::ReadStatus::New)
	{
		if ((Tools::Timestamp::UtcNow().NanosSinceEpoch - start) / 1'000'000'000LL >= seconds)
			return false;
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	return true;
}

int main(int argc, char** argv)
{
	if (argc < 5)
	{
		std::cerr << "usage: CmeServerTests <settings.json> <secdef.dat> <config.xml> <securityId> [ticksBelowBid=0] [leave|drop]\n";
		return 2;
	}
	const int32_t securityId = std::stoi(argv[4]);
	const int32_t ticksBelowBid = (argc > 5) ? std::stoi(argv[5]) : 0;
	// Two failure-path modes: "leave" keeps the order working for the NEXT run to recover by
	// retransmission; "drop" kills the connection mid-run so THIS run must reconnect and recover it.
	const std::string mode = argc > 6 ? argv[6] : "";
	const bool leaveOrder = mode == "leave";
	const bool dropConnection = mode == "drop";

	// This drives the real venue, so it is a realtime server: the hub refuses to build a Simulation
	// server against a live session, and Simulation is the default.
	Provider::Clock::Mode = Provider::ClockMode::Realtime;

	try
	{
		// Step 1: The pieces the server needs: settings and the instrument file. A logging server must
		// already be listening beside this test — the hub connects out to it as it is built.
		ILink3::ILink3Config config = ILink3::ILink3Config::Load(argv[1]);
		SecDef::SecDefFile secdef = SecDef::SecDefFile::Load(argv[2]);
		Mdp3::MDP3Configs channels = Mdp3::MDP3Configs::Load(argv[3]);
		// Step 2: Start the CME server: the E-mini S&P segment on core group 2.
		Server::CmeServerConfig serverConfig;
		serverConfig.ServerName = "CME";
		serverConfig.MarketDataInterfaceIp = "10.210.19.34";
		Server::MarketSegmentAllocations marketSegments;
		marketSegments.Segments = {Server::MarketSegmentAllocation{"S&P 500", /*MarketSegmentId*/ 64, /*ChannelIds*/ {310},
			/*CoreGroupId*/ 2, /*ExecutionCore*/ 8, /*MarketDataCores*/ {9}}};
		// The header names the hub, environment suffix and all; the strategy side in step 3 connects to
		// that same name rather than rebuilding it, so the two can never drift apart.
		const Provider::ServerHeader serverHeader = Server::MakeServerHeader(serverConfig, marketSegments, secdef);
		const std::filesystem::path serverDirectory = serverHeader.ServerName.ToString();
		Server::CmeServer cme(std::make_unique<Provider::Server>(serverHeader),
			serverConfig, marketSegments, config, secdef, channels);
		const SecDef::SecDef* loaded = secdef.GetBySecurityId(securityId);
		if (loaded == nullptr)
		{
			std::cerr << "SecurityID " << securityId << " is not in the loaded security definitions.\n";
			return 1;
		}
		const int32_t instrumentHeaderId = static_cast<int32_t>(loaded - secdef.Instruments().data());   // catalog order == header id
		cme.Start();
		std::cout << "Server started; sessions open." << std::endl;

		// Step 3: Connect as a strategy over the real wire protocol and receive our client id.
		Tools::Bitset64 coreGroupIds;
		coreGroupIds.Set(2);
		const std::vector<int32_t> channelLengths = Socket::SocketChannel::BuildChannelLengths(coreGroupIds);
		const std::string clientName = Provider::ClientContext::GetDirectoryPath("CmeSeamTest").string();
		Socket::ClientSocket socket(clientName, serverDirectory.string(), channelLengths, channelLengths);
		// The handshake itself carries the id back — no admin echo follows, exactly as Provider::Client reads it.
		const int32_t clientId = socket.Connect();
		std::cout << "Connected as client " << clientId << "." << std::endl;
		std::span<const uint8_t> message;

		// Step 4: Allocate the instrument and receive its compact instrument id.
		Provider::AllocateInstrument allocate{};
		allocate.ClientId = clientId;
		allocate.InstrumentHeaderId = instrumentHeaderId;
		socket.Write(Socket::SocketChannel::Admin, allocate);
		if (!ReadOne(socket, Socket::SocketChannel::Admin, message, 5))
			throw std::runtime_error("no instrument-allocation reply");
		const Provider::AllocateInstrument& allocated = *reinterpret_cast<const Provider::AllocateInstrument*>(message.data());
		const int32_t instrumentId = allocated.InstrumentId;
		std::cout << "Allocated instrument " << instrumentId << " (" << allocated.Symbol.ToString() << ")." << std::endl;

		// Step 4b: Set the algo live — the risk layer discards algo orders while paused; wait for the echo so the following order is validated live.
		Provider::ControlAlgoStatus algoLive{};
		algoLive.ClientId = clientId;
		algoLive.StrategyId = clientId;
		algoLive.InstrumentId = instrumentId;
		algoLive.AlgoStatus = Execution::AlgoStatus::Live;
		socket.Write(Socket::SocketChannel::Admin, algoLive);
		if (!ReadOne(socket, /*channel*/ 2, message, 5))
			throw std::runtime_error("no algo-status reply");
		std::cout << "Algo set live." << std::endl;

		// Step 5: Wait for the live book, then rest one tick below the best bid — genuine quantity ahead, low fill chance.
		const SecDef::SecDef& instrument = *secdef.GetBySecurityId(securityId);
		const double tickSize = instrument.InstrumentHeader128.AsInstrumentHeader().TickSize;
		Socket::SharedArray<Data::MarketByPrice64> books((serverDirectory / "MarketsByPrice").string(), 64, Tools::Access::Read);
		Data::MarketByPrice64 book{};
		const int64_t bookWait = Tools::Timestamp::UtcNow().NanosSinceEpoch;
		while (book.Bids.Count() == 0)
		{
			book = books[instrumentId].Read();
			if ((Tools::Timestamp::UtcNow().NanosSinceEpoch - bookWait) / 1'000'000'000LL >= 10)
				throw std::runtime_error("no live book within 10s");
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
		}
		const int32_t ticks = book.BestBid().Ticks - ticksBelowBid;   // 0 = join the touch; deeper tests the below-window path
		std::cout << "Live book: best bid " << book.BestBid().Quantity << " x " << book.BestBid().Ticks * tickSize
		          << ", joining " << ticks * tickSize << " (level quantity " << book.Bids.GetQuantity(ticks) << ")." << std::endl;

		const int32_t ordersCapacity = 	Provider::ServerHeader{}.OrdersPerClient * 64;
		Socket::SharedArray<Execution::OrderTarget> orderTargets((serverDirectory / "OrderTargets").string(), ordersCapacity, Tools::Access::Write, false);

		Tools::Bitset64 isOrderActive;
		Execution::OrderTarget orderTarget{};
		// The client, strategy, and instrument ids pack into the client order id; the allocator then assigns its slot and generation.
		orderTarget.OrderHeader.OrderId.ClientId(clientId).StrategyId(clientId).InstrumentId(instrumentId);
		orderTarget.OrderHeader.Seq = 1;
		orderTarget.OrderTargetAction = Execution::OrderTargetAction::Create;
		orderTarget.OrderTargetStatus = Execution::OrderStateStatus::Active;
		orderTarget.OrderProfile.Ticks = ticks;
		orderTarget.OrderProfile.Quantity = 1;
		if (!Execution::OrderIdAllocator::TryAllocate(isOrderActive, orderTarget.OrderHeader.OrderId))
			throw std::runtime_error("could not allocate a client order id");
		const int32_t globalOrderIndex = orderTarget.OrderHeader.OrderId.GlobalIndex();
		orderTargets[globalOrderIndex].Write(orderTarget);
		socket.Write(/*channel*/ 2, orderTarget);
		std::cout << "Sent create: buy 1 @ ticks " << ticks << " (" << ticks * tickSize << ")." << std::endl;

		// Step 6: Read the order states back: create ack (revision 0), exchange acceptance (revision 1) — cancel on that — then done.
		bool cancelSent = false, done = false;
		const int64_t start = Tools::Timestamp::UtcNow().NanosSinceEpoch;
		while (!done && (Tools::Timestamp::UtcNow().NanosSinceEpoch - start) / 1'000'000'000LL < 15)
		{
			if (!ReadOne(socket, /*channel*/ 2, message, 15))
				break;
			switch (message[0])
			{
				case static_cast<uint8_t>(Execution::OrderType::OrderState):
				{
					const Execution::OrderState& orderState = *reinterpret_cast<const Execution::OrderState*>(message.data());
					std::cout << "\n-> OrderState: " << orderState.ToString() << std::endl;
					// A rejection with no exchange order id never left the server: the risk layer refused it — an instrument with no .risklimit file gets zero limits in Realtime.
					if (orderState.OrderStateReason == Execution::OrderStateReason::Rejected && orderState.ExchangeOrderId == 0)
						std::cout << "REJECTED BEFORE REACHING CME (server-side): check the instrument's .risklimit file under the server's RiskLimits directory." << std::endl;
					if (orderState.OrderStateStatus == Execution::OrderStateStatus::Done)
						done = true;
					else if (orderState.OrderHeader.Seq >= 1 && !cancelSent)
					{
						// The queue position lands in the shared order state (the strategy's real read path), on the market-data thread's clock — poll it briefly.
						int32_t quantityAhead = 0;
						const int64_t queueWait = Tools::Timestamp::UtcNow().NanosSinceEpoch;
						while ((Tools::Timestamp::UtcNow().NanosSinceEpoch - queueWait) / 1'000'000'000LL < 3)
						{
							quantityAhead = cme.Server().Context().GetOrderState(globalOrderIndex).GetReadonlyRef().QuantityAhead;
							if (quantityAhead != 0)
								break;   // a real count, or -1 = unknown (below the visible window)
							std::this_thread::sleep_for(std::chrono::milliseconds(5));
						}
						std::cout << "QuantityAhead (order orderState) = " << quantityAhead << std::endl;

						// Leave mode ends here with the order still working; disconnecting hands it to cancel-on-disconnect for the next run to recover.
						if (leaveOrder)
						{
							std::cout << "Leaving the order working (retransmission test)." << std::endl;
							done = true;
							break;
						}

						// Drop mode kills the connection with the order still working, then pauses for the server to reconnect within CME's grace window; the cancel then rides the resumed session, and reaching Done proves it survived.
						if (dropConnection)
						{
							std::cout << "Dropping the connection (reconnect test)..." << std::endl;
							cme.DropConnections();
							std::this_thread::sleep_for(std::chrono::seconds(4));
						}

						// A cancel carries the empty cancel profile — a same-profile next-revision target reads as a no-op and is discarded.
						orderTarget.OrderTargetAction = Execution::OrderTargetAction::Cancel;
						orderTarget.OrderHeader.Seq = 2;
						orderTarget.OrderProfile = Execution::OrderProfile::Cancel();
						orderTargets[globalOrderIndex].Write(orderTarget);
						socket.Write(/*channel*/ 2, orderTarget);
						cancelSent = true;
						std::cout << "Sent cancel." << std::endl;
					}
					break;
				}
				case static_cast<uint8_t>(Execution::OrderType::OrderRejected):
				{
					const Execution::OrderRejected& orderRejected = *reinterpret_cast<const Execution::OrderRejected*>(message.data());
					std::cout << "\n-> OrderRejected: " << orderRejected.ToString() << std::endl;
					done = true;
					break;
				}
				default:
					break;   // positions and fills are not part of this walk
			}
		}

		// Step 7: Shut down.
		socket.Close();
		socket.Dispose();
		cme.Stop();
		std::cout << (done ? "\nSeam round trip complete.\n" : "\nTimed out waiting for the round trip.\n");
		return done ? 0 : 1;
	}
	catch (const std::exception& error)
	{
		std::cerr << "error: " << error.what() << "\n";
		return 1;
	}
}
