#pragma once

// The CME trading server: the composition that plugs native market data and order entry into
// the HFT library's trading-server seam. It owns one Provider::Server (the shared-memory hub
// the strategies connect to) and, per configured market segment, an order-entry gateway, a
// market-data receiver and book builder, and the two pinned threads that drive them. Strategies
// never see CME — they allocate instruments, read books, and send order targets exactly as they
// do against any other venue server.
//
// At start-up the whole instrument universe is committed to the catalog, each header stamped
// with its segment's core group; allocating an instrument builds its order router and subscribes
// its market data. From then on each segment's two threads, pinned to the cores its settings
// name, carry everything — the market-data thread joins the incremental feed, builds books, and
// publishes into the server; the execution thread owns the gateway, draining order targets and
// polling the connection — so its market data, execution, and the strategy beside them share one
// core complex and its cache.

#include "CmeServerConfig.hpp"
#include "MarketSegmentAllocation.hpp"
#include "ILink3Config.hpp"
#include "CmeLogger.hpp"
#include "MarketSegmentGateway.hpp"
#include "SessionStore.hpp"
#include "InstrumentRouter.hpp"
#include "SecDefFile.hpp"
#include "BookBuilder.hpp"
#include "MDP3Config.hpp"
#include "FeedArbitrator.hpp"
#include "Socket.hpp"
#include "UdpReceiver.hpp"
#include "Server.hpp"             // Provider::Server (the shared-memory hub)
#include "OrderIdAllocator.hpp"
#include "LowLatency.hpp"
#include "ObjectQueue.hpp"      // Tools::ObjectQueue (the typed single-writer hand-off)

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <iostream>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>



namespace Server
{

// What the process owning a CME server drives: bring it up, stop it, and reach the hub it exposes.
// The transport is a compile-time choice inside the server, so settings can pick one and the caller
// still holds whatever it got. Virtual only here, on the cold start and stop path — no order, fill,
// or market-data ever travels through this interface.
class ICmeServer
{
public:
	virtual ~ICmeServer() = default;

	virtual Provider::Server& Server() = 0;
	virtual void Start() = 0;
	virtual void Stop() = 0;

	// Pull every order the venue has working for this firm, on every segment — the kill switch.
	virtual void CancelAllOrders() = 0;

	// Raised with any exception a service thread catches; the owner wires it to the alerts.
	std::function<void(const std::exception&)> Exception;

	// Raised with every rejected order request, forwarded from the hub once the queue tracker has settled; the owner wires it to the alerts.
	std::function<void(const Execution::OrderRejected&, const std::string&)> OrderRejected;
};

template <typename Connection, typename MdReceiver = Mdp3::UdpReceiver>
class BasicCmeServer : public ICmeServer
{
	// The gateway and router stamped for this server's transport.
	using MarketSegmentGateway = ILink3::BasicMarketSegmentGateway<Connection>;
	using InstrumentRouter = ILink3::BasicInstrumentRouter<MarketSegmentGateway>;

	// One running market-data channel: its venue feeds, the books they build, and the single producer,
	// single consumer queues handing work to the thread that drives it. A segment publishes on one or
	// more of these and each gets its own thread, so a quiet channel never holds up a busy one.
	struct MarketDataChannel
	{
		int32_t ChannelId = 0;
		int32_t MarketDataCore = 0;
		Mdp3::FeedArbitrator<MdReceiver> IncrementalDataReceiver;   // the arbitrated incremental pair (B when configured)
		// The recovery feed is joined only while a book needs it: CME's own guidance, and a joined
		// socket nobody reads fills its buffer and drops from then on. The address is resolved at
		// start; the market-data thread joins and leaves as books go stale and recover.
		MdReceiver SnapshotDataReceiver;
		std::string SnapshotIp;
		uint16_t SnapshotPort = 0;
		Mdp3::BookBuilder Books;

		// What the admin thread hands over to subscribe: the instrument id, plus the venue's book depth,
		// which lives in the security definition rather than the catalog header the market-data thread
		// reads the rest from — SecurityID, tick, display factor.
		// How many queued packets one pass folds into a single publish: the adapter's own receive ring depth, so a full ring is one batch.
		static constexpr int32_t MaxPacketsPerBatch = 64;

		struct Subscription
		{
			int32_t InstrumentId = 0;
			int32_t MarketDepth = 10;
		};
		Tools::ObjectQueue<Subscription> Subscriptions{256};

		// Queue-tracking lifecycle commands from the execution thread, same shape of handoff.
		Tools::ObjectQueue<Mdp3::QueueTracker::Command> QueueCommands{256};
	};

	// One running market segment: one order-entry gateway, and every market-data channel its products
	// publish on. The gateway is one per segment because that is what CME serves; the channels are a
	// list because CME splits a segment's products across several — segment 68 across 318 and 342.
	struct MarketSegment
	{
		Server::MarketSegmentAllocation MarketSegmentAllocation;
		std::unique_ptr<ILink3::BasicMarketSegmentGateway<Connection>> MarketSegmentGateway;
		std::vector<std::unique_ptr<MarketDataChannel>> MarketDataChannels;

		// The working-order reconcile a reconnect starts: the status request in flight and the orders CME has named so far. A cold path, so a growable list is fine.
		uint64_t MassStatusReqId = 0;                    // non-zero while an answer is outstanding
		Tools::Timestamp MassStatusDeadline;             // when to stop waiting and alert instead of condemning orders
		std::vector<uint64_t> WorkingClientOrderIds;     // the client order ids CME reports as working

		// The kill switch's own order-request id, so a refusal of it is recognised as this session's rather than some instrument's.
		uint64_t MassActionOrderRequestId = 0;

		// The running channel with this CME channel id, or null if this segment does not publish there; a handful of entries, walked only when an instrument is allocated.
		MarketDataChannel* GetMarketDataChannel(int32_t channelId) const
		{
			for (const std::unique_ptr<MarketDataChannel>& marketDataChannel : MarketDataChannels)
				if (marketDataChannel->ChannelId == channelId)
					return marketDataChannel.get();
			return nullptr;
		}
	};

	// Name the calling thread for top/htop; Linux caps thread names at 15 characters.
	static void SetCurrentThreadName(const std::string& name) { pthread_setname_np(pthread_self(), name.substr(0, 15).c_str()); }

	// Hand one queue-tracking command to the market-data thread. A full queue throws rather than
	// dropping: a lost Disarm would leave a phantom order in the tracker and its quantity-ahead wrong
	// for the rest of the session, with nothing to show for it.
	static void PushQueueCommand(MarketDataChannel& marketDataChannel, const Mdp3::QueueTracker::Command& command)
	{
		if (!marketDataChannel.QueueCommands.TryEnqueue(command))
			throw std::runtime_error("CmeServer: channel " + std::to_string(marketDataChannel.ChannelId)
				+ " queue-tracking commands are backing up; the market-data thread is not draining them");
	}

	// ---- configuration (set once) ----
	CmeServerConfig _cmeServerConfig;
	MarketSegmentAllocations _marketSegmentsAllocations;
	ILink3::ILink3Config _ilink3Config;
	const SecDef::SecDefFile& _secdefFile
	;        // owned by the caller; outlives this server
	const Mdp3::MDP3Configs& _mdp3Configs;     // owned by the caller; outlives this server

	// ---- the seam and the venue ----
	std::unique_ptr<Provider::Server> _server;   // the hub, built by the owner and handed over
	ILink3::CmeLoggerManager _cmeLoggerManager;
	std::vector<std::unique_ptr<MarketSegment>> _marketSegments;
	std::vector<std::unique_ptr<InstrumentRouter>> _instrumentRouters;   // by instrument id; as wide as the hub's instrument-id space
	std::vector<MarketDataChannel*> _marketDataChannelByInstrument;      // by instrument id; the channel its book is built on

	// ---- service threads ----
	std::vector<std::thread> _threads;
	std::atomic<bool> _isRunning{false};
	uint64_t _partyDetailsListId = 0;   // the registered party id; reapplied after every reconnect
	Tools::Timestamp _week = CmeWeekOpen();

public:
	BasicCmeServer(std::unique_ptr<Provider::Server> server, const CmeServerConfig& config, const MarketSegmentAllocations& marketSegmentAllocations, const ILink3::ILink3Config& ilink3Config, const SecDef::SecDefFile& secDefFile, const Mdp3::MDP3Configs& channels)
		: _cmeServerConfig(config), _marketSegmentsAllocations(marketSegmentAllocations), _ilink3Config(ilink3Config), _secdefFile(secDefFile), _mdp3Configs(channels), _server(std::move(server))
	{
		// The per-instrument lookups are keyed by allocated instrument id, so they are as wide as the hub's
		// allocation space — not its instrument capacity, which counts the catalog headers behind it.
		const size_t instrumentsAllocatedCapacity = static_cast<size_t>(_server->Context().ServerHeader().GetReadonlyRef().InstrumentIds.Length());
		_instrumentRouters.resize(instrumentsAllocatedCapacity);
		_marketDataChannelByInstrument.assign(instrumentsAllocatedCapacity, nullptr);

		// Step 3: One bundle per configured segment: the order gateway and its message log, and one market-data channel — receiver, books, thread — per channel its products publish on.
		for (const MarketSegmentAllocation& marketSegmentAllocation : _marketSegmentsAllocations.Segments)
		{
			if (marketSegmentAllocation.ChannelIds.size() != marketSegmentAllocation.MarketDataCores.size())
				throw std::runtime_error("CmeServer: segment " + std::to_string(marketSegmentAllocation.MarketSegmentId) + " names "
					+ std::to_string(marketSegmentAllocation.ChannelIds.size()) + " channels but " + std::to_string(marketSegmentAllocation.MarketDataCores.size()) + " market-data cores; one core per channel");

			std::unique_ptr<MarketSegment> marketSegment = std::make_unique<MarketSegment>();
			marketSegment->MarketSegmentAllocation = marketSegmentAllocation;

			ILink3::CmeLogger& logger = _cmeLoggerManager.NewLogger(_ilink3Config.Environment, marketSegmentAllocation.MarketSegmentId);
			marketSegment->MarketSegmentGateway = std::make_unique<MarketSegmentGateway>(_ilink3Config, marketSegmentAllocation.MarketSegmentId, &logger,	/*useSecondary*/ false, ILink3::SessionStore::GetDirectoryPath(_ilink3Config.Environment));
			// The segment the message arrived on: a working-order status report answers that session's reconcile, not one instrument's order flow.
			marketSegment->MarketSegmentGateway->BusinessMessage = [this, marketSegment = marketSegment.get()](const ILink3::FramedMessage& message)
			{
				OnBusinessMessage(*marketSegment, message);
			};
			// A request CME never received: a segment-wide one is raised (a cancel-everything or status reconcile that never happened must not pass silently); an order's goes to its router to be failed.
			marketSegment->MarketSegmentGateway->RequestNotApplied = [this, marketSegment = marketSegment.get()](uint64_t orderRequestId)
			{
				if (orderRequestId == marketSegment->MassActionOrderRequestId)
					throw std::runtime_error("CmeServer: segment " + std::to_string(marketSegment->MarketSegmentAllocation.MarketSegmentId) + ": the cancel-everything request never reached the exchange (NotApplied); its orders are still working");
				if (orderRequestId == marketSegment->MassStatusReqId)
					throw std::runtime_error("CmeServer: segment " + std::to_string(marketSegment->MarketSegmentAllocation.MarketSegmentId) + ": the working-order status request never reached the exchange (NotApplied); its orders are left as they stand");
				InstrumentRouter* instrumentRouter = GetInstrumentRouter(ILink3::OrderRequestId(orderRequestId).InstrumentId());
				if (instrumentRouter != nullptr)
					instrumentRouter->OnRequestNotApplied(orderRequestId);
			};

			for (size_t channelIndex = 0; channelIndex < marketSegmentAllocation.ChannelIds.size(); ++channelIndex)
			{
				std::unique_ptr<MarketDataChannel> marketDataChannel = std::make_unique<MarketDataChannel>();
				marketDataChannel->ChannelId = marketSegmentAllocation.ChannelIds[channelIndex];
				marketDataChannel->MarketDataCore = marketSegmentAllocation.MarketDataCores[channelIndex];

				marketDataChannel->Books.OnMarketByPrice = [this](Data::MarketByPrice& marketByPrice, std::span<uint8_t> span)
				{
					_server->OnMarketByPrice(marketByPrice, span);
				};
				marketDataChannel->Books.OnTrade = [this](const Data::Trade& trade)
				{
					_server->OnTrade(trade);
				};
				marketDataChannel->Books.OnTradingStatus = [this](const Data::TradingStatusUpdate& tradingStatusUpdate)
				{
					_server->OnTradingStatusUpdate(tradingStatusUpdate);
				};

				// The queue tracker reads the authoritative book (written by this market-data thread, so consistent) and publishes into the server-owned order state.
				marketDataChannel->Books.ReadSide = [this](int32_t instrumentId, bool isBid, Data::Level* levels, int32_t capacity)
				{
					const Data::MarketByPrice64& book = _server->Context().GetMarketByPrice64(instrumentId).GetReadonlyRef();
					const Data::SideByPrice64& side = isBid ? book.Bids : book.Asks;
					int32_t count = 0;
					Data::SideByPrice64::Enumerator enumerator = side.GetEnumerator();
					while (count < capacity && enumerator.MoveNext())
						levels[count++] = enumerator.Current();
					return count;
				};
				marketDataChannel->Books.Queue.ReadLevelQuantity = [this](int32_t instrumentId, bool isBid, int32_t ticks)
				{
					const Data::MarketByPrice64& book = _server->Context().GetMarketByPrice64(instrumentId).GetReadonlyRef();
					return isBid ? book.Bids.GetQuantity(ticks) : book.Asks.GetQuantity(ticks);
				};
				marketDataChannel->Books.Queue.IsPriceVisible = [this](int32_t instrumentId, bool isBid, int32_t ticks)
				{
					// Visible when the side shows fewer than the ten levels the exchange publishes, or the price is at or better than the worst shown level.
					const Data::MarketByPrice64& book = _server->Context().GetMarketByPrice64(instrumentId).GetReadonlyRef();
					const Data::SideByPrice64& side = isBid ? book.Bids : book.Asks;
					if (side.Count() < 10)
						return true;
					Data::SideByPrice64::Enumerator enumerator = side.GetEnumerator();
					int32_t worst = 0;
					for (int32_t n = 0; n < 10 && enumerator.MoveNext(); ++n)
						worst = enumerator.Current().Ticks;
					return isBid ? ticks >= worst : ticks <= worst;
				};
				marketDataChannel->Books.Queue.OnQuantityAhead = [this](uint64_t clientOrderId, int32_t quantityAhead)
				{
					_server->OnQuantityAhead(clientOrderId, quantityAhead);
				};

				marketSegment->MarketDataChannels.push_back(std::move(marketDataChannel));
			}

			_marketSegments.push_back(std::move(marketSegment));
		}

		// Step 4: Commit the whole instrument universe to the catalog, each header stamped with its segment's core group.
		WriteInstrumentHeaders();

		// Step 2: The hub's order lifecycle drives everything downstream: a target routes to its instrument's router (pre-arming the queue tracker), every state publish converges the tracker to the authoritative order, and a reject rolls back what the refused request changed before flowing on to the owner's alerts.
		_server->OrderTarget = [this](const Execution::OrderTarget& orderTarget)
		{
			OnOrderTarget(orderTarget);
		};
		_server->OrderState = [this](const Execution::OrderState& orderState)
		{
			OnOrderState(orderState);
		};
		_server->OrderRejected = [this](const Execution::OrderRejected& orderRejected, const std::string& message)
		{
			OnOrderRejected(orderRejected, message);
		};


		
		_server->LoadClients(_week);
		_server->AllocateClient = [this](const Socket::SocketHeader& socketHeader) {
			 _server->SaveClient(socketHeader, _week); 
		};

		_server->AllocateInstrument = [this](const Provider::AllocateInstrument& allocate) {
			OnAllocateInstrument(allocate);
		};
		_server->LoadInstruments(_week);
		_server->AllocateInstrument = [this](const Provider::AllocateInstrument& allocate) {
			_server->SaveInstrument(allocate, _week);
			OnAllocateInstrument(allocate);
		};
		
		_server->Connect();

		

	}

	// Stopping on destruction keeps a thrown exception from unwinding into live service threads.
	~BasicCmeServer()
	{
		Stop();
	}

	Provider::Server& Server() override { return *_server; }

	// Pull every order the venue has working for this firm, on every segment — the kill switch.
	void CancelAllOrders() override
	{
		for (std::unique_ptr<MarketSegment>& marketSegment : _marketSegments)
		{
			marketSegment->MassActionOrderRequestId = marketSegment->MarketSegmentGateway->CancelAllOrders();
			if (marketSegment->MassActionOrderRequestId == 0)
				std::cout << "CmeServer: segment " << marketSegment->MarketSegmentAllocation.MarketSegmentId << " is down; its orders were cancelled on disconnect.\n";
		}
	}

	// Test hook: kill every segment's connection without a Terminate, as a network failure would, so the reconnect path can be exercised end to end.
	void DropConnections()
	{
		for (std::unique_ptr<MarketSegment>& segment : _marketSegments)
			segment->MarketSegmentGateway->DropConnection();
	}

	// Open every segment's feeds, then start the pinned service threads.
	void Start() override
	{
		// Step 1: Start the message-log drain.
		_cmeLoggerManager.Start();

		// Step 2: Register the trading parties once so every order references the registered id instead of its own definition; a configured service gateway that fails to register raises here and the server does not start. 0 only when unconfigured (on-demand, testing).
		_partyDetailsListId = RegisterPartyDetails();

		// Step 3: Open every segment's feeds — log on to the order gateway (then hand it to the serving loop, where nothing waits) and join each channel's market data.
		for (std::unique_ptr<MarketSegment>& marketSegment : _marketSegments)
		{
			// A gateway CME refuses right now — an instance cycling, a session still tearing down — must not
			// silence the other segments: report it, serve its market data anyway, and leave the session to
			// the execution thread's reconnect loop, which alternates primary and backup until CME accepts.
			// Only the venue side is forgiven here; a broken local configuration below still refuses to start.
			try
			{
				marketSegment->MarketSegmentGateway->Connect();
				if (!marketSegment->MarketSegmentGateway->Logon())
					throw std::runtime_error("CmeServer: logon failed on segment " + std::to_string(marketSegment->MarketSegmentAllocation.MarketSegmentId));
				marketSegment->MarketSegmentGateway->SetPartyDetailsListId(_partyDetailsListId);
				marketSegment->MarketSegmentGateway->SetNonBlocking();

				std::cout << "CmeServer: " << marketSegment->MarketSegmentAllocation.Name << " (segment " << marketSegment->MarketSegmentAllocation.MarketSegmentId
				          << ") up — gateway session open, core group " << marketSegment->MarketSegmentAllocation.CoreGroupId << "\n";
			}
			catch (const std::exception& error)
			{
				std::cout << "CmeServer: " << marketSegment->MarketSegmentAllocation.Name << " (segment " << marketSegment->MarketSegmentAllocation.MarketSegmentId
				          << ") gateway did not open (" << error.what() << "); market data still serves, and the execution thread keeps retrying primary and backup.\n";
				// The transport's message names an address but not whose it is, and the alert manager reads
				// std::current_exception() rather than its argument — so the segment's identity goes on as a
				// nested chain (the alert renders it as "... gateway did not open / Caused by: <transport>"),
				// raised from its own catch so it is the exception in flight when the alert is queued.
				try
				{
					std::throw_with_nested(std::runtime_error("CmeServer: " + marketSegment->MarketSegmentAllocation.Name + " (segment " + std::to_string(marketSegment->MarketSegmentAllocation.MarketSegmentId)
						+ ") gateway did not open; market data still serves, and the execution thread keeps retrying primary and backup"));
				}
				catch (const std::exception& wrapped)
				{
					if (Exception)
						Exception(wrapped);
				}
			}

			for (std::unique_ptr<MarketDataChannel>& marketDataChannel : marketSegment->MarketDataChannels)
			{
				const Mdp3::MDP3ChannelConfig* channelConfig = _mdp3Configs.GetChannel(marketDataChannel->ChannelId);
				if (channelConfig == nullptr)
					throw std::runtime_error("CmeServer: channel " + std::to_string(marketDataChannel->ChannelId) + " not in the channel configuration");
				const Mdp3::MDP3Config* feed = channelConfig->Get("I", "A");
				if (feed == nullptr)
					throw std::runtime_error("CmeServer: channel " + std::to_string(marketDataChannel->ChannelId) + " has no incremental feed");
				marketDataChannel->IncrementalDataReceiver.A.Join(feed->Ip, feed->Port, _cmeServerConfig.MarketDataInterfaceIp);
				const Mdp3::MDP3Config* feedB = channelConfig->Get("I", "B");
				if (!_cmeServerConfig.MarketDataInterfaceIpB.empty() && feedB != nullptr)
				{
					marketDataChannel->IncrementalDataReceiver.B.Join(feedB->Ip, feedB->Port, _cmeServerConfig.MarketDataInterfaceIpB);
					marketDataChannel->IncrementalDataReceiver.HasB = true;
				}
				const Mdp3::MDP3Config* snapshotFeed = channelConfig->Get("S", "A");
				if (snapshotFeed == nullptr)
					throw std::runtime_error("CmeServer: channel " + std::to_string(marketDataChannel->ChannelId) + " has no snapshot feed");
				marketDataChannel->SnapshotIp = snapshotFeed->Ip;
				marketDataChannel->SnapshotPort = snapshotFeed->Port;

				std::cout << "CmeServer:   channel " << marketDataChannel->ChannelId << " (" << channelConfig->Label << ") joined " << feed->Id
				          << " (" << feed->Ip << ":" << feed->Port << ") on core " << marketDataChannel->MarketDataCore << "\n";
			}
		}

		// Step 4: The admin thread services feeds and allocations on the background cores.
		_isRunning = true;
		_threads.push_back(Tools::LowLatency::StartBackgroundThread("Admin", [this]()
		{
			RunAdmin();
		}));

		// Step 5: Per segment, the two pinned owners: market data and execution.
		for (std::unique_ptr<MarketSegment>& marketSegmentOwner : _marketSegments)
		{
			// The threads take the segment by pointer: _marketSegments owns it and outlives them, and a unique_ptr cannot be captured by value anyway.
			MarketSegment* marketSegment = marketSegmentOwner.get();
			for (std::unique_ptr<MarketDataChannel>& marketDataChannelOwner : marketSegment->MarketDataChannels)
			{
				MarketDataChannel* marketDataChannel = marketDataChannelOwner.get();
				_threads.emplace_back([this, marketDataChannel]()
				{
					SetCurrentThreadName("MD_" + std::to_string(marketDataChannel->ChannelId) + "_" + std::to_string(marketDataChannel->MarketDataCore));
					Tools::LowLatency::PinCurrentThreadToCore(marketDataChannel->MarketDataCore);
					RunMarketData(*marketDataChannel);
				});
			}
			_threads.emplace_back([this, marketSegment]()
			{
				SetCurrentThreadName(marketSegment->MarketSegmentAllocation.Name + "_Exec_" + std::to_string(marketSegment->MarketSegmentAllocation.ExecutionCore));
				Tools::LowLatency::PinCurrentThreadToCore(marketSegment->MarketSegmentAllocation.ExecutionCore);
				RunExecution(*marketSegment);
			});
		}
	}

	// Stop the threads, close the feeds, and shut the seam down.
	void Stop() override
	{
		_isRunning = false;
		CancelAllOrders();
		for (std::thread& thread : _threads)
			if (thread.joinable())
				thread.join();
		_threads.clear();

		for (std::unique_ptr<MarketSegment>& marketSegment : _marketSegments)
		{
			if (marketSegment->MarketSegmentGateway->State() == ILink3::SessionState::Established)
				marketSegment->MarketSegmentGateway->Disconnect();
			for (std::unique_ptr<MarketDataChannel>& marketDataChannel : marketSegment->MarketDataChannels)
			{
				marketDataChannel->IncrementalDataReceiver.Close();
				marketDataChannel->SnapshotDataReceiver.Close();
			}
		}
		_server->Stop();
		_cmeLoggerManager.Stop();
	}

private:
	// Register the trading parties on the Order Entry Service Gateway at start-up and return the id every session references. Production never trades without it: a failed logon or registration raises and the server does not start. On-demand — a party definition sent before every order — exists only for testing and is chosen explicitly by leaving the service gateway unconfigured; it is never a fallback.
	uint64_t RegisterPartyDetails()
	{
		// Step 1: Unconfigured is the explicit on-demand choice, a testing mode.
		const int32_t serviceSegmentId = _ilink3Config.ServiceGatewayMarketSegmentID;
		if (serviceSegmentId == 0)
		{
			std::cout << "CmeServer: no service gateway configured; trading on-demand (testing only).\n";
			return 0;
		}

		// Step 2: Open an ephemeral session (no session directory — nothing recoverable flows, and a fresh id per run keeps registrations collision-free), register, and close it. Anything that fails here propagates: without registered parties the certified message shape cannot be sent.
		ILink3::CmeLogger& logger = _cmeLoggerManager.NewLogger(_ilink3Config.Environment, serviceSegmentId);
		ILink3::MarketSegmentGateway gateway(_ilink3Config, serviceSegmentId, &logger);
		gateway.Connect();
		if (!gateway.Logon())
			throw std::runtime_error("CmeServer: service-gateway logon failed; parties not registered, refusing to trade");
		if (!gateway.RegisterPartyDetails())
			throw std::runtime_error("CmeServer: the service gateway refused the party registration; refusing to trade");
		gateway.Disconnect();
		return gateway.PartyDetailsListId();
	}

	// Commit every instrument in the security-definition file; those on a served segment carry its core group, the rest stay catalog-only until their segment is added, and catalog order defines the header ids.
	void WriteInstrumentHeaders()
	{
		for (const SecDef::SecDef& secDef : _secdefFile.Instruments())
		{
			// Served means both halves are here: a gateway on its segment and a receiver on the channel it publishes on. Core group 0 marks the rest as catalog only, so a strategy never allocates an instrument this server cannot trade.
			const MarketSegment* marketSegment = GetMarketSegment(secDef.MarketSegmentID);
			const bool isServed = marketSegment != nullptr && marketSegment->GetMarketDataChannel(secDef.Channel) != nullptr;
			Data::InstrumentHeader128 instrumentHeader = secDef.InstrumentHeader128;
			instrumentHeader.Base.CoreGroupId = isServed ? static_cast<uint8_t>(marketSegment->MarketSegmentAllocation.CoreGroupId) : uint8_t(0);
			_server->OnInstrumentHeader(instrumentHeader);
		}
		std::cout << "CmeServer: committed " << _secdefFile.Instruments().size() << " instruments to the catalog.\n";
	}

	// The router for an instrument id, or null when nothing is allocated there — including an id out of
	// range. Ids reaching here come off the wire (a report's ClOrdID, a reject's request id), where the
	// instrument field is 14 bits wide while the server allocates a small fraction of that space.
	InstrumentRouter* GetInstrumentRouter(int32_t instrumentId) const
	{
		return static_cast<size_t>(instrumentId) < _instrumentRouters.size() ? _instrumentRouters[static_cast<size_t>(instrumentId)].get() : nullptr;
	}

	// The running segment for a market-segment id, or null if that segment is not served here.
	MarketSegment* GetMarketSegment(int32_t marketSegmentId)
	{
		for (std::unique_ptr<MarketSegment>& marketSegment : _marketSegments)
			if (marketSegment->MarketSegmentAllocation.MarketSegmentId == marketSegmentId)
				return marketSegment.get();
		return nullptr;
	}

	// A freshly allocated instrument: build its order router and hand its market-data subscription to the segment's market-data thread.
	void OnAllocateInstrument(const Provider::AllocateInstrument& allocateInstrument)
	{
		// Step 1: Idempotent — a re-allocation of the same instrument keeps its router.
		if (_instrumentRouters[static_cast<size_t>(allocateInstrument.InstrumentId)] != nullptr)
			return;

		// Step 2: Only instruments on a served segment become tradeable.
		const SecDef::SecDef& secdef = _secdefFile.Instruments()[static_cast<size_t>(allocateInstrument.InstrumentHeaderId)];
		MarketSegment* marketSegment = GetMarketSegment(secdef.MarketSegmentID);
		if (marketSegment == nullptr)
		{
			std::cout << "CmeServer: instrument " << allocateInstrument.InstrumentId << " (SecurityID " << secdef.SecurityID()
			          << ") is on unserved segment " << secdef.MarketSegmentID << " — catalog only.\n";
			return;
		}

		// Step 3: The order router, its events flowing back into the server.
		const double tickSize = secdef.TickSize();
		std::unique_ptr<InstrumentRouter> instrumentRouter = std::make_unique<InstrumentRouter>(allocateInstrument.InstrumentId, secdef.SecurityID(), marketSegment->MarketSegmentGateway.get(), tickSize, secdef.DisplayFactor(), _ilink3Config.Parties.Operator, _ilink3Config.Parties.Location);
		instrumentRouter->OrderState = [this](const Execution::OrderState& state)
		{
			Execution::OrderState copy = state;
			_server->OnOrderState(copy);
		};
		instrumentRouter->Fill = [this](const Execution::OrderState& state, std::span<Execution::Fill> fills)
		{
			Execution::OrderState stateCopy = state;
			_server->OnFill(stateCopy, fills);
		};
		instrumentRouter->OrderRejected = [this](const Execution::OrderRejected& rejected, const std::string& text)
		{
			Execution::OrderRejected copy = rejected;
			_server->OnOrderRejected(copy, text);
		};
		// The last acked state, for attributing fills — durable across router restarts.
		instrumentRouter->ReadOrderState = [this](Execution::OrderId orderId)
		{
			return _server->Context().GetOrderState(orderId.GlobalIndex()).GetReadonlyRef();
		};

		// A spread books its fills to its legs — give the router each leg's allocated instrument and price scale (the strategy allocates both legs before the spread, so they resolve here).
		if (secdef.InstrumentHeader128.Base.InstrumentType == Data::InstrumentType::Spread)
			ConfigureSpreadLegs(*instrumentRouter, secdef);

		// Step 4: The channel it publishes on — one segment spans several, and only the channel carrying this instrument builds its book.
		MarketDataChannel* marketDataChannel = marketSegment->GetMarketDataChannel(secdef.Channel);
		if (marketDataChannel == nullptr)
		{
			std::cout << "CmeServer: instrument " << allocateInstrument.InstrumentId << " (SecurityID " << secdef.SecurityID()
			          << ") publishes on unserved channel " << secdef.Channel << " — catalog only.\n";
			return;
		}

		_marketDataChannelByInstrument[static_cast<size_t>(allocateInstrument.InstrumentId)] = marketDataChannel;
		_instrumentRouters[static_cast<size_t>(allocateInstrument.InstrumentId)] = std::move(instrumentRouter);

		// Step 5: Hand the market-data subscription to that channel's market-data thread.
		if (!marketDataChannel->Subscriptions.TryEnqueue({allocateInstrument.InstrumentId, secdef.MarketDepth}))
			throw std::runtime_error("CmeServer: channel " + std::to_string(marketDataChannel->ChannelId)
				+ " subscriptions are backing up; the market-data thread is not draining them");

		std::cout << "CmeServer: instrument " << allocateInstrument.InstrumentId << " -> SecurityID "
		          << secdef.SecurityID() << " on segment " << secdef.MarketSegmentID << ", channel " << secdef.Channel << "\n";
	}

	// The instrument id of an already-allocated instrument by its exchange SecurityID, or -1 if nothing here holds it yet; a cold scan over the few allocated routers, used only when a spread is allocated.
	int32_t GetAllocatedInstrumentId(int32_t securityId) const
	{
		for (const std::unique_ptr<InstrumentRouter>& instrumentRouter : _instrumentRouters)
			if (instrumentRouter != nullptr && instrumentRouter->SecurityID() == securityId)
				return instrumentRouter->InstrumentId();
		return -1;
	}

	// Give a spread's router its two legs' routing identity so a spread fill can book to them: each leg's SecurityID (named in the trade report's leg group), the allocated instrument id its fills carry, and its tick scale. The strategy allocates both legs before the spread, so they resolve here; a leg not yet allocated leaves the spread unconfigured and its leg fills are dropped (logged) until it is.
	void ConfigureSpreadLegs(InstrumentRouter& instrumentRouter, const SecDef::SecDef& spread)
	{
		const int32_t longInstrumentId = GetAllocatedInstrumentId(spread.LongLegSecurityID);
		const int32_t shortInstrumentId = GetAllocatedInstrumentId(spread.ShortLegSecurityID);
		const SecDef::SecDef* longLeg = _secdefFile.GetBySecurityId(spread.LongLegSecurityID);
		const SecDef::SecDef* shortLeg = _secdefFile.GetBySecurityId(spread.ShortLegSecurityID);
		if (longInstrumentId < 0 || shortInstrumentId < 0 || longLeg == nullptr || shortLeg == nullptr)
		{
			std::cout << "CmeServer: spread SecurityID " << spread.SecurityID() << " allocated before its legs ("
			          << spread.LongLegSecurityID << ", " << spread.ShortLegSecurityID << "); leg fills dropped until both are allocated.\n";
			return;
		}
		instrumentRouter.SetSpreadLegs(spread.LongLegSecurityID, longInstrumentId, longLeg->DisplayFactor(), spread.ShortLegSecurityID, shortInstrumentId, shortLeg->DisplayFactor());
	}

	// Route a strategy's order target (already risk-checked by the hub) to its instrument's router, pre-arming the queue tracker at the target price on the way — a cancel changes nothing at the price.
	void OnOrderTarget(const Execution::OrderTarget& orderTarget)
	{
		// Step 1: Only instruments on a served segment have a router.
		const int32_t instrumentId = orderTarget.OrderHeader.OrderId.InstrumentId();
		InstrumentRouter* instrumentRouter = GetInstrumentRouter(instrumentId);
		if (instrumentRouter == nullptr)
		{
			std::cout << "CmeServer: no router for instrument " << instrumentId << " (its segment is not served)\n";
			return;
		}

		// Step 2: A create or replace pre-arms the tracker at the target price before the wire message goes out.
		if (orderTarget.OrderTargetAction != Execution::OrderTargetAction::Cancel)
		{
			Mdp3::QueueTracker::Command command{};
			command.Kind = Mdp3::QueueTracker::CommandKind::PreArm;
			command.IsBid = orderTarget.OrderProfile.Sign() >= 0 ? 1 : 0;
			command.SecurityID = _server->Context().GetInstrument(instrumentId).Header().ExchangeInstrumentId;
			command.InstrumentId = instrumentId;
			command.Ticks = orderTarget.OrderProfile.Ticks;
			command.Quantity = std::abs(orderTarget.OrderProfile.Quantity);
			command.ClientOrderId = orderTarget.OrderHeader.OrderId;
			PushQueueCommand(*_marketDataChannelByInstrument[static_cast<size_t>(instrumentId)], command);
		}

		// Step 3: The router builds and sends the wire message.
		instrumentRouter->OnOrderTarget(orderTarget);
	}

	// Converge an order's queue-tracker slot to its authoritative state: done frees the slot, a working order with its exchange identity arms and owns the remaining size (Arm on an already-armed slot is a no-op, so every re-publish is safe).
	void OnOrderState(const Execution::OrderState& orderState)
	{
		MarketDataChannel* marketDataChannel = _marketDataChannelByInstrument[static_cast<size_t>(orderState.OrderHeader.OrderId.InstrumentId())];
		if (marketDataChannel == nullptr)
			return;
		Mdp3::QueueTracker::Command command{};
		command.ClientOrderId = orderState.OrderHeader.OrderId;
		if (orderState.OrderStateStatus == Execution::OrderStateStatus::Done)
		{
			command.Kind = Mdp3::QueueTracker::CommandKind::Disarm;
			PushQueueCommand(*marketDataChannel, command);
		}
		else if (orderState.ExchangeOrderId != 0)
		{
			command.Kind = Mdp3::QueueTracker::CommandKind::Arm;
			command.ExchangeOrderID = orderState.ExchangeOrderId;
			PushQueueCommand(*marketDataChannel, command);
			command.Kind = Mdp3::QueueTracker::CommandKind::OwnQuantity;
			command.Quantity = std::abs(orderState.OrderProfile.Quantity - orderState.QuantityFilled);
			PushQueueCommand(*marketDataChannel, command);
		}
	}

	// A reject settles the queue tracker for the refused request — a refused create never rests (disarm), a refused replace leaves the order working at its acked price (re-arm it there), a refused cancel changed nothing — then flows on to the owner's alert wiring.
	void OnOrderRejected(const Execution::OrderRejected& orderRejected, const std::string& message)
	{
		const int32_t instrumentId = orderRejected.OrderHeader.OrderId.InstrumentId();
		MarketDataChannel* marketDataChannel = _marketDataChannelByInstrument[static_cast<size_t>(instrumentId)];
		if (marketDataChannel != nullptr)
		{
			Mdp3::QueueTracker::Command command{};
			command.ClientOrderId = orderRejected.OrderHeader.OrderId;
			if (orderRejected.OrderTargetAction == Execution::OrderTargetAction::Create)
			{
				command.Kind = Mdp3::QueueTracker::CommandKind::Disarm;
				PushQueueCommand(*marketDataChannel, command);
			}
			else if (orderRejected.OrderTargetAction == Execution::OrderTargetAction::Amend)
			{
				const Execution::OrderState acked = _server->Context().GetOrderState(Execution::OrderIdAllocator::GetGlobalIndex(orderRejected.OrderHeader.OrderId)).GetReadonlyRef();
				if (acked.OrderHeader.OrderId == orderRejected.OrderHeader.OrderId && acked.OrderStateStatus == Execution::OrderStateStatus::Active && acked.ExchangeOrderId != 0 && acked.OrderProfile.Quantity != 0)
				{
					command.Kind = Mdp3::QueueTracker::CommandKind::PreArm;
					command.IsBid = acked.OrderProfile.Sign() >= 0 ? 1 : 0;
					command.SecurityID = _server->Context().GetInstrument(instrumentId).Header().ExchangeInstrumentId;
					command.InstrumentId = instrumentId;
					command.Ticks = acked.OrderProfile.Ticks;
					command.Quantity = std::abs(acked.OrderProfile.Quantity);
					PushQueueCommand(*marketDataChannel, command);
					command.Kind = Mdp3::QueueTracker::CommandKind::Arm;
					command.ExchangeOrderID = acked.ExchangeOrderId;
					PushQueueCommand(*marketDataChannel, command);
					command.Kind = Mdp3::QueueTracker::CommandKind::OwnQuantity;
					command.Quantity = std::abs(acked.OrderProfile.Quantity - acked.QuantityFilled);
					PushQueueCommand(*marketDataChannel, command);
				}
			}
		}
		if (OrderRejected)
			OrderRejected(orderRejected, message);
	}

	void RunAdmin()
	{
		while (_isRunning.load(std::memory_order_relaxed))
		{
			TryCatch([this]()
			{
				_server->ReadAdmin();
			});
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
	}

	// The market-data owner: adopt fresh subscriptions, then pump the feed into the books.
	void RunMarketData(MarketDataChannel& marketDataChannel)
	{
		std::array<uint8_t, 65536> buffer{};
		while (_isRunning.load(std::memory_order_relaxed))
		{
			TryCatch([&]()
			{
				// Step 1: Adopt any subscriptions the admin thread handed over, then apply any queue-tracking commands the execution thread did.
				typename MarketDataChannel::Subscription subscription{};
				while (marketDataChannel.Subscriptions.TryDequeue(subscription))
				{
					const Data::InstrumentHeader& header = _server->Context().GetInstrument(subscription.InstrumentId).Header();
					marketDataChannel.Books.Subscribe(header.ExchangeInstrumentId, subscription.InstrumentId, header.TickSize, header.DisplayFactor, subscription.MarketDepth, _secdefFile.Instruments()[static_cast<size_t>(header.InstrumentHeaderId)].SecurityGroup);
				}
				Mdp3::QueueTracker::Command command{};
				while (marketDataChannel.QueueCommands.TryDequeue(command))
					marketDataChannel.Books.Queue.Apply(command);

				// Step 2: Drain every datagram the adapter has queued, then publish once. With several packets
				// in hand every state but the last is already history, and a strategy woken for each would
				// only react to what the next packet overwrites. The bound keeps a saturated feed publishing.
				for (int32_t drained = 0; drained < MarketDataChannel::MaxPacketsPerBatch; ++drained)
				{
					const ssize_t n = marketDataChannel.IncrementalDataReceiver.Recv(buffer);
					if (n <= 0)
						break;
					marketDataChannel.Books.OnPacket(std::span<const uint8_t>(buffer.data(), static_cast<size_t>(n)), Tools::Timestamp::UtcNow());
				}
				marketDataChannel.Books.EndBatch();

				// Step 3: The recovery feed serves only recovery: join it when a book goes stale, drain it
				// until every book is rebuilt, then leave — a joined socket nobody reads fills its buffer
				// and drops from then on, and the backlog is stale photos anyway.
				if (marketDataChannel.Books.StaleCount() > 0)
				{
					if (!marketDataChannel.SnapshotDataReceiver.IsOpen())
					{
						marketDataChannel.SnapshotDataReceiver.Join(marketDataChannel.SnapshotIp, marketDataChannel.SnapshotPort, _cmeServerConfig.MarketDataInterfaceIp);
						std::cout << "CmeServer: channel " << marketDataChannel.ChannelId << " joined the snapshot feed (recovering "
						          << marketDataChannel.Books.StaleCount() << " books).\n";
					}
					while (marketDataChannel.Books.StaleCount() > 0)
					{
						const ssize_t snapshotBytes = marketDataChannel.SnapshotDataReceiver.Recv(buffer);
						if (snapshotBytes <= 0)
							break;
						marketDataChannel.Books.OnSnapshotPacket(std::span<const uint8_t>(buffer.data(), static_cast<size_t>(snapshotBytes)), Tools::Timestamp::UtcNow());
					}
				}
				else if (marketDataChannel.SnapshotDataReceiver.IsOpen())
				{
					marketDataChannel.SnapshotDataReceiver.Close();
					std::cout << "CmeServer: channel " << marketDataChannel.ChannelId << " left the snapshot feed (books recovered).\n";
				}
			});
		}
	}

	// The execution owner: drain order targets, poll the gateway, and bring a dropped session back — targets keep draining while it is down, the routers rejecting them straight back so strategies always know where they stand.
	void RunExecution(MarketSegment& marketSegment)
	{
		while (_isRunning.load(std::memory_order_relaxed))
		{
			TryCatch([&]()
			{
				_server->ReadExecution(marketSegment.MarketSegmentAllocation.CoreGroupId);
				marketSegment.MarketSegmentGateway->Poll();
				CheckWorkingOrdersDeadline(marketSegment);
				// A session that came back has replayed what it missed; only then is it worth asking CME which of our orders survived.
				if (marketSegment.MarketSegmentGateway->State() == ILink3::SessionState::Disconnected
				 && marketSegment.MarketSegmentGateway->MaybeReconnect(_partyDetailsListId))
					RequestWorkingOrders(marketSegment);
			});
		}
	}

	// Ask CME for every order this session still has working. Cancel-on-disconnect settles the orders the exchange knew about, but a request whose send died in flight left no trace on either side — the exchange never saw it, so it cancels nothing and reports nothing, and our state would call it Active forever. Only the exchange's own list separates those from live orders, so the reconcile waits for it (see OnOrderStatus) rather than inferring from silence.
	void RequestWorkingOrders(MarketSegment& marketSegment)
	{
		marketSegment.WorkingClientOrderIds.clear();
		const Tools::Timestamp now = Tools::Timestamp::UtcNow();
		marketSegment.MassStatusReqId = static_cast<uint64_t>(now.NanosSinceEpoch);   // unique per request; CME echoes it on every report
		marketSegment.MassStatusDeadline = now + Tools::Duration::FromSeconds(int64_t{5});
		if (!marketSegment.MarketSegmentGateway->SendOrder(ILink3::NewOrderMassStatusRequest(marketSegment.MassStatusReqId, marketSegment.MarketSegmentAllocation.MarketSegmentId, _ilink3Config.Parties.Operator, _ilink3Config.Parties.Location)))
			marketSegment.MassStatusReqId = 0;   // the session died again; the next reconnect asks afresh
	}

	// One working order CME names in answer to this segment's request: remember it, and once the last report lands, settle every order the exchange did not name.
	void OnMassOrderStatus(MarketSegment& marketSegment, const ILink3::ExecutionReportStatus& report)
	{
		if (marketSegment.MassStatusReqId == 0 || report.MassStatusReqID != marketSegment.MassStatusReqId)
			return;   // not this reconcile's answer
		Execution::OrderId clientOrderId{};
		if (ILink3::TryParseClientOrderId(report.ClOrdID, clientOrderId))
			marketSegment.WorkingClientOrderIds.push_back(clientOrderId);
		if (report.LastRptRequested == ILink3::BooleanNULL::True)
			ReconcileWorkingOrders(marketSegment);
	}

	// CME refused the request. "Order status not found" is a real answer — nothing is working — so the reconcile settles on the empty list; anything else leaves us blind, and every order stands until an operator says otherwise.
	void OnWorkingOrdersUnavailable(MarketSegment& marketSegment, const ILink3::BusinessReject& report)
	{
		if (report.BusinessRejectReason == 116)
		{
			ReconcileWorkingOrders(marketSegment);
			return;
		}
		marketSegment.MassStatusReqId = 0;
		throw std::runtime_error("CmeServer: segment " + std::to_string(marketSegment.MarketSegmentAllocation.MarketSegmentId) + " refused the working-order status request ("
			+ std::to_string(report.BusinessRejectReason) + ": " + report.Text.ToString() + "); its orders are left as they stand");
	}

	// Stop waiting for an answer that never came. Without the exchange's list a live order is indistinguishable from a lost one, so nothing is failed — failing a live order would tell the strategy it is flat while the order still rests at CME.
	void CheckWorkingOrdersDeadline(MarketSegment& marketSegment)
	{
		if (marketSegment.MassStatusReqId == 0 || Tools::Timestamp::UtcNow() < marketSegment.MassStatusDeadline)
			return;
		marketSegment.MassStatusReqId = 0;
		throw std::runtime_error("CmeServer: segment " + std::to_string(marketSegment.MarketSegmentAllocation.MarketSegmentId)
			+ " never answered its working-order status request; its orders are left as they stand");
	}

	// Settle a mass cancel: the report names every order the exchange actually pulled, so each one is
	// advanced to Done off its own acked state. Reports may arrive in fragments; each carries its own
	// batch, so every fragment is applied as it lands rather than waiting for the last.
	void OnMassActionReport(MarketSegment& marketSegment, const ILink3::OrderMassActionReport& report)
	{
		if (report.MassActionResponse == ILink3::MassActionResponse::Rejected)
			throw std::runtime_error("CmeServer: segment " + std::to_string(marketSegment.MarketSegmentAllocation.MarketSegmentId)
				+ " refused the cancel-everything request (reason " + std::to_string(report.MassActionRejectReason) + "); its orders are still working");

		marketSegment.MassActionOrderRequestId = 0;
		const Tools::Timestamp exchangeTimestamp(static_cast<int64_t>(report.TransactTime));
		int32_t cancelled = 0;
		for (const ILink3::OrderMassActionReport_NoAffectedOrders& affected : ILink3::OrderMassActionReportGroups::Of(report).NoAffectedOrders())
		{
			Execution::OrderId clientOrderId{};
			if (!ILink3::TryParseClientOrderId(affected.OrigCIOrdID, clientOrderId))
				continue;
			InstrumentRouter* instrumentRouter = GetInstrumentRouter(clientOrderId.InstrumentId());
			if (instrumentRouter == nullptr)
				continue;
			instrumentRouter->OnOrderMassCancelled(clientOrderId, exchangeTimestamp);
			++cancelled;
		}
		std::cout << "CmeServer: segment " << marketSegment.MarketSegmentAllocation.MarketSegmentId << " cancelled " << cancelled
		          << " of " << report.TotalAffectedOrders << " working orders.\n";
	}

	// Fail every order this segment believes is working that CME did not name: it does not exist at the exchange, so the strategy must stop counting on it (the reject also frees its queue-tracker slot). Absence here is the exchange's own answer, so this cannot condemn a live order.
	void ReconcileWorkingOrders(MarketSegment& segment)
	{
		segment.MassStatusReqId = 0;
		const int32_t ordersCapacity = _server->Context().ServerHeader().GetReadonlyRef().OrdersCapacity();
		int32_t failed = 0;
		for (int32_t index = 0; index < ordersCapacity; ++index)
		{
			const Execution::OrderState orderState = _server->Context().GetOrderState(index).GetReadonlyRef();
			if (orderState.OrderStateStatus != Execution::OrderStateStatus::Active || orderState.OrderHeader.OrderId == uint64_t{0})
				continue;
			const int32_t instrumentId = orderState.OrderHeader.OrderId.InstrumentId();
			InstrumentRouter* instrumentRouter = GetInstrumentRouter(instrumentId);
			if (instrumentRouter == nullptr || instrumentRouter->GatewayUsed() != segment.MarketSegmentGateway.get())
				continue;
			if (std::find(segment.WorkingClientOrderIds.begin(), segment.WorkingClientOrderIds.end(), orderState.OrderHeader.OrderId.ClientOrderId) != segment.WorkingClientOrderIds.end())
				continue;
			instrumentRouter->OnOrderSendFailed(orderState.OrderHeader.OrderId);
			++failed;
		}
		std::cout << "CmeServer: segment " << segment.MarketSegmentAllocation.MarketSegmentId << " reconciled — "
		          << segment.WorkingClientOrderIds.size() << " working at the exchange, " << failed << " failed.\n";
	}

	// Run one service-loop pass, reporting anything thrown to the alert wiring.
	template <typename Action> 
	void TryCatch(const Action& action)
	{
		try
		{
			action();
		}
		catch (const std::exception& error)
		{
			std::cout << "CmeServer: " << error.what() << "\n";
			if (Exception)
				Exception(error);
		}
	}

	// Route one execution report to its instrument's router (the client order id carries the instrument id); reports with no per-order id are only logged.
	void OnBusinessMessage(MarketSegment& segment, const ILink3::FramedMessage& message)
	{
		// Step 1: A working-order status report, or a refusal of the request that asked for it, belongs to this session's reconcile — not to any one order.
		if (message.TemplateId == ILink3::ExecutionReportStatus::TemplateId)
		{
			OnMassOrderStatus(segment, *message.As<ILink3::ExecutionReportStatus>());
			return;
		}
		if (message.TemplateId == ILink3::OrderMassActionReport::TemplateId)
		{
			OnMassActionReport(segment, *message.As<ILink3::OrderMassActionReport>());
			return;
		}
		if (message.TemplateId == ILink3::BusinessReject::TemplateId && segment.MassStatusReqId != 0
		 && message.As<ILink3::BusinessReject>()->BusinessRejectRefID == segment.MassStatusReqId)
		{
			OnWorkingOrdersUnavailable(segment, *message.As<ILink3::BusinessReject>());
			return;
		}
		if (message.TemplateId == ILink3::BusinessReject::TemplateId && segment.MassActionOrderRequestId != 0
		 && message.As<ILink3::BusinessReject>()->BusinessRejectRefID == segment.MassActionOrderRequestId)
		{
			segment.MassActionOrderRequestId = 0;
			throw std::runtime_error("CmeServer: segment " + std::to_string(segment.MarketSegmentAllocation.MarketSegmentId)
				+ " refused the cancel-everything request (business reject " + std::to_string(message.As<ILink3::BusinessReject>()->BusinessRejectReason)
				+ "); its orders are still working");
		}

		Execution::OrderId clientOrderId{};
		if (InstrumentRouter::TryGetClientOrderId(message, clientOrderId))
		{
			const int32_t instrumentId = clientOrderId.InstrumentId();
			InstrumentRouter* router = GetInstrumentRouter(instrumentId);
			if (router != nullptr)
			{
				router->OnBusinessMessage(message);
				return;
			}
		}
		// A BusinessReject carries no ClOrdID, but its order-request id (BusinessRejectRefID) packs the instrument — route it to that router's OnBusinessMessage, same as any report; the router rejects the order the refused message belonged to.
		if (message.TemplateId == ILink3::BusinessReject::TemplateId)
		{
			const int32_t instrumentId = ILink3::OrderRequestId(message.As<ILink3::BusinessReject>()->BusinessRejectRefID).InstrumentId();
			InstrumentRouter* router = GetInstrumentRouter(instrumentId);
			if (router != nullptr)
			{
				router->OnBusinessMessage(message);
				return;
			}
		}
		std::cout << "CmeServer: unrouted " << ILink3::ToObjectType(message.TemplateId) << ": "
		          << ILink3::ToJsonLine(message.TemplateId, message.Body) << "\n";
	}
};

// The kernel-socket form; production instantiates BasicCmeServer<ILink3::ZfConnection> for the kernel-bypass transport.
using CmeServer = BasicCmeServer<ILink3::TcpConnection>;

} // namespace Server
