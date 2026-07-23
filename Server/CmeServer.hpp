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
#include "MarketSegments.hpp"
#include "ILink3Config.hpp"
#include "CmeLogger.hpp"
#include "MarketSegmentGateway.hpp"
#include "SessionStore.hpp"
#include "InstrumentRouter.hpp"
#include "SecDefFile.hpp"
#include "BookBuilder.hpp"
#include "ChannelConfig.hpp"
#include "FeedArbitrator.hpp"
#include "UdpReceiver.hpp"
#include "Server.hpp"             // Provider::Server (the shared-memory hub)
#include "OrderIdAllocator.hpp"
#include "LowLatency.hpp"

#include <array>
#include <atomic>
#include <cstdint>
#include <functional>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace Server
{

template <typename Connection, typename MdReceiver = Mdp3::UdpReceiver> class BasicCmeServer
{
	// The gateway and router stamped for this server's transport.
	using GatewayType = ILink3::BasicMarketSegmentGateway<Connection>;
	using RouterType = ILink3::BasicInstrumentRouter<GatewayType>;

	// One running market segment: its settings, its venue connections, and the single producer,
	// single consumer ring handing fresh subscriptions from the admin thread to the market-data thread.
	struct MarketSegment
	{
		MarketSegmentAllocation Config;
		std::unique_ptr<GatewayType> Gateway;
		Mdp3::FeedArbitrator<MdReceiver> Receiver;   // the arbitrated incremental pair (B when configured)
		MdReceiver SnapshotReceiver;                 // read only while any instrument awaits a snapshot
		Mdp3::BookBuilder Books;

		struct Subscription
		{
			int32_t SecurityID = 0;
			int32_t InstrumentId = 0;
			double TickSize = 0.0;
			double DisplayFactor = 0.0;
		};
		static constexpr uint32_t SubscriptionRingLength = 256;
		std::array<Subscription, SubscriptionRingLength> Subscriptions;
		std::atomic<uint32_t> SubscriptionsWritten{0};   // admin thread advances (release)
		uint32_t SubscriptionsRead = 0;                  // market-data thread only

		// Queue-tracking lifecycle commands from the execution thread, same shape of handoff.
		static constexpr uint32_t QueueRingLength = 256;
		std::array<Mdp3::QueueTracker::Command, QueueRingLength> QueueCommands;
		std::atomic<uint32_t> QueueWritten{0};           // execution thread advances (release)
		uint32_t QueueRead = 0;                          // market-data thread only

		int64_t NextReconnectNanos = 0;                  // paces reconnect attempts (execution thread only)
	};

	// Hand one queue-tracking command across a segment's ring.
	static void PushQueueCommand(MarketSegment& segment, const Mdp3::QueueTracker::Command& command)
	{
		const uint32_t written = segment.QueueWritten.load(std::memory_order_relaxed);
		segment.QueueCommands[written % MarketSegment::QueueRingLength] = command;
		segment.QueueWritten.store(written + 1, std::memory_order_release);
	}

	// ---- configuration (set once) ----
	CmeServerConfig _config;
	MarketSegments _marketSegments;
	ILink3::ILink3Config _ilink3Config;
	const SecDef::SecDefFile& _secdef;        // owned by the caller; outlives this server
	const Mdp3::ChannelConfig& _channels;     // owned by the caller; outlives this server

	// ---- the seam and the venue ----
	Provider::Server _server;
	ILink3::CmeLoggerManager _loggerManager;
	std::vector<std::unique_ptr<MarketSegment>> _segments;
	std::vector<const SecDef::Loaded*> _loadedByHeaderId;   // catalog order == header id
	std::array<std::unique_ptr<RouterType>, 64> _routers;   // by instrument id

	// ---- service threads ----
	std::vector<std::thread> _threads;
	std::atomic<bool> _running{false};
	uint64_t _partyDetailsListId = 0;   // the registered party id; reapplied after every reconnect

public:
	// Raised with any exception a service thread catches; the owner wires it to the alerts.
	std::function<void(const std::exception&)> Exception;

	BasicCmeServer(const CmeServerConfig& config, const MarketSegments& marketSegments, const ILink3::ILink3Config& ilink3Config, const SecDef::SecDefFile& secdef, const Mdp3::ChannelConfig& channels)
		: _config(config), _marketSegments(marketSegments), _ilink3Config(ilink3Config), _secdef(secdef), _channels(channels), _server(MakeServerHeader(config, marketSegments, secdef))
	{
		// Step 1: Commit the whole instrument universe to the catalog.
		CommitCatalog();

		// Step 2: When a strategy allocates an instrument, build its order router and subscribe its market data.
		_server.AllocateInstrument = [this](const Provider::AllocateInstrument& allocate)
		{
			OnAllocateInstrument(allocate);
		};

		// Step 3: Route a strategy's order target (already risk-checked by the server) to the instrument's router.
		_server.OrderTarget = [this](const Execution::OrderTarget& orderTarget)
		{
			RouterType* router = _routers[static_cast<size_t>(orderTarget.OrderHeader.OrderId.InstrumentId())].get();
			if (router != nullptr)
				router->OnOrderTarget(orderTarget);
			else
				std::cout << "CmeServer: no router for instrument " << orderTarget.OrderHeader.OrderId.InstrumentId()
				          << " (its segment is not served)\n";
		};

		// Step 4: One bundle per configured segment: the order gateway and its message log, the market-data receiver, and the book builder wired into the server.
		for (const MarketSegmentAllocation& segmentConfig : _marketSegments.Segments)
		{
			auto segment = std::make_unique<MarketSegment>();
			segment->Config = segmentConfig;

			ILink3::CmeLogger& logger = _loggerManager.NewLogger(
				ILink3::CmeLoggerManager::LogDirectory("/mnt/S", _ilink3Config.Environment, segmentConfig.MarketSegmentId), segmentConfig.MarketSegmentId);
			segment->Gateway = std::make_unique<GatewayType>(_ilink3Config, segmentConfig.MarketSegmentId, &logger,
				/*useSecondary*/ false, ILink3::SessionStore::Directory("/mnt/S", _ilink3Config.Environment));
			segment->Gateway->OnBusinessMessage = [this](const ILink3::FramedMessage& message)
			{
				DispatchExecutionReport(message);
			};

			segment->Books.OnMarketByPrice = [this](Data::MarketByPrice& marketByPrice, std::span<uint8_t> span)
			{
				_server.OnMarketByPrice(marketByPrice, span);
			};
			segment->Books.OnTrade = [this](const Data::Trade& trade)
			{
				_server.OnTrade(trade);
			};

			// The queue tracker reads the authoritative book (written by this market-data thread, so consistent) and publishes into the server-owned order state.
			segment->Books.ReadSide = [this](int32_t instrumentId, bool isBid, Data::Level* levels, int32_t capacity)
			{
				const Data::MarketByPrice64& book = _server.Context().GetMarketByPrice64(instrumentId).GetReadonlyRef();
				const Data::SideByPrice64& side = isBid ? book.Bids : book.Asks;
				int32_t count = 0;
				Data::SideByPrice64::Enumerator enumerator = side.GetEnumerator();
				while (count < capacity && enumerator.MoveNext())
					levels[count++] = enumerator.Current();
				return count;
			};
			segment->Books.Queue.ReadLevelQuantity = [this](int32_t instrumentId, bool isBid, int32_t ticks)
			{
				const Data::MarketByPrice64& book = _server.Context().GetMarketByPrice64(instrumentId).GetReadonlyRef();
				return isBid ? book.Bids.GetQuantity(ticks) : book.Asks.GetQuantity(ticks);
			};
			segment->Books.Queue.IsPriceVisible = [this](int32_t instrumentId, bool isBid, int32_t ticks)
			{
				// Visible when the side shows fewer than the ten levels the exchange publishes, or the price is at or better than the worst shown level.
				const Data::MarketByPrice64& book = _server.Context().GetMarketByPrice64(instrumentId).GetReadonlyRef();
				const Data::SideByPrice64& side = isBid ? book.Bids : book.Asks;
				if (side.Count() < 10)
					return true;
				Data::SideByPrice64::Enumerator enumerator = side.GetEnumerator();
				int32_t worst = 0;
				for (int32_t n = 0; n < 10 && enumerator.MoveNext(); ++n)
					worst = enumerator.Current().Ticks;
				return isBid ? ticks >= worst : ticks <= worst;
			};
			segment->Books.Queue.OnQuantityAhead = [this](uint64_t clientOrderId, int32_t quantityAhead)
			{
				_server.OnQuantityAhead(clientOrderId, quantityAhead);
			};

			_segments.push_back(std::move(segment));
		}
	}

	// Stopping on destruction keeps a thrown exception from unwinding into live service threads.
	~BasicCmeServer()
	{
		Stop();
	}

	Provider::Server& Server() { return _server; }

	// Test hook: kill every segment's connection without a Terminate, as a network failure would, so the reconnect path can be exercised end to end.
	void DropConnections()
	{
		for (std::unique_ptr<MarketSegment>& segment : _segments)
			segment->Gateway->DropConnection();
	}

	// The catalog position of an instrument by its exchange id, or -1 if not committed.
	int32_t FindInstrumentHeaderId(int32_t securityId) const
	{
		for (size_t headerId = 0; headerId < _loadedByHeaderId.size(); ++headerId)
			if (_loadedByHeaderId[headerId]->SecurityID == securityId)
				return static_cast<int32_t>(headerId);
		return -1;
	}

	// Open every segment's connections, then start the pinned service threads.
	void Start()
	{
		// Step 1: Start the message-log drain.
		_loggerManager.Start();

		// Step 2: Register the trading parties once so every order references the registered id instead of its own definition; 0 (unconfigured or failed) means on-demand mode.
		_partyDetailsListId = RegisterParties();

		// Step 3: Open every segment's connections — log on to the order gateway (a short receive limit lets a quiet connection hand control straight back) and join the incremental feed.
		for (std::unique_ptr<MarketSegment>& segment : _segments)
		{
			segment->Gateway->Connect();
			if (!segment->Gateway->Logon())
				throw std::runtime_error("CmeServer: logon failed on segment " + std::to_string(segment->Config.MarketSegmentId));
			segment->Gateway->SetPartyDetailsListId(_partyDetailsListId);
			segment->Gateway->SetReceiveTimeout(1);

			const Mdp3::Channel* channel = _channels.FindChannel(segment->Config.ChannelId);
			if (channel == nullptr)
				throw std::runtime_error("CmeServer: channel " + std::to_string(segment->Config.ChannelId) + " not in the channel configuration");
			const Mdp3::Connection* feed = channel->Find("I", 'A');
			if (feed == nullptr)
				throw std::runtime_error("CmeServer: channel " + std::to_string(segment->Config.ChannelId) + " has no incremental feed");
			segment->Receiver.A.Join(feed->Ip, feed->Port, _config.MarketDataInterfaceIp);
			const Mdp3::Connection* feedB = channel->Find("I", 'B');
			if (!_config.MarketDataInterfaceIpB.empty() && feedB != nullptr)
			{
				segment->Receiver.B.Join(feedB->Ip, feedB->Port, _config.MarketDataInterfaceIpB);
				segment->Receiver.HasB = true;
			}
			const Mdp3::Connection* snapshotFeed = channel->Find("S", 'A');
			if (snapshotFeed == nullptr)
				throw std::runtime_error("CmeServer: channel " + std::to_string(segment->Config.ChannelId) + " has no snapshot feed");
			segment->SnapshotReceiver.Join(snapshotFeed->Ip, snapshotFeed->Port, _config.MarketDataInterfaceIp, /*recvTimeoutMilliseconds*/ 1);

			std::cout << "CmeServer: " << segment->Config.Name << " (segment " << segment->Config.MarketSegmentId
			          << ") up — gateway session open, market data " << feed->Id
			          << " (" << feed->Ip << ":" << feed->Port << "), core group " << segment->Config.CoreGroupId << "\n";
		}

		// Step 4: The admin thread services connections and allocations on the background cores.
		_running = true;
		_threads.push_back(Tools::LowLatency::StartBackgroundThread("CmeServer.Admin", [this]()
		{
			while (_running.load(std::memory_order_relaxed))
			{
				Guarded([this]() { _server.ReadAdmin(); });
				std::this_thread::sleep_for(std::chrono::milliseconds(1));
			}
		}));

		// Step 5: Per segment, the two pinned owners: market data and execution.
		for (std::unique_ptr<MarketSegment>& segmentPtr : _segments)
		{
			MarketSegment* segment = segmentPtr.get();
			_threads.emplace_back([this, segment]()
			{
				Pin(segment->Config.MarketDataCore);
				RunMarketData(*segment);
			});
			_threads.emplace_back([this, segment]()
			{
				Pin(segment->Config.ExecutionCore);
				RunExecution(*segment);
			});
		}
	}

	// Stop the threads, close the connections, and shut the seam down.
	void Stop()
	{
		_running = false;
		for (std::thread& thread : _threads)
			if (thread.joinable())
				thread.join();
		_threads.clear();

		for (std::unique_ptr<MarketSegment>& segment : _segments)
		{
			if (segment->Gateway->State() == ILink3::SessionState::Established)
				segment->Gateway->Disconnect();
			segment->Receiver.Close();
			segment->SnapshotReceiver.Close();
		}
		_server.Stop();
		_loggerManager.Stop();
	}

private:
	// The server's shared-memory identity: directory-path name, which core groups exist (the admin channel plus each segment's), and room for every instrument.
	static Provider::ServerHeader MakeServerHeader(const CmeServerConfig& config, const MarketSegments& marketSegments, const SecDef::SecDefFile& secdef)
	{
		Provider::ServerHeader header = Provider::Server::DefaultServerHeader;
		header.ServerName = Tools::String128(Provider::ServerContext::GetDirectoryPath(config.ServerName).string());
		header.InstrumentsCapacity = static_cast<int32_t>(secdef.Instruments().size()) + 1024;
		header.CoreGroupIds.Set(Socket::SocketChannel::Admin);
		for (const MarketSegmentAllocation& segment : marketSegments.Segments)
			header.CoreGroupIds.Set(segment.CoreGroupId);
		return header;
	}

	// Register the trading parties on the Order Entry Service Gateway at start-up; returns the id every session references, or 0 (on-demand, a definition per order) when unconfigured or it fails — trading is never blocked on this.
	uint64_t RegisterParties()
	{
		// Step 1: Not configured means on-demand.
		const int32_t serviceSegmentId = _ilink3Config.ServiceGatewayMarketSegmentID;
		if (serviceSegmentId == 0)
			return 0;

		// Step 2: Open an ephemeral session (no session directory — nothing recoverable flows, and a fresh id per run keeps registrations collision-free), register, and close it.
		try
		{
			ILink3::CmeLogger& logger = _loggerManager.NewLogger(
				ILink3::CmeLoggerManager::LogDirectory("/mnt/S", _ilink3Config.Environment, serviceSegmentId), serviceSegmentId);
			ILink3::MarketSegmentGateway gateway(_ilink3Config, serviceSegmentId, &logger);
			gateway.Connect();
			if (!gateway.Logon())
			{
				std::cout << "CmeServer: service-gateway logon failed; trading on-demand.\n";
				return 0;
			}
			const bool registered = gateway.RegisterPartyDetails();
			gateway.Disconnect();
			return registered ? gateway.PartyDetailsListId() : 0;
		}
		catch (const std::exception& error)
		{
			std::cout << "CmeServer: party registration failed (" << error.what() << "); trading on-demand.\n";
			return 0;
		}
	}

	// Commit every instrument in the security-definition file; those on a served segment carry its core group, the rest stay catalog-only until their segment is added, and catalog order defines the header ids.
	void CommitCatalog()
	{
		for (const SecDef::Loaded& loaded : _secdef.Instruments())
		{
			const MarketSegmentAllocation* segment = FindSegment(loaded.MarketSegmentID);
			Data::InstrumentHeader128 header = loaded.Header;
			header.Base.CoreGroupId = segment != nullptr ? static_cast<uint8_t>(segment->CoreGroupId) : uint8_t(0);
			_server.OnInstrumentHeader(header);
			_loadedByHeaderId.push_back(&loaded);
		}
		std::cout << "CmeServer: committed " << _loadedByHeaderId.size() << " instruments to the catalog.\n";
	}

	const MarketSegmentAllocation* FindSegment(int32_t marketSegmentId) const
	{
		for (const MarketSegmentAllocation& segment : _marketSegments.Segments)
			if (segment.MarketSegmentId == marketSegmentId)
				return &segment;
		return nullptr;
	}

	MarketSegment* FindSegmentBundle(int32_t marketSegmentId)
	{
		for (std::unique_ptr<MarketSegment>& segment : _segments)
			if (segment->Config.MarketSegmentId == marketSegmentId)
				return segment.get();
		return nullptr;
	}

	// A freshly allocated instrument: build its order router and hand its market-data subscription to the segment's market-data thread.
	void OnAllocateInstrument(const Provider::AllocateInstrument& allocate)
	{
		// Step 1: Idempotent — a re-allocation of the same instrument keeps its router.
		if (_routers[static_cast<size_t>(allocate.InstrumentId)] != nullptr)
			return;

		// Step 2: Only instruments on a served segment become tradeable.
		const SecDef::Loaded& loaded = *_loadedByHeaderId[static_cast<size_t>(allocate.InstrumentHeaderId)];
		MarketSegment* segment = FindSegmentBundle(loaded.MarketSegmentID);
		if (segment == nullptr)
		{
			std::cout << "CmeServer: instrument " << allocate.InstrumentId << " (SecurityID " << loaded.SecurityID
			          << ") is on unserved segment " << loaded.MarketSegmentID << " — catalog only.\n";
			return;
		}

		// Step 3: The order router, its events flowing back into the server.
		const double tickSize = loaded.Header.AsInstrumentHeader().TickSize;
		auto router = std::make_unique<RouterType>(allocate.InstrumentId, loaded.SecurityID, segment->Gateway.get(), tickSize, loaded.DisplayFactor, _ilink3Config.Parties.Operator, _ilink3Config.Parties.Location);
		router->OrderState = [this](const Execution::OrderState& state)
		{
			Execution::OrderState copy = state;
			_server.OnOrderState(copy);
		};
		router->OnFill = [this](const Execution::Fill& fill)
		{
			Execution::Fill copy = fill;
			_server.OnFill(copy);
		};
		router->OrderRejected = [this](const Execution::OrderRejected& rejected, const std::string& text)
		{
			Execution::OrderRejected copy = rejected;
			_server.OnOrderRejected(copy, text);
		};
		// The last acked state, for attributing fills — durable across router restarts.
		router->ReadOrderState = [this](uint64_t clientOrderId)
		{
			return _server.Context().GetOrderState(Execution::OrderIdAllocator::GetGlobalIndex(clientOrderId)).GetReadonlyRef();
		};
		// Step 3b: The order lifecycle feeds the queue tracker across the segment's ring — sent pre-arms at the price, live reconciles, partial fills shrink our size, done frees the slot.
		MarketSegment* segmentPointer = segment;
		const int32_t securityId = loaded.SecurityID;
		const int32_t instrumentId = allocate.InstrumentId;
		router->OnOrderSent = [segmentPointer, securityId, instrumentId](uint64_t clientOrderId, int32_t ticks, int32_t quantity, bool isBid)
		{
			Mdp3::QueueTracker::Command command{};
			command.Kind = Mdp3::QueueTracker::CommandKind::PreArm;
			command.IsBid = isBid ? 1 : 0;
			command.SecurityID = securityId;
			command.InstrumentId = instrumentId;
			command.Ticks = ticks;
			command.Quantity = quantity;
			command.ClientOrderId = clientOrderId;
			PushQueueCommand(*segmentPointer, command);
		};
		router->OnOrderLive = [segmentPointer](uint64_t clientOrderId, uint64_t exchangeOrderId)
		{
			Mdp3::QueueTracker::Command command{};
			command.Kind = Mdp3::QueueTracker::CommandKind::Arm;
			command.ClientOrderId = clientOrderId;
			command.ExchangeOrderID = exchangeOrderId;
			PushQueueCommand(*segmentPointer, command);
		};
		router->OnOrderQuantity = [segmentPointer](uint64_t clientOrderId, int32_t remainingQuantity)
		{
			Mdp3::QueueTracker::Command command{};
			command.Kind = Mdp3::QueueTracker::CommandKind::OwnQuantity;
			command.Quantity = remainingQuantity;
			command.ClientOrderId = clientOrderId;
			PushQueueCommand(*segmentPointer, command);
		};
		router->OnOrderDone = [segmentPointer](uint64_t clientOrderId)
		{
			Mdp3::QueueTracker::Command command{};
			command.Kind = Mdp3::QueueTracker::CommandKind::Disarm;
			command.ClientOrderId = clientOrderId;
			PushQueueCommand(*segmentPointer, command);
		};

		_routers[static_cast<size_t>(allocate.InstrumentId)] = std::move(router);

		// Step 4: Hand the market-data subscription to the segment's market-data thread.
		const uint32_t written = segment->SubscriptionsWritten.load(std::memory_order_relaxed);
		segment->Subscriptions[written % MarketSegment::SubscriptionRingLength] =
			typename MarketSegment::Subscription{loaded.SecurityID, allocate.InstrumentId, tickSize, loaded.DisplayFactor};
		segment->SubscriptionsWritten.store(written + 1, std::memory_order_release);

		std::cout << "CmeServer: instrument " << allocate.InstrumentId << " -> SecurityID "
		          << loaded.SecurityID << " on segment " << loaded.MarketSegmentID << "\n";
	}

	// The market-data owner: adopt fresh subscriptions, then pump the feed into the books.
	void RunMarketData(MarketSegment& segment)
	{
		std::array<uint8_t, 65536> buffer{};
		while (_running.load(std::memory_order_relaxed))
		{
			Guarded([&]()
			{
				// Step 1: Adopt any subscriptions the admin thread handed over.
				while (segment.SubscriptionsRead != segment.SubscriptionsWritten.load(std::memory_order_acquire))
				{
					const typename MarketSegment::Subscription& subscription = segment.Subscriptions[segment.SubscriptionsRead % MarketSegment::SubscriptionRingLength];
					segment.Books.Subscribe(subscription.SecurityID, subscription.InstrumentId, subscription.TickSize, subscription.DisplayFactor);
					++segment.SubscriptionsRead;
				}
				while (segment.QueueRead != segment.QueueWritten.load(std::memory_order_acquire))
				{
					segment.Books.Queue.Apply(segment.QueueCommands[segment.QueueRead % MarketSegment::QueueRingLength]);
					++segment.QueueRead;
				}

				// Step 2: One receive; a whole datagram goes to the book builder.
				const ssize_t n = segment.Receiver.Recv(buffer);
				if (n > 0)
					segment.Books.OnPacket(std::span<const uint8_t>(buffer.data(), static_cast<size_t>(n)), Tools::Timestamp::UtcNow());

				// Step 3: While any instrument awaits its snapshot, drain the snapshot feed too (else its cyclic data ages out unread in the kernel, harmlessly).
				while (segment.Books.StaleCount() > 0)
				{
					const ssize_t snapshotBytes = segment.SnapshotReceiver.Recv(buffer);
					if (snapshotBytes <= 0)
						break;
					segment.Books.OnSnapshotPacket(std::span<const uint8_t>(buffer.data(), static_cast<size_t>(snapshotBytes)), Tools::Timestamp::UtcNow());
				}
			});
		}
	}

	// The execution owner: drain order targets, poll the gateway, and bring a dropped session back — targets keep draining while it is down, the routers rejecting them straight back so strategies always know where they stand.
	void RunExecution(MarketSegment& segment)
	{
		while (_running.load(std::memory_order_relaxed))
		{
			Guarded([&]()
			{
				_server.ReadExecution(segment.Config.CoreGroupId);
				segment.Gateway->Poll();
				if (segment.Gateway->State() == ILink3::SessionState::Disconnected)
					MaybeReconnect(segment);
			});
		}
	}

	// One paced reconnect attempt for a dropped session: drain the bounded recovery replay, re-apply the party registration, then fail any order whose send died with the old connection (its acknowledgment would have replayed by now).
	void MaybeReconnect(MarketSegment& segment)
	{
		// Step 1: Pace the attempts — CME refuses an immediate reconnect while it tears the old session down; the address alternation covers primary and backup.
		const int64_t now = Tools::Timestamp::UtcNow().NanosSinceEpoch;
		if (now < segment.NextReconnectNanos)
			return;
		segment.NextReconnectNanos = now + 1'000'000'000LL;
		std::cout << "CmeServer: segment " << segment.Config.MarketSegmentId << " session down; reconnecting...\n";
		if (!segment.Gateway->TryReconnect())
			return;

		// Step 2: Session back — restore its settings and drain the recovery replay so working-order state is current before anything new happens.
		segment.Gateway->SetPartyDetailsListId(_partyDetailsListId);
		segment.Gateway->SetReceiveTimeout(1);
		const int64_t drainDeadline = Tools::Timestamp::UtcNow().NanosSinceEpoch + 3'000'000'000LL;
		while (segment.Gateway->RecoveryOutstanding() && Tools::Timestamp::UtcNow().NanosSinceEpoch < drainDeadline)
			segment.Gateway->Poll();

		// Step 3: Whatever is still unacknowledged was lost with the old connection.
		SweepUnacknowledged(segment);
	}

	// After a reconnect's replay, fail any order the exchange never saw — server-acked (Active) but carrying no exchange order id, since an acknowledged one would have replayed by now — by scanning the shared order states (the router keeps none); a cold path.
	void SweepUnacknowledged(MarketSegment& segment)
	{
		const int32_t capacity = _server.Context().ServerHeader().GetReadonlyRef().OrdersCapacity();
		int32_t swept = 0;
		for (int32_t index = 0; index < capacity; ++index)
		{
			const Execution::OrderState state = _server.Context().GetOrderState(index).GetReadonlyRef();
			if (state.OrderStateStatus != Execution::OrderStateStatus::Active
			 || state.ExchangeOrderId != 0 || state.OrderHeader.OrderId == uint64_t{0})
				continue;
			const int32_t instrumentId = state.OrderHeader.OrderId.InstrumentId();
			if (static_cast<size_t>(instrumentId) >= _routers.size() || _routers[static_cast<size_t>(instrumentId)] == nullptr || _routers[static_cast<size_t>(instrumentId)]->GatewayUsed() != segment.Gateway.get())
				continue;
			Execution::OrderRejected rejected{};
			rejected.OrderHeader = state.OrderHeader;
			rejected.OrderTargetAction = Execution::OrderTargetAction::Create;
			rejected.OrderRejectedSource = Execution::OrderRejectedSource::Server;
			rejected.OrderProfile = state.OrderProfile;
			_server.OnOrderRejected(rejected, "session down: order never reached the exchange");
			++swept;
		}
		if (swept > 0)
			std::cout << "CmeServer: failed " << swept << " orders the exchange never saw on segment "
			          << segment.Config.MarketSegmentId << ".\n";
	}

	// Pin the calling thread to its segment core at real-time priority; degrade loudly but keep running where the machine refuses (an unprivileged test run).
	void Pin(int32_t core)
	{
		try
		{
			Tools::LowLatency::PinCurrentThreadToCore(core);
			Tools::LowLatency::SetThreadPriorityCritical();
		}
		catch (const std::exception& error)
		{
			std::cout << "CmeServer: pinning to core " << core << " degraded: " << error.what() << "\n";
		}
	}

	// Run one service-loop pass, reporting anything thrown to the alert wiring.
	template <typename Action> void Guarded(const Action& action)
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
	void DispatchExecutionReport(const ILink3::FramedMessage& message)
	{
		uint64_t clientOrderId = 0;
		if (RouterType::TryGetClientOrderId(message, clientOrderId))
		{
			const int32_t instrumentId = Execution::OrderIdAllocator::GetInstrumentId(clientOrderId);
			RouterType* router = static_cast<size_t>(instrumentId) < _routers.size() ? _routers[static_cast<size_t>(instrumentId)].get() : nullptr;
			if (router != nullptr)
			{
				router->OnExecutionReport(message);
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
