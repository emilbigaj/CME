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

#include "AdapterClock.hpp"
#include "CmeServerConfig.hpp"
#include "MarketSegmentAllocation.hpp"
#include "Schedule.hpp"
#include "ILink3Config.hpp"
#include "CmeLogger.hpp"
#include "MarketSegmentGateway.hpp"
#include "SessionStore.hpp"
#include "FrontMonths.hpp"
#include "InstrumentRouter.hpp"
#include "LatencyName.hpp"
#include "SecDefFile.hpp"
#include "BookBuilder.hpp"
#include "OrderBuiltBooks.hpp"
#include "MDP3Config.hpp"
#include "FeedArbitrator.hpp"
#include "Socket.hpp"
#include "UdpReceiver.hpp"
#include "Server.hpp"             // Provider::Server (the shared-memory hub)
#include "OrderIdAllocator.hpp"
#include "LowLatency.hpp"
#include "Series.hpp"            // Data::Point (one latency measurement)
#include "ObjectQueue.hpp"      // Tools::ObjectQueue (the typed single-writer hand-off)

#include <algorithm>
#include <array>
#include <atomic>
#include <csignal>
#include <filesystem>
#include <chrono>
#include <cstdint>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <spawn.h>
#include <sys/wait.h>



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

	// One thread's latency series, by latency point; a point the thread never measures stays null. Each pinned thread sets its own at start, so a record is appended to a ring only its thread writes.
	using LatencySeries = std::array<Provider::Series<Data::Point>*, magic_enum::enum_count<ILink3::LatencyName>()>;
	static inline thread_local const LatencySeries* t_latencySeries = nullptr;

	// One of a channel's recovery feeds, joined only while the books need it: CME's own guidance, and a
	// joined socket nobody reads fills its buffer and drops from then on. Both sides' addresses are
	// resolved at start; the market-data thread joins one side while it is needed, switches to the
	// other when the joined side stays silent (a line may not carry one side at all), and starts the
	// next recovery on the side that last delivered.
	struct RecoveryFeed
	{
		std::string Name;                           // for the log: which feed this is
		std::string Need;                           // for the log: what it is joined for
		MdReceiver Receiver;
		std::string Ips[2];                         // [0] feed A, [1] feed B (empty when not configured)
		uint16_t Ports[2] = {0, 0};
		std::string InterfaceIps[2];                // the interface each side is joined on
		int32_t Side = 0;                           // the side joined now, or to join next
		std::chrono::steady_clock::time_point QuietSince;   // when the joined side last delivered (or was joined)
	};

	// One running market-data channel: its venue feeds, the books they build, and the single producer,
	// single consumer queues handing work to the thread that drives it. A segment publishes on one or
	// more of these and each gets its own thread, so a quiet channel never holds up a busy one.
	struct MarketDataChannel
	{
		int32_t ChannelId = 0;
		int32_t MarketDataCore = 0;
		Mdp3::FeedArbitrator<MdReceiver> IncrementalDataReceiver;   // the arbitrated incremental pair (B when configured)
		RecoveryFeed SnapshotFeed;            // the venue's 10-level books, while any is stale
		RecoveryFeed OrderBookSnapshotFeed;   // every resting order, while an instrument building its book from them awaits its photo
		bool BuildsFromOrders = false;        // its segment's settings say so: its books are built from its orders once they agree with the venue's
		Mdp3::BookBuilder Books;
		Mdp3::OrderBuiltBooks OrderBuiltBooks;   // between the books and the server: the venue's book, or once agreeing the one built from the orders

		// What the admin thread hands over to subscribe: the instrument id, plus the venue's book depth,
		// which lives in the security definition rather than the catalog header the market-data thread
		// reads the rest from — SecurityID, tick, display factor.
		// How many queued packets one pass folds into a single publish: the adapter's own receive ring depth, so a full ring is one batch.
		static constexpr int32_t MaxPacketsPerBatch = 64;

		// What the latency series takes of the parse path: one packet in LatencySampleEvery for the body of the distribution, and every packet slower than the outlier bound for its tail, whole. A point per packet made thirteen gigabytes a day; this makes some fifteen megabytes, and the tail is complete rather than sampled: a slow packet is the one worth seeing.
		static constexpr uint64_t LatencySampleEvery = 1024;   // a power of two: the packet count is masked
		static constexpr int64_t LatencyOutlierMicros = 3;     // just above the slowest one packet in ten thousand measured in production (the median parses in 1.4 microseconds)
		uint64_t PacketsReceived = 0;                          // incremental packets taken from the feed, counted for the sample
		LatencySeries Latency{};                               // this channel's thread's latency series: the parse alone

		struct Subscription
		{
			int32_t InstrumentId = 0;
			int32_t MarketDepth = 10;
		};
		Tools::ObjectQueue<Subscription> Subscriptions{256};

		// Queue-tracking lifecycle commands from the execution thread, same shape of handoff.
		Tools::ObjectQueue<Mdp3::QueueTracker::Command> QueueCommands{4096};   // a mass cancel can settle every working order of the channel in one pass: a disarm must never be lost
	};

	// One running market segment: one order-entry gateway, and every market-data channel its products
	// publish on. The gateway is one per segment because that is what CME serves; the channels are a
	// list because CME splits a segment's products across several — segment 68 across 318 and 342.
	struct MarketSegment
	{
		Server::MarketSegmentAllocation MarketSegmentAllocation;
		Server::SegmentCores Cores;   // where its threads pin, from its core group
		std::unique_ptr<ILink3::BasicMarketSegmentGateway<Connection>> MarketSegmentGateway;
		std::vector<std::unique_ptr<MarketDataChannel>> MarketDataChannels;
		LatencySeries Latency{};      // its execution thread's latency series: the order path's

		bool SessionWasOpen = false;   // the session's state at the last poll: a drop or a return is reported once, on the change
		std::atomic<std::shared_ptr<const Server::MarketSegmentSchedule>> Schedule;   // the segment's hours as filed: when there is a market, and so when a logon is worth making; swapped whole by the hourly reread, read by the execution thread
		bool DropAlerted = false;         // the drop was in live hours and alerted, so the return is alerted too
		bool DeadReported = false;        // the dead gap the segment is in has been printed once
		bool HoldReported = false;        // the gateway's hold (port closed, identity refused) has been alerted once
		Tools::Timestamp StaleReportedFrom;   // the schedule's running out alerted, for the hours that ran out then: a reread that reaches further alerts afresh when it too runs out
		Tools::Timestamp ReconcileDueAt;  // when this binding's working-order status request goes out (zero: none due); after a fresh registration it waits for CME to spread it across its gateways
		uint32_t ReconcileRefusals = 0;   // refusals for an unknown party id this binding: the first is the registration still spreading, the second has it registered afresh, the third is raised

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
	std::atomic<bool> _isStopped{false};   // Stop runs once
	std::atomic<uint64_t> _partyDetailsListId{0};   // the registered party id every segment's orders reference; written under the registration lock, read by every execution thread
	ILink3::PartyRegistrationStore _partyRegistrationStore;   // the week's registration on disk, so a restart needs no service gateway
	std::mutex _registrationLock;                   // the segments' threads all come back after the same reset; one of them registers
	ILink3::CmeLogger* _serviceGatewayLogger = nullptr;   // the service gateway's log, made once: the manager refuses a second logger for one directory
	Tools::Timestamp _week = CmeWeekOpen();
	Tools::Timestamp _frontMonthsPulledFor;         // the business-date turn the staged front months are for; the refresher pulls once per turn

public:
	BasicCmeServer(std::unique_ptr<Provider::Server> server, const CmeServerConfig& config, const MarketSegmentAllocations& marketSegmentAllocations, const ILink3::ILink3Config& ilink3Config, const SecDef::SecDefFile& secDefFile, const Mdp3::MDP3Configs& channels)
		: _cmeServerConfig(config), _marketSegmentsAllocations(marketSegmentAllocations), _ilink3Config(ilink3Config), _secdefFile(secDefFile), _mdp3Configs(channels), _server(std::move(server))
	{
		// Step 1: The per-instrument lookups are keyed by allocated instrument id, so they are as wide as the hub's
		// allocation space — not its instrument capacity, which counts the catalog headers behind it.
		const size_t instrumentsAllocatedCapacity = static_cast<size_t>(_server->Context().ServerHeader().GetReadonlyRef().InstrumentIds.Length());
		_instrumentRouters.resize(instrumentsAllocatedCapacity);
		_marketDataChannelByInstrument.assign(instrumentsAllocatedCapacity, nullptr);

		// Step 2: Each segment's cores from the core group the hub loaded at its id, checked together before any thread exists.
		std::vector<SegmentCores> segmentCores;
		for (const MarketSegmentAllocation& marketSegmentAllocation : _marketSegmentsAllocations.Segments)
			segmentCores.push_back(SegmentCores::From(marketSegmentAllocation, _server->Context().GetCoreGroup(marketSegmentAllocation.CoreGroupId).GetReadonlyRef()));
		SegmentCores::Validate(_marketSegmentsAllocations.Segments, segmentCores);

		// Step 3: One bundle per configured segment: the order gateway and its message log, and one market-data channel — receiver, books, thread — per channel its products publish on.
		for (size_t segmentIndex = 0; segmentIndex < _marketSegmentsAllocations.Segments.size(); ++segmentIndex)
		{
			const MarketSegmentAllocation& marketSegmentAllocation = _marketSegmentsAllocations.Segments[segmentIndex];
			std::unique_ptr<MarketSegment> marketSegment = std::make_unique<MarketSegment>();
			marketSegment->MarketSegmentAllocation = marketSegmentAllocation;
			marketSegment->Cores = segmentCores[segmentIndex];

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

			for (size_t channelIndex = 0; channelIndex < marketSegmentAllocation.Channels.size(); ++channelIndex)
			{
				std::unique_ptr<MarketDataChannel> marketDataChannel = std::make_unique<MarketDataChannel>();
				marketDataChannel->ChannelId = marketSegmentAllocation.Channels[channelIndex].ChannelId;
				marketDataChannel->MarketDataCore = marketSegment->Cores.MarketDataCores[channelIndex];
				marketDataChannel->BuildsFromOrders = marketSegmentAllocation.Channels[channelIndex].BuildsFromOrders;

				// The books, trades and generic ticks (statuses, price limits) reach the server through the order-built books, which pass the venue's book through until the one built from the orders
				// agrees with it, and show crossed orders only after an auction or a halt went out; the builder and the queue tracker read the venue's book back from there
				// (written by this market-data thread, so consistent).
				marketDataChannel->OrderBuiltBooks.Publish = [this](Data::MarketByPrice& marketByPrice, std::span<uint8_t> span)
				{
					_server->OnMarketByPrice(marketByPrice, span);
				};
				marketDataChannel->OrderBuiltBooks.PublishTrade = [this](const Data::Trade& trade, std::span<const uint8_t> src)
				{
					_server->OnTrade(trade, src);
				};
				marketDataChannel->OrderBuiltBooks.PublishGenericTick = [this](const Data::Tick& tick)
				{
					_server->OnGenericTick(tick);
				};
				marketDataChannel->OrderBuiltBooks.ReadPublishedBook = [this](int32_t instrumentId) -> const Data::MarketByPrice64&
				{
					return _server->Context().GetMarketByPrice64(instrumentId).GetReadonlyRef();
				};
				marketDataChannel->OrderBuiltBooks.Attach(marketDataChannel->Books);

				// The queue tracker publishes into the server-owned order state.
				marketDataChannel->Books.Queue.OnQuantityAhead = [this](uint64_t clientOrderId, int32_t quantityAhead, int32_t quantityBehind)
				{
					_server->OnQuantityAhead(clientOrderId, quantityAhead, quantityBehind);
				};

				marketSegment->MarketDataChannels.push_back(std::move(marketDataChannel));
			}

			_marketSegments.push_back(std::move(marketSegment));
		}

		// Step 3b: Each served segment's hours, as CalendarDownloader filed them. A segment with none cannot be served: nothing would say when its gateway has a market.
		const Tools::Timestamp now = Tools::Timestamp::UtcNow();
		for (std::unique_ptr<MarketSegment>& marketSegment : _marketSegments)
		{
			marketSegment->Schedule.store(std::make_shared<const Server::MarketSegmentSchedule>(Server::MarketSegmentSchedule::Load(_cmeServerConfig.GetSessionEventDirectoryPath(), marketSegment->MarketSegmentAllocation.MarketSegmentId, now)));
			std::cout << "CmeServer: " << NameOf(*marketSegment) << " hours filed to " << Server::ToChicagoText(marketSegment->Schedule.load()->Horizon) << ".\n";
		}

		// Step 3c: The gateways this server connects to — its segments and the service gateway — must speak the schema our structs were generated from; CME publishes each gateway's version with its addresses, so a schema roll is refused here, by version, rather than met as rejected messages.
		std::vector<int32_t> connectedSegmentIds;
		for (const std::unique_ptr<MarketSegment>& marketSegment : _marketSegments)
			connectedSegmentIds.push_back(marketSegment->MarketSegmentAllocation.MarketSegmentId);
		if (_ilink3Config.ServiceGatewayMarketSegmentID != 0)
			connectedSegmentIds.push_back(_ilink3Config.ServiceGatewayMarketSegmentID);
		for (const int32_t marketSegmentId : connectedSegmentIds)
		{
			const ILink3::MarketSegment* marketSegment = _ilink3Config.TryGetMarketSegment(marketSegmentId);
			if (marketSegment == nullptr)
				throw std::runtime_error("CmeServer: segment " + std::to_string(marketSegmentId) + " is not in CME's gateway configuration");
			if (!marketSegment->Speaks(ILink3::SchemaVersion))
				throw std::runtime_error("CmeServer: segment " + std::to_string(marketSegmentId) + "'s gateway does not speak iLink schema version " + std::to_string(ILink3::SchemaVersion) + ", the one these structs were generated from (CME lists its versions in MSGW.json); regenerate the schema (Schema/regen.sh) and rebuild");
		}

		// Step 4: Commit the whole instrument universe to the catalog, each header stamped with its segment's core group.
		WriteInstrumentHeaders();

		// Step 5: The hub's order lifecycle drives everything downstream: a target routes to its instrument's router (pre-arming the queue tracker), every state publish converges the tracker to the authoritative order, and a reject rolls back what the refused request changed before flowing on to the owner's alerts.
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

		// Every position this server holds that is not flat, loaded before any client can connect, so a workspace always sees what it can trade out.
		// A position file naming an instrument this week's catalog no longer lists (an expired contract) is reported, not fatal: the rest are loaded first.
		try
		{
			_server->LoadPositions();
		}
		catch (const std::exception& error)
		{
			std::cout << "CmeServer: positions loaded, but " << error.what() << "\n";
		}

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
				std::cout << "CmeServer: segment " << marketSegment->MarketSegmentAllocation.MarketSegmentId << " is down; check with FirmSoft that its orders were cancelled on disconnect.\n";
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
		// Step 0: Under kernel bypass the adapter's clock stamps every packet in and out as its wire time, so each bypass port's hardware clock must agree with the system clock before anything is published or sent: a port whose clock cannot be read or is off refuses the start. Keyed on the settings that chose the transports, so the check can never compile away.
		if (_cmeServerConfig.MarketDataTransport == "EfVi")
		{
			ILink3::AdapterClock::RequireSynchronized(ILink3::AdapterClock::InterfaceByAddress(_cmeServerConfig.MarketDataInterfaceIp));
			if (!_cmeServerConfig.MarketDataInterfaceIpB.empty())
				ILink3::AdapterClock::RequireSynchronized(ILink3::AdapterClock::InterfaceByAddress(_cmeServerConfig.MarketDataInterfaceIpB));
		}
		if (_cmeServerConfig.ILink3Transport == "TcpDirect")
		{
			// Only the gateways this server connects to — its segments and the service gateway it registers on: a configured segment it does not serve may route over a port that is no bypass port at all.
			std::vector<int32_t> connectedSegmentIds;
			for (const std::unique_ptr<MarketSegment>& marketSegment : _marketSegments)
				connectedSegmentIds.push_back(marketSegment->MarketSegmentAllocation.MarketSegmentId);
			if (_ilink3Config.ServiceGatewayMarketSegmentID != 0)
				connectedSegmentIds.push_back(_ilink3Config.ServiceGatewayMarketSegmentID);
			for (const int32_t marketSegmentId : connectedSegmentIds)
			{
				const ILink3::MarketSegment* marketSegmentConfig = _ilink3Config.TryGetMarketSegment(marketSegmentId);
				if (marketSegmentConfig == nullptr)
					continue;
				ILink3::AdapterClock::RequireSynchronized(ILink3::AdapterClock::InterfaceRouting(marketSegmentConfig->PrimaryIPAddress, _ilink3Config.Port));
				if (!marketSegmentConfig->SecondaryIPAddress.empty())
					ILink3::AdapterClock::RequireSynchronized(ILink3::AdapterClock::InterfaceRouting(marketSegmentConfig->SecondaryIPAddress, _ilink3Config.Port));
			}
		}

		// Step 1: Start the message-log drain.
		_cmeLoggerManager.Start();

		// Step 2: This week's party registration, if one is on disk and still honoured: every order references its id. None yet means the first binding registers; the service gateway is not needed to start, and it is down whenever the markets are.
		LoadStoredPartyRegistration();

		// Step 3: Open every segment's feeds — bind the order gateway if its schedule says there is a market now (otherwise the execution thread binds at the next live span; a gateway CME refuses right now is left to the same paced policy, and must not silence the other segments) and join each channel's market data. Only the venue side is forgiven here; a broken local configuration below still refuses to start.
		for (std::unique_ptr<MarketSegment>& marketSegment : _marketSegments)
		{
			TryCatch([&]()
			{
				TryOpenSession(*marketSegment, Tools::Timestamp::UtcNow());
			});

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
				if (!ResolveRecoveryFeed(marketDataChannel->SnapshotFeed, *channelConfig, "S", "snapshot", "recovering books"))
					throw std::runtime_error("CmeServer: channel " + std::to_string(marketDataChannel->ChannelId) + " has no snapshot feed");
				if (marketDataChannel->BuildsFromOrders && !ResolveRecoveryFeed(marketDataChannel->OrderBookSnapshotFeed, *channelConfig, "SMBO", "order-book snapshot", "seeding instruments' orders"))
					throw std::runtime_error("CmeServer: channel " + std::to_string(marketDataChannel->ChannelId) + " is set to build its books from orders but has no order-book snapshot feed");

				std::cout << "CmeServer:   channel " << marketDataChannel->ChannelId << " (" << channelConfig->Label << ") joined " << feed->Id
				          << " (" << feed->Ip << ":" << feed->Port << ") on core " << marketDataChannel->MarketDataCore << (marketDataChannel->BuildsFromOrders ? "; books built from orders" : "") << "\n";
			}
		}

		// Step 3b: Every pinned thread's latency series, before the threads that write them.
		CreateLatencySeries();

		// Step 4: The admin thread services feeds and allocations on the background cores.
		_isRunning = true;
		_threads.push_back(Tools::LowLatency::StartBackgroundThread("Admin", [this]()
		{
			RunAdmin();
		}));
		_threads.push_back(Tools::LowLatency::StartBackgroundThread("FrontMonths", [this]()
		{
			RunFrontMonths();
		}));
		_threads.push_back(Tools::LowLatency::StartBackgroundThread("Schedule", [this]()
		{
			RunSchedule();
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
					const std::string threadName = "MD_" + std::to_string(marketDataChannel->ChannelId) + "_" + std::to_string(marketDataChannel->MarketDataCore);
					SetCurrentThreadName(threadName);
					if (!Tools::LowLatency::PinCurrentThreadToCore(marketDataChannel->MarketDataCore))
						AlertNotPinned(threadName, marketDataChannel->MarketDataCore);
					t_latencySeries = &marketDataChannel->Latency;
					RunMarketData(*marketDataChannel);
				});
			}
			_threads.emplace_back([this, marketSegment]()
			{
				const std::string threadName = marketSegment->MarketSegmentAllocation.Name + "_Exec_" + std::to_string(marketSegment->Cores.ExecutionCore);
				SetCurrentThreadName(threadName);
				if (!Tools::LowLatency::PinCurrentThreadToCore(marketSegment->Cores.ExecutionCore))
					AlertNotPinned(threadName, marketSegment->Cores.ExecutionCore);
				t_latencySeries = &marketSegment->Latency;
				RunExecution(*marketSegment);
			});
		}
	}

	// One series per latency point per thread that measures it, logged by the logging server like any other: a ring takes one writer, so each pinned thread owns its own, named after its core group. A record lands as a point at the moment it was measured, in microseconds; a thread with no series of its own (the one that stops the server) records nothing.
	void CreateLatencySeries()
	{
		// Step 1: The order path's points on each segment's execution thread; the parse on each channel's market-data thread, which adds the channel since a core group may run two.
		for (std::unique_ptr<MarketSegment>& marketSegment : _marketSegments)
		{
			const std::string& coreGroupName = marketSegment->MarketSegmentAllocation.Name;
			for (const ILink3::LatencyName latencyName : magic_enum::enum_values<ILink3::LatencyName>())
				if (latencyName != ILink3::LatencyName::ParseMarketData)
					marketSegment->Latency[static_cast<size_t>(latencyName)] = &_server->NewSeries<Data::Point>("Latency " + std::string(magic_enum::enum_name(latencyName)) + " " + coreGroupName);
			for (std::unique_ptr<MarketDataChannel>& marketDataChannel : marketSegment->MarketDataChannels)
				marketDataChannel->Latency[static_cast<size_t>(ILink3::LatencyName::ParseMarketData)] = &_server->NewSeries<Data::Point>("Latency " + std::string(magic_enum::enum_name(ILink3::LatencyName::ParseMarketData)) + " " + coreGroupName + " " + std::to_string(marketDataChannel->ChannelId));
		}

		// Step 2: Each record goes to the recording thread's own series for its point.
		Tools::Latency::OnFlush = [](std::span<const Tools::LatencyRecord> records)
		{
			if (t_latencySeries == nullptr)
				return;
			const Tools::Timestamp now = Tools::Timestamp::UtcNow();
			const int64_t nowTicks = Tools::Latency::GetTimestamp();
			for (const Tools::LatencyRecord& record : records)
			{
				const size_t index = static_cast<size_t>(record.CallId);
				if (record.CallId < 0 || index >= t_latencySeries->size() || (*t_latencySeries)[index] == nullptr)
					continue;
				const Tools::Timestamp startTimestamp = now.AddNanoseconds(-static_cast<int64_t>(static_cast<double>(nowTicks - record.StartTicks) * Tools::Latency::NanosPerTick));
				(*t_latencySeries)[index]->Append(Data::Point(startTimestamp, record.ExclusiveDuration().GetTotalMicroseconds()));
			}
		};
	}

	// Stop the threads, pull every working order and confirm it, close every session in pairs, then close the feeds and the seam. Runs once: the exit action stops the server, and its destructor would otherwise repeat every step.
	void Stop() override
	{
		if (_isStopped.exchange(true))
			return;

		// Step 1: Stop the service threads first, so from here this thread alone drives every gateway — nothing races the requests below.
		_isRunning = false;
		for (std::thread& thread : _threads)
			if (thread.joinable())
				thread.join();
		_threads.clear();

		// Step 2: Pull every working order on every segment, and wait for each segment's confirmation.
		CancelAllOrders();
		AwaitCancelAllConfirmations();

		// Step 3: Close every open session in pairs — ours, then CME's Terminate (the gateway waits for it, bounded) — copy its page to disk (this runs from the exit action, the last code before the process exits: no destructor follows), and leave the market-data feeds.
		for (std::unique_ptr<MarketSegment>& marketSegment : _marketSegments)
		{
			marketSegment->MarketSegmentGateway->Disconnect("shutdown", ShutdownReplyTimeout);
			marketSegment->MarketSegmentGateway->MirrorSession();
			for (std::unique_ptr<MarketDataChannel>& marketDataChannel : marketSegment->MarketDataChannels)
			{
				marketDataChannel->IncrementalDataReceiver.Close();
				marketDataChannel->SnapshotFeed.Receiver.Close();
				marketDataChannel->OrderBookSnapshotFeed.Receiver.Close();
			}
		}
		_server->Dispose();   // stops the seam, then posts every product group's message-efficiency count on the audit link for the next start to carry on from
		_cmeLoggerManager.Stop();
	}

private:
	// How long a shutdown waits for each of CME's replies: a segment's cancel-everything report, then its Terminate.
	static constexpr std::chrono::milliseconds ShutdownReplyTimeout{2000};
	// How long a joined snapshot side may stay silent while books need it before the other side is tried: CME loops each channel's snapshots continuously, so a live side delivers well within this.
	static constexpr std::chrono::seconds SnapshotSilenceBeforeSwitch{3};

	// Poll every segment whose cancel-everything request is unanswered until its report (or refusal) arrives, its session drops, or the time runs out; each one left unconfirmed is named for a check in FirmSoft.
	void AwaitCancelAllConfirmations()
	{
		// Step 1: Poll the unanswered segments; the report handler prints what was cancelled and clears the request, and a refusal arrives as an exception naming it.
		const std::chrono::steady_clock::time_point deadline = std::chrono::steady_clock::now() + ShutdownReplyTimeout;
		bool isWaiting = true;
		while (isWaiting && std::chrono::steady_clock::now() < deadline)
		{
			isWaiting = false;
			for (std::unique_ptr<MarketSegment>& marketSegment : _marketSegments)
			{
				if (marketSegment->MassActionOrderRequestId == 0 || !marketSegment->MarketSegmentGateway->IsSessionOpen())
					continue;
				isWaiting = true;
				try
				{
					marketSegment->MarketSegmentGateway->Poll();
				}
				catch (const std::exception& error)
				{
					std::cout << error.what() << "\n";
					std::cout << "CmeServer: segment " << marketSegment->MarketSegmentAllocation.MarketSegmentId << ": check with FirmSoft that its orders were cancelled.\n";
					marketSegment->MassActionOrderRequestId = 0;
				}
			}
		}

		// Step 2: Whatever is still unanswered — no report in time, or the session dropped first — is not known to be cancelled.
		for (std::unique_ptr<MarketSegment>& marketSegment : _marketSegments)
			if (marketSegment->MassActionOrderRequestId != 0)
				std::cout << "CmeServer: segment " << marketSegment->MarketSegmentAllocation.MarketSegmentId << " did not confirm the cancel-everything request"
				          << (marketSegment->MarketSegmentGateway->IsSessionOpen() ? " within " + std::to_string(ShutdownReplyTimeout.count()) + " ms" : " before its session dropped")
				          << "; check with FirmSoft that its orders were cancelled.\n";
	}

	// ---- the party registration every segment's orders reference ----
	// How long a fresh registration takes to reach every gateway: a request 18 ms after the acknowledgment was refused as unknown, one a second after was served; the certification programs wait three.
	static constexpr int64_t PartyRegistrationSettleSeconds = 3;
	static constexpr int64_t FrontMonthsDownloadSeconds = 300;   // the front-month download's limit: four pages from CME's API take about thirty seconds
	static constexpr int64_t FrontMonthsRetrySeconds = 600;      // a failed download is retried this often until one succeeds

	// A hash of the parties as configured: a registration made for different parties is no use.
	uint64_t PartiesFingerprint() const { return std::hash<std::string>{}(Tools::Json::SerializeToLine(_ilink3Config.Parties)); }

	// At start-up: this week's registration for exactly these parties, if it is on disk, is reused without touching the service gateway (it is down whenever the weekday markets are, while crypto trades on). None, or unconfigured, leaves the id 0: unconfigured is the explicit on-demand choice, a testing mode, in which every order carries its own party definition.
	void LoadStoredPartyRegistration()
	{
		if (_ilink3Config.ServiceGatewayMarketSegmentID == 0)
		{
			std::cout << "CmeServer: no service gateway configured; trading on-demand (testing only).\n";
			return;
		}
		_partyRegistrationStore.Open(ILink3::SessionStore::GetDirectoryPath(_ilink3Config.Environment));
		if (_partyRegistrationStore.IsValid(PartiesFingerprint()))
		{
			_partyDetailsListId = _partyRegistrationStore.State().PartyDetailsListId;
			std::cout << "CmeServer: reusing this week's party registration " << _partyDetailsListId << " of " << Server::ToChicagoText(_partyRegistrationStore.RegisteredAt()) << ".\n";
		}
	}

	// Make sure the registration is one CME still honours: register afresh when there is none, or when the one held predates `deadBefore` — the moment a segment learned CME had forgotten its session (a reset wipes the registrations too), or the moment a reconcile was refused for an unknown party id. Serialised, and checked again under the lock: the segments' threads all come back after the same reset, and one registration serves them all. Returns when the registration in effect was made, so the caller can let it spread before referencing it. Anything that fails here propagates to the caller, who must not trade on it.
	Tools::Timestamp EnsurePartyRegistration(Tools::Timestamp deadBefore)
	{
		const int32_t serviceSegmentId = _ilink3Config.ServiceGatewayMarketSegmentID;
		if (serviceSegmentId == 0)
			return Tools::Timestamp{};
		std::lock_guard<std::mutex> lock(_registrationLock);
		if (_partyDetailsListId != 0 && _partyRegistrationStore.RegisteredAt() > deadBefore)
			return _partyRegistrationStore.RegisteredAt();

		// Open an ephemeral session on the configured order transport, like every segment's (no session directory — nothing recoverable flows, and a fresh id per registration keeps them collision-free), register, keep the acknowledged id for the week, and close.
		if (_serviceGatewayLogger == nullptr)
			_serviceGatewayLogger = &_cmeLoggerManager.NewLogger(_ilink3Config.Environment, serviceSegmentId);
		MarketSegmentGateway gateway(_ilink3Config, serviceSegmentId, _serviceGatewayLogger);
		gateway.Connect();
		if (!gateway.Logon())
			throw std::runtime_error("CmeServer: service-gateway logon failed; parties not registered");
		if (!gateway.RegisterPartyDetails())
			throw std::runtime_error("CmeServer: the service gateway refused the party registration");
		gateway.Disconnect();
		_partyRegistrationStore.Store(gateway.PartyDetailsListId(), PartiesFingerprint());
		_partyDetailsListId = gateway.PartyDetailsListId();
		std::cout << "CmeServer: parties registered afresh (id " << _partyDetailsListId << ").\n";
		return _partyRegistrationStore.RegisteredAt();
	}

	// Ask for the working orders once the registration they reference has had time to spread; the request itself goes out from the serving loop when due.
	void ScheduleReconcile(MarketSegment& marketSegment, Tools::Timestamp registeredAt)
	{
		const Tools::Timestamp now = Tools::Timestamp::UtcNow();
		const Tools::Timestamp settled = registeredAt + Tools::Duration::FromSeconds(PartyRegistrationSettleSeconds);
		marketSegment.ReconcileDueAt = settled > now ? settled : now;
	}

	// Commit every instrument in the security-definition file; those on a served segment carry its core group, the rest stay catalog-only until their segment is added, and catalog order defines the header ids. Then CME's front months, as staged.
	void WriteInstrumentHeaders()
	{
		// Step 1: Every header, with its core group; no future is a front month until CME's list says so.
		size_t unknownCurrencyCount = 0;
		for (const SecDef::SecDef& secDef : _secdefFile.Instruments())
		{
			// Served means both halves are here: a gateway on its segment and a receiver on the channel it publishes on. Core group 0 marks the rest as catalog only, so a strategy never allocates an instrument this server cannot trade.
			const MarketSegment* marketSegment = GetMarketSegment(secDef.MarketSegmentID);
			const bool isServed = marketSegment != nullptr && marketSegment->GetMarketDataChannel(secDef.Channel) != nullptr;
			Data::InstrumentHeader instrumentHeader = secDef.InstrumentHeader;
			instrumentHeader.State.CoreGroupId = isServed && secDef.IsCurrencyKnown ? static_cast<uint8_t>(marketSegment->MarketSegmentAllocation.CoreGroupId) : uint8_t(0);
			unknownCurrencyCount += isServed && !secDef.IsCurrencyKnown ? 1 : 0;   // a currency the library cannot value: catalog only, never priced in dollars
			if (instrumentHeader.Definition.InstrumentType == Data::InstrumentType::Future)
				instrumentHeader.AsFuture().IsFrontMonth = false;
			_server->OnInstrumentHeader(instrumentHeader);
		}
		std::cout << "CmeServer: committed " << _secdefFile.Instruments().size() << " instruments to the catalog; " << unknownCurrencyCount << " on served channels kept catalog-only, in a currency the library's Currency does not name.\n";

		// Step 2: The front months, and the turn they are for, so the refresher pulls only once CME has moved on.
		ApplyFrontMonths();
		const std::filesystem::path frontMonthsFilePath = _cmeServerConfig.GetFrontMonthsFilePath();
		if (std::filesystem::exists(frontMonthsFilePath))
			_frontMonthsPulledFor = CmeBusinessDateTurn(Tools::Timestamp::FromChrono(std::chrono::clock_cast<std::chrono::system_clock>(std::filesystem::last_write_time(frontMonthsFilePath))));
	}

	// Flag every catalog future CME names a front month in the staged file, straight into the shared headers every client reads. Flags are only ever added: a contract
	// wrongly scored as a back month undercounts our messaging against CME's benchmark, while one wrongly scored as a front month only overcounts, so a contract that
	// rolled off keeps its flag until the next restart rebuilds the catalog. One byte per header, stored with release order, so a reader never sees it torn.
	void ApplyFrontMonths()
	{
		// Step 1: CME's list as staged; an environment without API credentials has none.
		const std::filesystem::path frontMonthsFilePath = _cmeServerConfig.GetFrontMonthsFilePath();
		const FrontMonths frontMonths = FrontMonths::Load(frontMonthsFilePath);
		if (frontMonths.Futures.empty())
		{
			std::cout << "CmeServer: no front months staged (" << frontMonthsFilePath.string() << "); no future is flagged.\n";
			return;
		}

		// Step 2: Every catalog future it names, by its header id (the catalog's order is the security definitions').
		size_t added = 0, flagged = 0;
		const std::vector<SecDef::SecDef>& instruments = _secdefFile.Instruments();
		for (size_t instrumentHeaderId = 0; instrumentHeaderId < instruments.size(); ++instrumentHeaderId)
		{
			if (instruments[instrumentHeaderId].InstrumentHeader.Definition.InstrumentType != Data::InstrumentType::Future || !frontMonths.IsFrontMonth(instruments[instrumentHeaderId].SecurityID()))
				continue;
			Data::FutureHeader& futureHeader = _server->Context().GetInstrumentHeader(static_cast<int32_t>(instrumentHeaderId)).GetRef().AsFuture();
			if (!std::atomic_ref<bool>(futureHeader.IsFrontMonth).exchange(true, std::memory_order_release))
				++added;
			++flagged;
		}
		std::cout << "CmeServer: front months for CME business date " << frontMonths.ExchBusinessDate << ": " << flagged << " catalog futures, " << added << " newly flagged.\n";
	}

	// The front months' daily refresh, on its own background thread: once per CME business-date turn, run the download as a child process (bounded, and killed when the
	// server stops), then add what it names. A failed download leaves the flags as they are, alerts, and is retried a few minutes on.
	void RunFrontMonths()
	{
		Tools::Timestamp retryAt;
		while (_isRunning.load(std::memory_order_relaxed))
		{
			std::this_thread::sleep_for(std::chrono::seconds(1));
			const Tools::Timestamp now = Tools::Timestamp::UtcNow();
			const Tools::Timestamp turn = CmeBusinessDateTurn(now);
			if (turn <= _frontMonthsPulledFor || now < retryAt)
				continue;
			TryCatch([&]()
			{
				retryAt = now + Tools::Duration::FromSeconds(FrontMonthsRetrySeconds);
				if (!DownloadFrontMonths())
					return;
				_frontMonthsPulledFor = turn;
				ApplyFrontMonths();
			});
		}
	}

	// Run Scripts/reference-data.py for this environment as a child process and wait for it, at most FrontMonthsDownloadSeconds and never past the server's stop; throws unless it succeeded. False when the stop ended it: a stop is asked for, not a fault, and the next start pulls again.
	bool DownloadFrontMonths()
	{
		// Step 1: The child, with the server's own output.
		const std::string script = CmeServerConfig::GetReferenceDataScriptFilePath().string();
		const std::string environment(magic_enum::enum_name(_cmeServerConfig.Environment));
		const std::string output = _cmeServerConfig.GetFrontMonthsFilePath().string();
		char* const arguments[] = {const_cast<char*>(script.c_str()), const_cast<char*>(environment.c_str()), const_cast<char*>(output.c_str()), nullptr};
		pid_t child = 0;
		if (::posix_spawn(&child, script.c_str(), nullptr, nullptr, arguments, environ) != 0)
			throw std::runtime_error("CmeServer: cannot start " + std::filesystem::absolute(script).string() + " to refresh the front months");

		// Step 2: Wait, bounded; a stop or the time limit ends the child, and only the time limit is a fault.
		const Tools::Timestamp deadline = Tools::Timestamp::UtcNow() + Tools::Duration::FromSeconds(FrontMonthsDownloadSeconds);
		int status = 0;
		while (::waitpid(child, &status, WNOHANG) == 0)
		{
			const bool isStopping = !_isRunning.load(std::memory_order_relaxed);
			if (isStopping || Tools::Timestamp::UtcNow() > deadline)
			{
				::kill(child, SIGTERM);
				::waitpid(child, &status, 0);
				if (isStopping)
				{
					std::cout << "CmeServer: the front-month download was ended by the stop; the flags stay as they are.\n";
					return false;
				}
				throw std::runtime_error("CmeServer: the front-month download did not finish within " + std::to_string(FrontMonthsDownloadSeconds) + " s; the flags stay as they are");
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(200));
		}
		if (!WIFEXITED(status) || WEXITSTATUS(status) != 0)
			throw std::runtime_error("CmeServer: the front-month download failed (exit " + std::to_string(WIFEXITED(status) ? WEXITSTATUS(status) : -1) + "); the flags stay as they are, retried in " + std::to_string(FrontMonthsRetrySeconds / 60) + " minutes");
		return true;
	}

	// The segments' hours, reread hourly on their own background thread: CME posts the new week on Sunday mornings and may change hours mid-week. A segment whose reread fails keeps the hours it has, alerted.
	void RunSchedule()
	{
		Tools::Timestamp rereadAt = Tools::Timestamp::UtcNow() + Tools::Duration::FromHours(1);
		while (_isRunning.load(std::memory_order_relaxed))
		{
			std::this_thread::sleep_for(std::chrono::seconds(1));
			const Tools::Timestamp now = Tools::Timestamp::UtcNow();
			if (now < rereadAt)
				continue;
			rereadAt = now + Tools::Duration::FromHours(1);
			for (std::unique_ptr<MarketSegment>& marketSegment : _marketSegments)
				TryCatch([&]()
				{
					std::shared_ptr<const Server::MarketSegmentSchedule> schedule = std::make_shared<const Server::MarketSegmentSchedule>(Server::MarketSegmentSchedule::Load(_cmeServerConfig.GetSessionEventDirectoryPath(), marketSegment->MarketSegmentAllocation.MarketSegmentId, now));
					if (schedule->Horizon != marketSegment->Schedule.load()->Horizon)
						std::cout << "CmeServer: " << NameOf(*marketSegment) << " hours now filed to " << Server::ToChicagoText(schedule->Horizon) << ".\n";
					marketSegment->Schedule.store(std::move(schedule));
				});
		}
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
		std::unique_ptr<InstrumentRouter> instrumentRouter = std::make_unique<InstrumentRouter>(allocateInstrument.InstrumentId, secdef.SecurityID(), marketSegment->MarketSegmentGateway.get(), tickSize, secdef.DisplayFactor(), _ilink3Config.Parties.AlgoOperatorId, _ilink3Config.Parties.ManualOperatorId, _ilink3Config.Parties.Location);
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
		if (secdef.InstrumentHeader.Definition.InstrumentType == Data::InstrumentType::Spread)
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

		// Step 2: A new order's arrival can show on the feed before its acknowledgment names it, so the tracker starts collecting at the target price before the wire message goes out. A replace or reduce needs nothing here: the order's id is known, and the feed shows where it lands.
		if (orderTarget.OrderTargetAction == Execution::OrderTargetAction::Create)
		{
			Mdp3::QueueTracker::Command command{};
			command.Kind = Mdp3::QueueTracker::CommandKind::PreArm;
			command.IsBid = orderTarget.OrderProfile.Sign() >= 0 ? 1 : 0;
			command.SecurityID = _server->Context().GetInstrument(instrumentId).Header().Definition.ExchangeInstrumentId;
			command.InstrumentId = instrumentId;
			command.Ticks = orderTarget.OrderProfile.Ticks;
			command.Quantity = std::abs(orderTarget.OrderProfile.Quantity);
			command.ClientOrderId = orderTarget.OrderHeader.OrderId;
			PushQueueCommand(*_marketDataChannelByInstrument[static_cast<size_t>(instrumentId)], command);
		}

		// Step 3: The router builds and sends the wire message.
		instrumentRouter->OnOrderTarget(orderTarget);
	}

	// Converge an order's queue-tracker slot to its authoritative state: done frees the slot, a working order with its exchange identity arms at the acked price with the remaining size (Arm on a slot already there is a no-op, so every re-publish is safe).
	void OnOrderState(const Execution::OrderState& orderState)
	{
		const int32_t instrumentId = orderState.OrderHeader.OrderId.InstrumentId();
		MarketDataChannel* marketDataChannel = _marketDataChannelByInstrument[static_cast<size_t>(instrumentId)];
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
			command.ExchangeTime = static_cast<uint64_t>(orderState.OrderHeader.ExchangeTimestamp.NanosSinceEpoch);
			command.IsBid = orderState.OrderProfile.Sign() >= 0 ? 1 : 0;
			command.SecurityID = _server->Context().GetInstrument(instrumentId).Header().Definition.ExchangeInstrumentId;
			command.InstrumentId = instrumentId;
			command.Ticks = orderState.OrderProfile.Ticks;
			command.Quantity = std::abs(orderState.OrderProfile.Quantity - orderState.QuantityFilled);
			PushQueueCommand(*marketDataChannel, command);
		}
	}

	// A reject settles the queue tracker for the refused request — a refused create never rests (disarm), a refused replace leaves the order working at its acked price (re-arm it there: a slot that wandered re-seats), a refused reduce or cancel changed nothing — then flows on to the owner's alert wiring.
	void OnOrderRejected(const Execution::OrderRejected& orderRejected, const std::string& message)
	{
		const int32_t instrumentId = orderRejected.OrderHeader.OrderId.InstrumentId();
		MarketDataChannel* marketDataChannel = _marketDataChannelByInstrument[static_cast<size_t>(instrumentId)];
		if (marketDataChannel != nullptr)
		{
			if (orderRejected.OrderTargetAction == Execution::OrderTargetAction::Create)
			{
				Mdp3::QueueTracker::Command command{};
				command.ClientOrderId = orderRejected.OrderHeader.OrderId;
				command.Kind = Mdp3::QueueTracker::CommandKind::Disarm;
				PushQueueCommand(*marketDataChannel, command);
			}
			else if (orderRejected.OrderTargetAction == Execution::OrderTargetAction::Replace)
			{
				const Execution::OrderState acked = _server->Context().GetOrderState(Execution::OrderIdAllocator::GetGlobalIndex(orderRejected.OrderHeader.OrderId)).GetReadonlyRef();
				if (acked.OrderHeader.OrderId == orderRejected.OrderHeader.OrderId && acked.OrderStateStatus == Execution::OrderStateStatus::Active && acked.ExchangeOrderId != 0 && acked.OrderProfile.Quantity != 0)
					OnOrderState(acked);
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
					if (marketDataChannel.BuildsFromOrders)
						marketDataChannel.OrderBuiltBooks.Keep(subscription.InstrumentId);
					marketDataChannel.Books.Subscribe(header.Definition.ExchangeInstrumentId, subscription.InstrumentId, header.State.TickSize, header.Definition.DisplayFactor, subscription.MarketDepth, _secdefFile.Instruments()[static_cast<size_t>(header.State.InstrumentHeaderId)].SecurityGroup,
					                                  marketDataChannel.BuildsFromOrders ? Mdp3::BookSource::Orders : Mdp3::BookSource::PriceLevels);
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
					const Tools::Timestamp wire = marketDataChannel.IncrementalDataReceiver.LastNicTimestamp;   // the adapter's wire stamp under kernel bypass; our clock on a kernel socket
					const Tools::Timestamp arrived = wire.NanosSinceEpoch != 0 ? wire : Tools::Timestamp::UtcNow();
					marketDataChannel.Books.OnPacket(std::span<const uint8_t>(buffer.data(), static_cast<size_t>(n)), arrived);
					const Tools::Duration parsed = Tools::Timestamp::UtcNow() - arrived;   // wire to parsed; the batch's single publish follows (parsing alone on a kernel socket, where the arrival stamp is ours)
					if ((++marketDataChannel.PacketsReceived & (MarketDataChannel::LatencySampleEvery - 1)) == 0 || parsed > Tools::Duration::FromMicroseconds(MarketDataChannel::LatencyOutlierMicros))
						ILink3::RecordLatency(ILink3::LatencyName::ParseMarketData, parsed);
				}
				marketDataChannel.Books.EndBatch();
				marketDataChannel.OrderBuiltBooks.EndBatch(marketDataChannel.Books);

				// Step 3: The recovery feeds serve only recovery: the snapshot feed while a book is stale, the order-book snapshot feed while an instrument awaits its orders.
				ServeRecoveryFeed(marketDataChannel, marketDataChannel.SnapshotFeed, &Mdp3::BookBuilder::StaleCount, &Mdp3::BookBuilder::OnSnapshotPacket, buffer);
				if (marketDataChannel.BuildsFromOrders)
					ServeRecoveryFeed(marketDataChannel, marketDataChannel.OrderBookSnapshotFeed, &Mdp3::BookBuilder::UnseededCount, &Mdp3::BookBuilder::OnOrderBookSnapshotPacket, buffer);
			});
		}
	}

	// Resolve one recovery feed's sides from the channel's configuration: A on the A interface, B on the B interface when both are configured. False when the channel has no such feed.
	bool ResolveRecoveryFeed(RecoveryFeed& recoveryFeed, const Mdp3::MDP3ChannelConfig& channelConfig, const std::string& feedType, const std::string& name, const std::string& need) const
	{
		const Mdp3::MDP3Config* feedA = channelConfig.Get(feedType, "A");
		if (feedA == nullptr)
			return false;
		recoveryFeed.Name = name;
		recoveryFeed.Need = need;
		recoveryFeed.Ips[0] = feedA->Ip;
		recoveryFeed.Ports[0] = feedA->Port;
		recoveryFeed.InterfaceIps[0] = _cmeServerConfig.MarketDataInterfaceIp;
		const Mdp3::MDP3Config* feedB = channelConfig.Get(feedType, "B");
		if (!_cmeServerConfig.MarketDataInterfaceIpB.empty() && feedB != nullptr)
		{
			recoveryFeed.Ips[1] = feedB->Ip;
			recoveryFeed.Ports[1] = feedB->Port;
			recoveryFeed.InterfaceIps[1] = _cmeServerConfig.MarketDataInterfaceIpB;
		}
		return true;
	}

	// Serve one recovery feed: join it while the books await it (the count is the builder's own), drain it into the builder's consumer for that feed until nothing does, try the other
	// side when the joined one stays silent, and leave once nothing awaits it — a joined socket nobody reads fills its buffer and drops from then on, and the backlog is stale photos anyway.
	void ServeRecoveryFeed(MarketDataChannel& marketDataChannel, RecoveryFeed& recoveryFeed, int32_t (Mdp3::BookBuilder::*awaitingCount)() const, void (Mdp3::BookBuilder::*consume)(std::span<const uint8_t>, Tools::Timestamp), std::span<uint8_t> buffer)
	{
		// Step 1: Nothing awaits it: leave it if joined.
		Mdp3::BookBuilder& books = marketDataChannel.Books;
		if ((books.*awaitingCount)() == 0)
		{
			if (recoveryFeed.Receiver.IsOpen())
			{
				recoveryFeed.Receiver.Close();
				std::cout << "CmeServer: channel " << marketDataChannel.ChannelId << " left the " << recoveryFeed.Name << " feed (done " << recoveryFeed.Need << ").\n";
			}
			return;
		}

		// Step 2: Join the side due, and drain it while anything awaits it.
		const int32_t side = recoveryFeed.Side;
		if (!recoveryFeed.Receiver.IsOpen())
		{
			recoveryFeed.Receiver.Join(recoveryFeed.Ips[side], recoveryFeed.Ports[side], recoveryFeed.InterfaceIps[side]);
			recoveryFeed.QuietSince = std::chrono::steady_clock::now();
			std::cout << "CmeServer: channel " << marketDataChannel.ChannelId << " joined the " << recoveryFeed.Name << " feed " << (side == 0 ? 'A' : 'B') << " (" << recoveryFeed.Need << ": " << (books.*awaitingCount)() << ").\n";
		}
		while ((books.*awaitingCount)() > 0)
		{
			const ssize_t bytes = recoveryFeed.Receiver.Recv(buffer);
			if (bytes <= 0)
				break;
			recoveryFeed.QuietSince = std::chrono::steady_clock::now();
			const Tools::Timestamp arrived = recoveryFeed.Receiver.LastNicTimestamp;
			(books.*consume)(std::span<const uint8_t>(buffer.data(), static_cast<size_t>(bytes)), arrived.NanosSinceEpoch != 0 ? arrived : Tools::Timestamp::UtcNow());
		}

		// Step 3: A side that delivers nothing for a while is not carried on this line: try the other side (when configured).
		const int32_t otherSide = 1 - side;
		if ((books.*awaitingCount)() > 0 && !recoveryFeed.Ips[otherSide].empty() && std::chrono::steady_clock::now() - recoveryFeed.QuietSince > SnapshotSilenceBeforeSwitch)
		{
			recoveryFeed.Receiver.Close();
			recoveryFeed.Side = otherSide;
			std::cout << "CmeServer: channel " << marketDataChannel.ChannelId << " " << recoveryFeed.Name << " feed " << (side == 0 ? 'A' : 'B') << " silent for "
			          << std::chrono::duration_cast<std::chrono::seconds>(SnapshotSilenceBeforeSwitch).count() << "s; switching to feed " << (otherSide == 0 ? 'A' : 'B') << ".\n";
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
				const Tools::Timestamp now = Tools::Timestamp::UtcNow();
				const bool sessionOpen = marketSegment.MarketSegmentGateway->IsSessionOpen();
				// The reconcile this binding owes, once its registration has spread.
				if (sessionOpen && marketSegment.ReconcileDueAt.NanosSinceEpoch != 0 && now >= marketSegment.ReconcileDueAt)
				{
					marketSegment.ReconcileDueAt = Tools::Timestamp{};
					RequestWorkingOrders(marketSegment);
				}
				// A drop is reported once, when it happens — by what the schedule says of the moment — and the session is brought back on the policy's pace, only while there is a market.
				if (marketSegment.SessionWasOpen && !sessionOpen)
					OnSessionDropped(marketSegment, now);
				marketSegment.SessionWasOpen = sessionOpen;
				if (marketSegment.MarketSegmentGateway->State() == ILink3::SessionState::Disconnected)
					TryOpenSession(marketSegment, now);
			});
		}
	}

	// A segment's name and id for messages.
	static std::string NameOf(const MarketSegment& marketSegment) { return marketSegment.MarketSegmentAllocation.Name + " (segment " + std::to_string(marketSegment.MarketSegmentAllocation.MarketSegmentId) + ")"; }

	// Is there a market on the segment now, by its filed hours? Past its last event the segment is closed until the next week's pre-open (no logons over the weekend);
	// from then the files say nothing: alerted once, and treated as live rather than leaving the segment dark while CalendarDownloader is behind.
	bool IsLive(MarketSegment& marketSegment, Tools::Timestamp now)
	{
		const std::shared_ptr<const Server::MarketSegmentSchedule> schedule = marketSegment.Schedule.load();
		if (schedule->IsLive(now))
			return true;
		if (now >= schedule->StaleFrom)
		{
			if (marketSegment.StaleReportedFrom != schedule->StaleFrom)
				Alert("CmeServer: " + NameOf(marketSegment) + ": its filed hours ran out at " + Server::ToChicagoText(schedule->StaleFrom) + "; is CalendarDownloader filing " + _cmeServerConfig.GetSessionEventDirectoryPath().string() + "? Treating the segment as live meanwhile");
			marketSegment.StaleReportedFrom = schedule->StaleFrom;
			return true;
		}
		return false;
	}

	// The session has gone. In the schedule's dead time that is the exchange closing the market: expected, printed, and the next live span binds again. In live hours it is an outage: alerted, and the policy brings the session back on its pace.
	void OnSessionDropped(MarketSegment& marketSegment, Tools::Timestamp now)
	{
		// A reconcile the drop interrupted is not an error: the next binding reconciles afresh, so the request is retired rather than left to time out.
		marketSegment.ReconcileDueAt = Tools::Timestamp{};
		marketSegment.MassStatusReqId = 0;
		if (IsLive(marketSegment, now))
		{
			marketSegment.DropAlerted = true;
			Alert("CmeServer: " + NameOf(marketSegment) + " session dropped in live hours; binding again on the policy's pace (orders routed meanwhile are rejected straight back)");
			return;
		}
		marketSegment.DropAlerted = false;
		const Tools::Timestamp nextLive = marketSegment.Schedule.load()->NextLiveStart(now);
		std::cout << "CmeServer: " << NameOf(marketSegment) << " session ended with its market; the next market opens " << (nextLive.NanosSinceEpoch != 0 ? Server::ToChicagoText(nextLive) : std::string("when the next week is filed")) << ".\n";
	}

	// One pass for a segment without a session: no attempt in the schedule's dead time or on the gateway's hold (each reported once); otherwise the gateway's own paced attempt, and on a binding the registration a reset may require, then the working-order reconcile. True when the session is open at the end.
	bool TryOpenSession(MarketSegment& marketSegment, Tools::Timestamp now)
	{
		// Step 1: Dead time: nothing to bind for. Printed once per gap.
		if (!IsLive(marketSegment, now))
		{
			if (!marketSegment.DeadReported)
			{
				const Tools::Timestamp nextLive = marketSegment.Schedule.load()->NextLiveStart(now);
				std::cout << "CmeServer: " << NameOf(marketSegment) << " has no market until " << (nextLive.NanosSinceEpoch != 0 ? Server::ToChicagoText(nextLive) : std::string("the next week is filed")) << "; no logon until then.\n";
			}
			marketSegment.DeadReported = true;
			return false;
		}
		marketSegment.DeadReported = false;

		// Step 2: A hold ends attempts; it is alerted once, since only an operator resolves it.
		if (marketSegment.MarketSegmentGateway->Hold() != ILink3::BindingHold::None)
		{
			if (!marketSegment.HoldReported)
				Alert("CmeServer: " + NameOf(marketSegment) + (marketSegment.MarketSegmentGateway->Hold() == ILink3::BindingHold::PortClosed ? ": CME closed the port (" : ": CME refused our identity or settings (") + marketSegment.MarketSegmentGateway->HoldReason()
					+ (marketSegment.MarketSegmentGateway->Hold() == ILink3::BindingHold::PortClosed ? "); no further attempts until the Global Command Center reopens it and the server is restarted" : "); no further attempts until the configuration is fixed and the server is restarted"));
			marketSegment.HoldReported = true;
			return false;
		}

		// Step 3: The gateway's one paced attempt. The schedule says there is a market, so an attempt that fails is an outage of its own: every one is alerted, with why and when the next comes.
		const uint32_t attemptsBefore = marketSegment.MarketSegmentGateway->AttemptCount();
		if (!marketSegment.MarketSegmentGateway->MaybeReconnect(_partyDetailsListId, now))
		{
			if (marketSegment.MarketSegmentGateway->AttemptCount() != attemptsBefore)
			{
				marketSegment.DropAlerted = true;
				Alert("CmeServer: " + NameOf(marketSegment) + " binding attempt " + std::to_string(marketSegment.MarketSegmentGateway->AttemptCount()) + " failed in live hours: " + marketSegment.MarketSegmentGateway->LastAttemptFailure() + "; next attempt " + Server::ToChicagoText(marketSegment.MarketSegmentGateway->NextAttemptAt()));
			}
			return false;
		}

		// Step 4: Bound. A registration CME has wiped since it was made (the reset that forgot the session wiped it too) is renewed before anything references it; a registration that fails leaves the session unusable, so it is closed and the next attempt starts over.
		Tools::Timestamp registeredAt;
		try
		{
			registeredAt = EnsurePartyRegistration(marketSegment.MarketSegmentGateway->LastResetAt());
		}
		catch (const std::exception& error)
		{
			marketSegment.MarketSegmentGateway->Disconnect("party registration failed");
			throw std::runtime_error("CmeServer: " + NameOf(marketSegment) + " bound, but the party registration failed (" + error.what() + "); session closed, binding again on the policy's pace");
		}
		marketSegment.MarketSegmentGateway->SetPartyDetailsListId(_partyDetailsListId);
		marketSegment.SessionWasOpen = true;
		marketSegment.ReconcileRefusals = 0;
		const std::string up = "CmeServer: " + NameOf(marketSegment) + " up — gateway session open on the " + (marketSegment.MarketSegmentGateway->CurrentAddress() == ILink3::GatewayAddress::Backup ? "backup" : "primary") + " address, core group " + std::to_string(marketSegment.MarketSegmentAllocation.CoreGroupId) + "; reconciling its working orders with CME";
		if (marketSegment.DropAlerted)
			Alert(up);
		else
			std::cout << up << "\n";
		marketSegment.DropAlerted = false;
		ScheduleReconcile(marketSegment, registeredAt);
		return true;
	}

	// Ask CME for every order this session still has working. Cancel-on-disconnect settles the orders the exchange knew about, but a request whose send died in flight left no trace on either side — the exchange never saw it, so it cancels nothing and reports nothing, and our state would call it Active forever. Only the exchange's own list separates those from live orders, so the reconcile waits for it (see OnOrderStatus) rather than inferring from silence.
	void RequestWorkingOrders(MarketSegment& marketSegment)
	{
		marketSegment.WorkingClientOrderIds.clear();
		const Tools::Timestamp now = Tools::Timestamp::UtcNow();
		marketSegment.MassStatusReqId = static_cast<uint64_t>(now.NanosSinceEpoch);   // unique per request; CME echoes it on every report
		marketSegment.MassStatusDeadline = now + Tools::Duration::FromSeconds(int64_t{5});
		if (!marketSegment.MarketSegmentGateway->SendOrder(ILink3::NewOrderMassStatusRequest(marketSegment.MassStatusReqId, marketSegment.MarketSegmentAllocation.MarketSegmentId, _ilink3Config.Parties.AlgoOperatorId, _ilink3Config.Parties.Location)))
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

	// CME refused the request. "Order status not found" is a real answer — nothing is working — so the reconcile settles on the empty list. An unknown party id means CME wiped the registration since it was made: register afresh and ask again, once per binding. "Not supported on backup instance" means this binding is on a backup instance, where no business message is served: leave it for the other address. Anything else leaves us blind, and every order stands until an operator says otherwise.
	void OnWorkingOrdersUnavailable(MarketSegment& marketSegment, const ILink3::BusinessReject& report)
	{
		if (report.BusinessRejectReason == 116)
		{
			ReconcileWorkingOrders(marketSegment);
			return;
		}
		if (report.BusinessRejectReason == 1 && report.RefTagID == 1505 && marketSegment.ReconcileRefusals < 2)
		{
			marketSegment.MassStatusReqId = 0;
			if (++marketSegment.ReconcileRefusals == 1)
			{
				std::cout << "CmeServer: " << NameOf(marketSegment) << ": CME does not know party registration " << report.PartyDetailsListReqID << " yet; asking again once it has spread.\n";
				ScheduleReconcile(marketSegment, Tools::Timestamp::UtcNow());
				return;
			}
			std::cout << "CmeServer: " << NameOf(marketSegment) << ": CME no longer knows party registration " << report.PartyDetailsListReqID << "; registering afresh and asking again.\n";
			const Tools::Timestamp registeredAt = EnsurePartyRegistration(Tools::Timestamp::UtcNow());
			marketSegment.MarketSegmentGateway->SetPartyDetailsListId(_partyDetailsListId);
			ScheduleReconcile(marketSegment, registeredAt);
			return;
		}
		if (report.BusinessRejectReason == 131)
		{
			marketSegment.MassStatusReqId = 0;
			marketSegment.MarketSegmentGateway->AbandonBackupInstance();
			throw std::runtime_error("CmeServer: " + NameOf(marketSegment) + " was bound to a backup instance (business reject 131); left it for the other address");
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
	void OnMassActionReport(MarketSegment& marketSegment, const ILink3::OrderMassActionReport& report, Tools::Timestamp nicTimestamp)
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
			instrumentRouter->OnOrderMassCancelled(clientOrderId, exchangeTimestamp, nicTimestamp);
			++cancelled;
		}
		std::cout << "CmeServer: segment " << marketSegment.MarketSegmentAllocation.MarketSegmentId << " cancelled " << cancelled
		          << " of " << report.TotalAffectedOrders << " working orders.\n";
	}

	// Fail every order this segment believes is working that CME did not name: it does not exist at the exchange, so the strategy must stop counting on it (the reject also frees its queue-tracker slot). Absence here is the exchange's own answer, so this cannot condemn a live order. Every order CME did name is re-armed in the queue tracker off its row, so an order working across a restart is tracked from here rather than from its next report.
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
			{
				OnOrderState(orderState);
				continue;
			}
			instrumentRouter->OnOrderSendFailed(orderState.OrderHeader.OrderId);
			++failed;
		}
		std::cout << "CmeServer: segment " << segment.MarketSegmentAllocation.MarketSegmentId << " reconciled with CME — "
		          << segment.WorkingClientOrderIds.size() << " of our orders working at CME; " << failed << " held here but gone at CME, failed back to their strategies.\n";
	}

	// A pinned thread the operating system refused its core or real-time priority runs on, slower and unnoticed, since the library only prints it: one alert says so.
	void AlertNotPinned(const std::string& threadName, int32_t core)
	{
		Alert("CmeServer: thread " + threadName + " could not be pinned to core " + std::to_string(core) + " at real-time priority (the line above says which); its latency is unprotected");
	}

	// Raise one message on the alert wiring (the alert manager reads the exception in flight, so it is raised from its own catch).
	void Alert(const std::string& message)
	{
		std::cout << message << "\n";
		try
		{
			throw std::runtime_error(message);
		}
		catch (const std::exception& error)
		{
			if (Exception)
				Exception(error);
		}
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
			OnMassActionReport(segment, *message.As<ILink3::OrderMassActionReport>(), message.NicTimestamp);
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
