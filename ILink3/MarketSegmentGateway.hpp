#pragma once

// One connection to one CME market-segment gateway, from logon to logoff. It ties together what
// a live session needs — the network connection, the logger that records every message, and the
// session state (session id, sequence numbers, keep-alive clock) — and one thread owns it:
// connect, log in, then call Poll() in a loop. The class is a template on its connection type
// (kernel-socket TcpConnection for bring-up and certification, kernel-bypass ZfConnection in
// production), identical above the transport; the plain MarketSegmentGateway is the socket form.
//
// The session state lives in this class rather than a separate object, being meaningless without
// the connection it rides on. Given a session directory it is also persistent: CME expects one
// session id per trading week, so a restart resumes the same session — counters carry on, and
// messages CME published while we were away are recovered by retransmission at logon.

#include "ILink3Config.hpp"
#include "ILink3Sbe.hpp"
#include "CmeLogger.hpp"
#include "SessionStore.hpp"
#include "TcpConnection.hpp"
#include "Wire.hpp"
#include "OrderRequestId.hpp"
#include "Timestamp.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <iostream>
#include <map>
#include <span>
#include <stdexcept>
#include <string>
#include <vector>

namespace ILink3
{

// Where a gateway is in its lifecycle.
enum class SessionState : uint8_t
{
	Disconnected = 0,   // no connection
	Connected = 1,      // network connected, not yet logged in
	Recovering = 2,     // logged in, still replaying missed messages; NOT yet ready for orders
	Established = 3,     // logged in and caught up; the sequenced session is open for orders
};

template <typename Connection>
class BasicMarketSegmentGateway
{
public:
	// ---- events (wired by the owner) ----
	// Called for each received business message; session-layer messages are handled internally and never reach here.
	std::function<void(const FramedMessage&)> BusinessMessage;
	// An order request CME never received (a NotApplied named its outbound number); the owner fails it — the exchange holds nothing for it.
	std::function<void(uint64_t orderRequestId)> RequestNotApplied;

	// ---- what the owner reads ----
	SessionState State() const { return _state; }

	// The FIXP session is logged in — whether or not it has finished replaying missed messages. Session-layer traffic (keep-alives, retransmit requests, a polite Terminate) is valid here; strategy orders are not (they wait for Established).
	bool IsSessionOpen() const { return _state == SessionState::Recovering || _state == SessionState::Established; }

	int32_t MarketSegmentId() const { return _marketSegment.MarketSegmentID; }

	uint64_t Uuid() const { return _uuid; }

	// Non-zero once a registered party id is in effect; 0 means on-demand mode.
	uint64_t PartyDetailsListId() const { return _partyDetailsListId; }

	// Shorten the receive time limit once logged on, so a quiet connection never stalls a loop serving this gateway alongside other work.
	void SetNonBlocking() { _connection.SetNonBlocking(); }

private:
	// ---- fixed configuration (set once at construction) ----
	ILink3Config _ilink3Config;
	MarketSegment _marketSegment;
	bool _useSecondary;
	CmeLogger* _cmeLogger;

	// ---- connection + session identity (owned by the single driving thread) ----
	Connection _connection;
	SessionState _state = SessionState::Disconnected;
	uint64_t _uuid = 0;                 // this session's id; the same value signs both logon messages
	uint64_t _partyDetailsListId = 0;   // non-zero once the parties are pre-registered; 0 = on-demand
	uint32_t _outboundSeqNo = 1;        // next business message number we will send

	// What rode each outbound number (0 = a message carrying no order request). A NotApplied names
	// numbers CME never received; this turns them back into the requests to fail. A slot whose number
	// no longer matches is older than CME could still be reporting, so it is simply not attributed.
	struct SentRequest { uint32_t SequenceNumber = 0; uint64_t OrderRequestId = 0; };
	static constexpr uint32_t SentRequestRingSize = 4096;
	std::array<SentRequest, SentRequestRingSize> _sentRequests{};
	uint32_t _inboundExpectedSeqNo = 1; // next business message number owed to the owner; everything below it has been delivered
	Tools::Timestamp _lastSend;         // when we last sent anything, for the keep-alive clock
	Tools::Timestamp _lastReceive;      // when we last heard anything from CME, for policing its keep-alive
	SessionStore _sessionStore;         // when open, the session id and counters survive restarts
	uint64_t _orderRequestIdGeneration = 1;   // the generation of the next order-request id: monotonic, clock-seeded on logon, unique across every order and router on this session

	// ---- reconnect rules: state ----
	uint32_t _reconnectAttempts = 0;    // counts attempts; picks which address the next one tries

	// The gateway accepts one connection per source every ~4 seconds and refuses the rest at the
	// transport (measured on New Release: one accept in four at one attempt a second, every accept
	// at one per six). Retrying faster than that is what keeps a session locked out after a restart.
	static constexpr int64_t ReconnectPaceSeconds = 5;

	// The preferred address gets this many attempts in a row before one goes to the other side: the
	// backup instance answers an Establish with error 27 outside a real failover, so alternating every
	// attempt would spend half the accepts the pace allows on connections that cannot log on.
	static constexpr uint32_t BackupEveryAttempts = 4;

	Tools::Timestamp _nextReconnect;    // earliest the next attempt may run (see ReconnectPaceSeconds)
	uint32_t _establishRejects = 0;     // consecutive Establish rejections of the resumed session

	// Discard a resumed session only after this many consecutive Establish rejections: the usual cause is CME still holding the dropped connection, and discarding early abandons the recovery replay queued on it.
	static constexpr uint32_t DiscardSessionAfterRejects = 5;

	// The one refusal that is final on its first appearance: a Terminate naming a session id CME never
	// negotiated (or no longer knows — a later Negotiate on the same session supersedes it). That id will
	// never bind again, so retrying it only costs the reconnect budget.
	static constexpr uint16_t TerminateErrorUnknownUuid = 13;

	// ---- inbound order: what we expect next, what CME has published, and what arrived early ----
	// Business messages reach the owner strictly in sequence order. _inboundExpectedSeqNo is the number
	// owed next — everything below it has been delivered: a message carrying it is delivered and whatever
	// was held behind it follows; a later one is held for its turn, live or replayed alike; an earlier one
	// is a duplicate. _inboundPublishedSeqNo is one past the highest number CME has said it published (a
	// message's own number, a heartbeat's NextSeqNo, the establish ack). A gap is simply expected standing
	// short of published, and recovery asks for exactly the missing range — one bounded request at a time,
	// never a number already replayed.
	uint32_t _inboundPublishedSeqNo = 1;
	uint32_t _retransmitRequestEnd = 0; // one past the last number of the retransmit request out; 0 = none out
	bool _requestReplayed = false;      // the venue has replayed at least one number of the request out; a request it grants but replays none of came back empty
	bool _recoveryReplayed = false;     // a replayed message has arrived in this recovery: from then on a range that comes back empty is administrative and is filled, not re-asked
	uint32_t _retransmitPrompts = 0;    // heartbeats on which the outstanding request has been re-sent with no replay: the venue simulates a lost retransmission and releases the replay only when re-asked
	static constexpr uint32_t RetransmitPromptLimit = 8;   // the most re-asks before an unanswered range is given up — a bound, never an infinite resend loop
	std::map<uint32_t, std::vector<uint8_t>> _held;  // frames waiting for their turn, by number (only ever touched while recovering)
	static constexpr uint32_t RetransmitBatchLimit = 2500;                 // CME serves at most this many per request
	static constexpr size_t HeldMessageLimit = 4 * RetransmitBatchLimit;   // a recovery CME never finishes is abandoned for liveness

	// ---- buffers reused every message (no per-message allocation) ----
	std::array<uint8_t, 512> _sendBuffer{};
	std::vector<uint8_t> _recvBuffer;
	size_t _recvBufferConsumed = 0;     // bytes of _recvBuffer already framed and dispatched
	std::array<uint8_t, 8192> _recvChunk{};   // one socket read, appended to _recvBuffer

public:
	// ---- lifecycle: construct, connect, log on, close ----
	// Build a gateway for one market segment; a session directory makes it persistent (a restart resumes the same session), otherwise every logon starts fresh.
	BasicMarketSegmentGateway(const ILink3Config& ilink3Config, int32_t marketSegmentId, CmeLogger* cmeLogger, bool useSecondary = false, const std::filesystem::path& sessionDirectory = {})
		: _ilink3Config(ilink3Config), _useSecondary(useSecondary), _cmeLogger(cmeLogger)
	{
		// Step 1: Resolve the market segment; without it there is nothing to connect to.
		const MarketSegment* marketSegment = ilink3Config.TryGetMarketSegment(marketSegmentId);
		if (marketSegment == nullptr)
			throw std::invalid_argument("MarketSegmentGateway: market segment " + std::to_string(marketSegmentId) + " not in config");
		_marketSegment = *marketSegment;

		// Step 2: Map the persistent session state when asked for.
		if (!sessionDirectory.empty())
			_sessionStore.Open(sessionDirectory, marketSegmentId);

		// Step 3: Size the receive buffer once.
		_recvBuffer.reserve(64 * 1024);
	}

	// Open the network connection to this segment's gateway (primary or backup).
	void Connect()
	{
		// Step 1: Pick the primary or backup address for this segment.
		const std::string ip = _useSecondary ? _marketSegment.SecondaryIPAddress : _marketSegment.PrimaryIPAddress;

		// Step 2: Connect with a short receive timeout, so Poll() returns promptly to service the keep-alive clock even when idle.
		_connection.Connect(ip, _ilink3Config.Port, /*recvTimeoutSeconds*/ 1);
		_state = SessionState::Connected;
	}

	// Log in: a persistent gateway resumes the week's session (Negotiate only on first use of an id, then recovery after the EstablishmentAck), an ephemeral one starts fresh. True once the sequenced session is open.
	bool Logon()
	{
		// Step 1: Adopt the session identity: the stored one if it belongs to this trading week, else a fresh one (both streams from 1). Party registration is per run.
		const bool isResuming = _sessionStore.IsOpen() && _sessionStore.IsSameWeek() && _sessionStore.State().Uuid != 0;
		if (isResuming)
		{
			_uuid = _sessionStore.State().Uuid;
			_outboundSeqNo = _sessionStore.State().OutboundSeqNo;
			_inboundExpectedSeqNo = _sessionStore.State().InboundSeqNo;
			std::cout << "Resuming session " << _uuid << " (outbound " << _outboundSeqNo
			          << ", inbound " << _inboundExpectedSeqNo << ").\n";
		}
		else
		{
			_uuid = NewUuid();
			_outboundSeqNo = 1;
			_inboundExpectedSeqNo = 1;
			if (_sessionStore.IsOpen())
				_sessionStore.BeginWeek(_uuid);
		}
		_partyDetailsListId = 0;
		_orderRequestIdGeneration = NewUuid();   // clock-seeded: unique across restarts of the same session
		_inboundPublishedSeqNo = _inboundExpectedSeqNo;
		_retransmitRequestEnd = 0;
		_retransmitPrompts = 0;
		_recoveryReplayed = false;
		_held.clear();

		// Step 2: Negotiate only once per session id: a resumed id CME already confirmed skips straight to Establish, and a reject on a resume (already negotiated) also carries on.
		FramedMessage message{};
		if (!isResuming || _sessionStore.State().Negotiated == 0)
		{
			SendFramed(EncodeNegotiate(_ilink3Config, _uuid, RequestTimestampUtcNow(), _sendBuffer));
			if (!ReceiveMessage(message))
				return false;
			if (message.TemplateId == NegotiationResponse::TemplateId)
			{
				if (_sessionStore.IsOpen())
					_sessionStore.State().Negotiated = 1;
			}
			else if (isResuming && message.TemplateId == NegotiationReject::TemplateId)
			{
				std::cout << "Negotiate rejected for resumed session (likely already negotiated); trying Establish: "
				          << message.As<NegotiationReject>()->ToString() << "\n";
			}
			else
			{
				ReportUnexpected("Negotiate", message);
				return false;
			}
		}

		// Step 3: Send Establish carrying our next outbound number and require an EstablishmentAck; a rejected resume is retried on the SAME session and discarded only after a persistent run of rejections.
		SendFramed(EncodeEstablish(_ilink3Config, _uuid, RequestTimestampUtcNow(), _outboundSeqNo, _sendBuffer));
		if (!ReceiveMessage(message))
			return false;
		if (message.TemplateId != EstablishmentAck::TemplateId)
		{
			std::cout << "Establish got " << ToObjectType(message.TemplateId) << ": "
			          << ToJsonLine(message.TemplateId, message.Body) << "\n";
			const bool unknownUuid = message.TemplateId == Terminate::TemplateId && message.As<Terminate>()->ErrorCodes == TerminateErrorUnknownUuid;
			if (isResuming && (unknownUuid || ++_establishRejects >= DiscardSessionAfterRejects))
			{
				std::cout << (unknownUuid ? "CME no longer knows the stored session id; starting the week over.\n"
				                          : "Discarding the stored session after " + std::to_string(_establishRejects) + " rejections and starting the week over.\n");
				_establishRejects = 0;
				_sessionStore.Clear();
				return Logon();
			}
			return false;
		}
		_establishRejects = 0;
		_lastReceive = Tools::Timestamp::UtcNow();

		// Step 4: The ack names CME's next number; on a resume anything between our cursor and it was published while away, and the session stays Recovering — logged in but not yet ready for orders — until it has all been delivered.
		_state = SessionState::Established;
		_inboundPublishedSeqNo = std::max(_inboundPublishedSeqNo, message.As<EstablishmentAck>()->NextSeqNo);
		Advance();
		PersistSequences();
		return true;
	}

	// Close the session cleanly. FIXP terminates in pairs — send ours, then wait briefly for CME's echo so the venue records a completed close rather than a vanished socket (bounded: a dead peer must not stall a shutdown).
	void Disconnect(const std::string& reason = "normal")
	{
		// Step 1: If a session is open, send a Terminate so CME closes its side tidily.
		if (IsSessionOpen())
		{
			SendFramed(EncodeTerminate(_uuid, reason, _sendBuffer));

			// Step 2: Wait for the peer's Terminate echo, skipping any final in-flight messages.
			FramedMessage message{};
			for (int attempt = 0; attempt < 3; ++attempt)
			{
				if (ReceiveMessage(message) && message.TemplateId == Terminate::TemplateId)
				{
					std::cout << "CME Terminate (close confirmed): " << message.As<Terminate>()->ToString() << "\n";
					break;
				}
			}
		}

		// Step 3: Drop the connection and reset state.
		_connection.Close();
		_state = SessionState::Disconnected;
	}

	// Test hook: kill the connection without a Terminate, as a network failure would, so the reconnect path can be exercised. Safe from another thread; the owner's next receive fails into the same dead-connection handling.
	void DropConnection()
	{
		_connection.Close();
		_state = SessionState::Disconnected;
	}

	// ---- the send path ----
	// The id CME will name if it refuses or never receives this message: order messages carry an OrderRequestID, the working-order status request its MassStatusReqID, anything else nothing.
	template <typename Message>
	static uint64_t RequestIdOf(const Message& message)
	{
		if constexpr (requires { message.OrderRequestID; })
			return message.OrderRequestID;
		else if constexpr (requires { message.MassStatusReqID; })
			return message.MassStatusReqID;
		else
			return 0;
	}

	// Record what request (0 = none) rides the outbound number about to be stamped, then advance past it.
	void AdvanceOutbound(uint64_t orderRequestId)
	{
		_sentRequests[_outboundSeqNo & (SentRequestRingSize - 1)] = SentRequest{_outboundSeqNo, orderRequestId};
		++_outboundSeqNo;
	}

	// Send one order-management message (new, cancel, or replace); the caller fills the order details and the gateway stamps the party id, sequence, and send time. An on-demand session first sends a PartyDetailsDefinitionRequest (id 0) that CME applies to what follows. False if the session is not open.
	template <typename Message>
	bool SendOrder(Message message)
	{
		// Step 1: Only send on an open session.
		if (_state != SessionState::Established)
			return false;

		// Step 2: On-demand only: define the parties for this message (id 0) as its own message, sent immediately before it.
		if (_partyDetailsListId == 0)
		{
			const size_t partyLength = EncodePartyDetailsDefinitionRequest(_ilink3Config.Parties, /*partyDetailsListReqId*/ 0, _outboundSeqNo, static_cast<uint64_t>(Tools::Timestamp::UtcNow().NanosSinceEpoch), _sendBuffer);
			AdvanceOutbound(0);
			PersistSequences();
			SendFramed(partyLength);
		}

		// Step 3: Stamp the fields the gateway owns — party id, sequence number, send time — then frame and send.
		message.PartyDetailsListReqID = _partyDetailsListId;
		message.SeqNum = _outboundSeqNo;
		message.SendingTimeEpoch = static_cast<uint64_t>(Tools::Timestamp::UtcNow().NanosSinceEpoch);
		const size_t length = FrameMessage(_sendBuffer, Message::TemplateId, Message::BlockLength, &message, sizeof(message), 0);
		AdvanceOutbound(RequestIdOf(message));
		PersistSequences();
		SendFramed(length);
		return _state == SessionState::Established;   // false when the send found the connection dead
	}

	// Pull every order this session has working at CME — the kill switch. The exchange does the
	// cancelling, so it reaches even an order we have lost track of, and the OrderMassActionReport
	// answering it names each one that was pulled. False when the session is down, in which case
	// cancel-on-disconnect has already done the same job. The request is session-wide rather than one
	// instrument's, so its order-request id carries the reserved NoInstrumentId: a refusal of it must
	// not read as instrument 0's — the id still comes from the same generator, so it cannot collide
	// with an order's. The id sent is returned so the caller can recognise the answer to this request.
	uint64_t CancelAllOrders()
	{
		const OrderRequestId orderRequestId = NextOrderRequestId(Execution::OrderIdAllocator::NoInstrumentId);
		return SendOrder(NewOrderMassActionRequest(orderRequestId, MarketSegmentId(), _ilink3Config.Parties.Operator, _ilink3Config.Parties.Location)) ? orderRequestId.OrderRequestID : 0;
	}

	// Build the next order-request id for `instrumentId`: a fresh generation packed with the instrument, so a BusinessReject — which echoes only this id, no ClOrdID — routes straight back to that instrument's router. Echoed on every response, so it is not the per-order revision.
	OrderRequestId NextOrderRequestId(int32_t instrumentId) { return OrderRequestId{}.InstrumentId(instrumentId).Generation(_orderRequestIdGeneration++); }

	// Adopt a party id registered elsewhere, so every order this session sends references it instead of dragging its own definition.
	void SetPartyDetailsListId(uint64_t partyDetailsListId) { _partyDetailsListId = partyDetailsListId; }

	// Ask the Order Entry Service Gateway to report the registered party card back (the one this session adopted); the report comes back as a sequenced business message through the normal dispatch. False when the session is not open.
	bool RequestPartyDetailsList()
	{
		if (_state != SessionState::Established)
			return false;
		const size_t length = EncodePartyDetailsListRequest(_partyDetailsListId, NewUuid(), _outboundSeqNo, static_cast<uint64_t>(Tools::Timestamp::UtcNow().NanosSinceEpoch), _sendBuffer);
		AdvanceOutbound(0);
		PersistSequences();
		SendFramed(length);
		return _state == SessionState::Established;
	}

	// Register the trading parties under a freshly minted id (independent of the session id, so a re-registration never collides with a list CME still holds); only the Order Entry Service Gateway accepts this, trading gateways demand id 0. False on any non-accepting reply.
	bool RegisterPartyDetails()
	{
		// Step 1: Only meaningful on an open session.
		if (_state != SessionState::Established)
			return false;

		// Step 2: Send the definition under a freshly minted id, as a sequenced business message.
		const uint64_t registrationId = NewUuid();
		const size_t length = EncodePartyDetailsDefinitionRequest(_ilink3Config.Parties, registrationId, _outboundSeqNo, static_cast<uint64_t>(Tools::Timestamp::UtcNow().NanosSinceEpoch), _sendBuffer);
		AdvanceOutbound(0);
		PersistSequences();
		SendFramed(length);

		// Step 3: Wait for the reply, skipping heartbeats; a terminate closes the session and gives up.
		FramedMessage message{};
		for (int attempt = 0; attempt < 5; ++attempt)
		{
			if (!ReceiveMessage(message))
			{
				std::cout << "Party registration: no reply; staying on-demand.\n";
				return false;
			}
			if (message.TemplateId == Sequence::TemplateId)
				continue;
			if (message.TemplateId == Terminate::TemplateId)
			{
				std::cout << "CME Terminate during party registration: " << message.As<Terminate>()->ToString() << "\n";
				_state = SessionState::Disconnected;
				return false;
			}
			break;
		}

		// Step 4: Nothing but heartbeats means no reply; otherwise count the sequenced business message that came back.
		if (message.TemplateId == Sequence::TemplateId)
		{
			std::cout << "Party registration: no reply; staying on-demand.\n";
			return false;
		}
		++_inboundExpectedSeqNo;
		PersistSequences();

		// Step 5: Accepted means our id echoed back with status 0; adopt the id.
		if (message.TemplateId == PartyDetailsDefinitionRequestAck::TemplateId)
		{
			const PartyDetailsDefinitionRequestAck* ack = message.As<PartyDetailsDefinitionRequestAck>();
			if (ack->PartyDetailRequestStatus == 0 && ack->PartyDetailsListReqID == registrationId)
			{
				_partyDetailsListId = registrationId;
				std::cout << "Party details registered (id " << _partyDetailsListId << ").\n";
				return true;
			}
		}

		// Step 6: Rejected — print the decoded reply (the memo carries CME's reason).
		std::cout << "Party registration rejected: "
		          << ToObjectType(message.TemplateId) << ": " << ToJsonLine(message.TemplateId, message.Body) << "\n";
		return false;
	}

private:
	// Send a framed message (already in _sendBuffer), log it strictly after the send returns, and restart the keep-alive clock since any send counts as activity.
	void SendFramed(size_t length)
	{
		// Step 1: Hand the bytes to the connection; a dead one surfaces here and marks the session down (counters were persisted ahead of this write, so an unsent message resolves as a benign gap).
		try
		{
			_connection.SendAll(std::span<const uint8_t>(_sendBuffer.data(), length));
		}
		catch (const std::exception& error)
		{
			std::cout << "Connection lost on send: " << error.what() << "\n";
			MarkConnectionDead();
			return;
		}

		// Step 2: Stamp and log after the transport is done.
		const Tools::Timestamp sentAt = Tools::Timestamp::UtcNow();
		if (_cmeLogger != nullptr)
			_cmeLogger->Log(Direction::Send, sentAt.NanosSinceEpoch, 0, std::span<const uint8_t>(_sendBuffer.data(), length));

		// Step 3: Reset the silence timer.
		_lastSend = sentAt;
	}

public:
	// ---- the serving loop ----
	// One service pass, called in a loop by the owning thread: take in whatever arrived, then heartbeat if silent too long. A dropped session is left to the owner's reconnect path.
	void Poll()
	{
		// Step 1: Nothing to do without a connection.
		if (_state == SessionState::Disconnected)
			return;

		// Step 2: Drain any messages that have arrived.
		ReceiveAvailable();

		// Step 3: Keep the session alive.
		MaybeSendKeepAlive();
	}

private:
	// Read once (bounded by the short receive timeout) and dispatch every complete message now buffered; never blocks for a specific message.
	void ReceiveAvailable()
	{
		// Step 1: One read. A timeout (-1) means nothing arrived this pass; a peer close or a read error means the connection is gone.
		ssize_t n;
		try
		{
			n = _connection.Recv(_recvChunk);
		}
		catch (const std::exception& error)
		{
			std::cout << "Connection lost on receive: " << error.what() << "\n";
			MarkConnectionDead();
			return;
		}
		if (n <= 0)
		{
			if (n == 0)
				MarkConnectionDead();   // peer closed
			return;
		}
		const int64_t stamp = Tools::Timestamp::UtcNow().NanosSinceEpoch;
		_lastReceive = Tools::Timestamp{stamp};
		_recvBuffer.insert(_recvBuffer.end(), _recvChunk.begin(), _recvChunk.begin() + n);

		// Step 2: Frame and dispatch every whole message now available.
		FramedMessage message{};
		while (TryFrame(std::span<const uint8_t>(_recvBuffer).subspan(_recvBufferConsumed), message))
		{
			LogRecv(stamp, message);
			Dispatch(message);
			_recvBufferConsumed += message.TotalLength;
		}

		// Step 3: Reclaim the buffer once everything in it has been consumed.
		if (_recvBufferConsumed == _recvBuffer.size())
		{
			_recvBuffer.clear();
			_recvBufferConsumed = 0;
		}
	}

	// Keep the session alive and police CME doing the same: send our Sequence at half the keep-alive interval; a peer silent past one interval gets the lapsed flag (it must answer at once), and silent past two is dead by contract — tell it why (error 20) and drop, leaving the owner's reconnect path to bring the session back.
	void MaybeSendKeepAlive()
	{
		// Step 1: Only meaningful once the session is open — keep-alives run through recovery too.
		if (!IsSessionOpen())
			return;
		const Tools::Timestamp now = Tools::Timestamp::UtcNow();

		// Step 2: Two intervals of peer silence end the binding.
		if (now - _lastReceive >= Tools::Duration::FromMilliseconds(static_cast<int64_t>(_ilink3Config.KeepAliveIntervalMs) * 2))
		{
			std::cout << "CME silent for two keep-alive intervals; terminating the binding (error 20).\n";
			SendFramed(EncodeTerminate(_uuid, "keep alive interval lapsed", _sendBuffer, /*errorCodes*/ 20));
			MarkConnectionDead();
			return;
		}

		// Step 3: Send at half the interval, so we are always comfortably inside it — flagged lapsed once the peer has been silent a whole one.
		const Tools::Duration interval = Tools::Duration::FromMilliseconds(static_cast<int64_t>(_ilink3Config.KeepAliveIntervalMs));
		if (now - _lastSend >= Tools::Duration::FromMilliseconds(static_cast<int64_t>(_ilink3Config.KeepAliveIntervalMs) / 2))
			SendFramed(EncodeSequence(_uuid, _outboundSeqNo, _sendBuffer, now - _lastReceive >= interval ? KeepAliveLapsed::Lapsed : KeepAliveLapsed::NotLapsed));
	}

	// Send a Sequence(506) carrying our current next-outbound number.
	void SendKeepAlive()
	{
		SendFramed(EncodeSequence(_uuid, _outboundSeqNo, _sendBuffer));
	}

	// The connection is gone: close it, mark the session down, and drop any half-received bytes so a partial from the dead connection never frames against the next one.
	void MarkConnectionDead()
	{
		_connection.Close();
		_state = SessionState::Disconnected;
		_recvBuffer.clear();
		_recvBufferConsumed = 0;
	}

public:
	// ---- reconnect rules ----
	// One reconnect attempt for a dropped session: alternate primary/backup addresses and log in again (a persistent gateway resumes the week's session); the owner paces the attempts. True once open again.
	// One paced attempt to bring this session back and make it usable again: reconnect and log in,
	// restore the settings a fresh logon clears, then drain the recovery replay so the exchange's view
	// of our working orders has landed before anything new happens. True only when a session came back,
	// so the owner can reconcile its orders against it. The party id is passed in because a logon
	// clears the one this session held, and the registration itself is the owner's, made once for
	// every segment on the service gateway.
	bool MaybeReconnect(uint64_t partyDetailsListId)
	{
		// Step 1: Pace the attempts to what the gateway accepts; the address choice across attempts covers primary and backup.
		const Tools::Timestamp now = Tools::Timestamp::UtcNow();
		if (now < _nextReconnect)
			return false;
		_nextReconnect = now + Tools::Duration::FromSeconds(ReconnectPaceSeconds);
		std::cout << "Segment " << _marketSegment.MarketSegmentID << " session down; reconnecting (attempt " << (_reconnectAttempts + 1) << ")...\n";
		if (!TryReconnect())
			return false;

		// Step 2: Session back — restore what the logon cleared, then drain the replay.
		SetPartyDetailsListId(partyDetailsListId);
		SetNonBlocking();
		const Tools::Timestamp drainDeadline = Tools::Timestamp::UtcNow() + Tools::Duration::FromSeconds(int64_t{3});
		while (RecoveryOutstanding() && Tools::Timestamp::UtcNow() < drainDeadline)
			Poll();
		return true;
	}

private:
	// Connect and log in once, now. MaybeReconnect is the paced entry point that finishes the job.
	bool TryReconnect()
	{
		// Step 1: Nothing to do on a live session; otherwise start from a clean connection.
		if (IsSessionOpen())
			return true;
		MarkConnectionDead();

		// Step 2: Pick the address: the configured preference, with every BackupEveryAttempts-th attempt on the other side (when a backup exists).
		bool secondary = _useSecondary;
		if (!_marketSegment.SecondaryIPAddress.empty() && (_reconnectAttempts % BackupEveryAttempts) == BackupEveryAttempts - 1)
			secondary = !secondary;
		++_reconnectAttempts;
		const std::string ip = secondary ? _marketSegment.SecondaryIPAddress : _marketSegment.PrimaryIPAddress;

		// Step 3: Connect and log in; any failure just reports false and the owner retries.
		try
		{
			_connection.Connect(ip, _ilink3Config.Port, /*recvTimeoutSeconds*/ 1);
			_state = SessionState::Connected;
			if (!Logon())
			{
				MarkConnectionDead();
				return false;
			}
			std::cout << "Reconnected to " << ip << " (segment " << _marketSegment.MarketSegmentID << ").\n";
			return true;
		}
		catch (const std::exception& error)
		{
			std::cout << "Reconnect to " << ip << " failed: " << error.what() << "\n";
			MarkConnectionDead();
			return false;
		}
	}

public:
	// ---- protocol rules: retransmit recovery ----
	// True while messages CME has published are still owed to the owner (drains via Poll).
	bool RecoveryOutstanding() const { return _inboundExpectedSeqNo < _inboundPublishedSeqNo; }

	// Send a Sequence now — the heartbeat on demand; certification scripts a Sequence exchange after a replay and need not wait a whole keep-alive interval for it.
	void SendSequence() { SendKeepAlive(); }

private:
	// Hand one business message to the owner and move the cursor past it; the cursor is persisted at once, so a crash resumes from exactly what the owner has seen.
	void Deliver(const FramedMessage& message)
	{
		if (BusinessMessage)
			BusinessMessage(message);
		++_inboundExpectedSeqNo;
		PersistSequences();
	}

	// Deliver every held message whose turn has come, then ask CME for what is still missing: the range from the cursor to the lowest held number or the announced edge, bounded per request, one request at a time. Called after anything that can move the cursor, the edge, or free the request.
	void Advance()
	{
		for (auto held = _held.find(_inboundExpectedSeqNo); held != _held.end(); held = _held.find(_inboundExpectedSeqNo))
		{
			FramedMessage message{};
			TryFrame(held->second, message);
			Deliver(message);
			_held.erase(held);
		}
		if (_retransmitRequestEnd != 0)
			return;
		const uint32_t to = std::min({_held.empty() ? _inboundPublishedSeqNo : _held.begin()->first, _inboundPublishedSeqNo, _inboundExpectedSeqNo + RetransmitBatchLimit});
		if (to <= _inboundExpectedSeqNo)
		{
			if (_state == SessionState::Recovering)
			{
				_state = SessionState::Established;
				_recoveryReplayed = false;
				std::cout << "Recovery complete; session ready for orders.\n";
			}
			return;
		}
		_state = SessionState::Recovering;
		_retransmitRequestEnd = to;
		_requestReplayed = false;
		std::cout << "Missing " << _inboundExpectedSeqNo << ".." << (to - 1) << "; asking CME to retransmit.\n";
		SendFramed(EncodeRetransmitRequest(_uuid, _inboundExpectedSeqNo, static_cast<uint16_t>(to - _inboundExpectedSeqNo), _sendBuffer));
	}

	// ---- protocol rules: dispatch (the session-layer contract) ----
	// Handle one received message by its kind: session-layer here, business messages to the callback.
	void Dispatch(const FramedMessage& message)
	{
		switch (message.TemplateId)
		{
			case Sequence::TemplateId:
			{
				// CME's own heartbeat; a lapsed keep-alive interval means it has not heard from us, so answer at once.
				const Sequence* sequence = message.As<Sequence>();
				if (sequence->KeepAliveIntervalLapsed == KeepAliveLapsed::Lapsed)
					SendKeepAlive();
				// The heartbeat also names CME's next number, and closes the retransmit request out: CME sends it
				// after the last replayed message of a batch (or in place of any). What the batch left unreplayed is
				// still owed and is asked for — the hole below a held replay before the range beyond it — until a
				// range comes back empty. An empty range after any replay in this recovery is administrative (the
				// venue chose not to replay those numbers) and is filled, only it, on this confirming Sequence.
				// An empty range before any replay is certification simulating a lost retransmission (the
				// 2026-09-14 09:18 fill arrived 0.4s after the second request): re-ask it, bounded by the prompt
				// budget, and give the gap up only once that budget is spent with no reply at all.
				_inboundPublishedSeqNo = std::max(_inboundPublishedSeqNo, sequence->NextSeqNo);
				if (_retransmitRequestEnd != 0)
				{
					if (!_requestReplayed && _recoveryReplayed)
						_inboundExpectedSeqNo = _retransmitRequestEnd;
					else if (!_requestReplayed && _retransmitPrompts++ >= RetransmitPromptLimit)
					{
						std::cout << "CME granted " << _inboundExpectedSeqNo << ".." << (_retransmitRequestEnd - 1) << " but never replied after " << RetransmitPromptLimit << " re-asks; giving the gap up.\n";
						_inboundExpectedSeqNo = _inboundPublishedSeqNo;
					}
					PersistSequences();
					_retransmitRequestEnd = 0;
				}
				Advance();
				break;
			}
			case Terminate::TemplateId:
			{
				// CME is closing the session; drop our side and raise it so the alert manager hears — the reconnect loop brings the session back.
				MarkConnectionDead();
				throw std::runtime_error("CME Terminate: " + message.As<Terminate>()->ToString());
			}
			case NotApplied::TemplateId:
			{
				// CME saw a gap in OUR numbering: the messages on those numbers never reached it. Each that
				// carried an order request is handed back so the router fails it — the exchange holds nothing
				// for it, and it must not be left in flight — then a Sequence with our current next number
				// tells CME to accept the gap. Nothing is ever re-sent.
				const NotApplied* notApplied = message.As<NotApplied>();
				std::cout << "CME NotApplied: " << notApplied->ToString() << "\n";
				for (uint32_t sequenceNumber = notApplied->FromSeqNo; sequenceNumber < notApplied->FromSeqNo + notApplied->MsgCount; ++sequenceNumber)
				{
					const SentRequest& sentRequest = _sentRequests[sequenceNumber & (SentRequestRingSize - 1)];
					if (sentRequest.SequenceNumber == sequenceNumber && sentRequest.OrderRequestId != 0 && RequestNotApplied)
						RequestNotApplied(sentRequest.OrderRequestId);
				}
				SendKeepAlive();
				break;
			}
			case Retransmission::TemplateId:
			{
				// CME granting a retransmit request (the replay follows); a grant short of the request shrinks it, so its last number landing frees the next request for the rest.
				const Retransmission* grant = message.As<Retransmission>();
				std::cout << "CME Retransmission: " << grant->ToString() << "\n";
				if (_retransmitRequestEnd != 0)
					_retransmitRequestEnd = std::min(_retransmitRequestEnd, grant->FromSeqNo + grant->MsgCount);
				break;
			}
			case RetransmitReject::TemplateId:
			{
				// The recovery request failed; drop and raise it so recovery retries rather than reaching Established with missed messages.
				MarkConnectionDead();
				throw std::runtime_error("CME RetransmitReject (missed messages not recovered): " + message.As<RetransmitReject>()->ToString());
			}
			default:
			{
				// A business message: delivered if it carries the number owed next, held if it runs ahead of it, dropped if it repeats one already delivered. Its number also moves the edge, and the last number of the request out landing — delivered or held — frees the next request.
				uint32_t sequenceNumber = 0;
				std::memcpy(&sequenceNumber, message.Body, sizeof(sequenceNumber));
				_inboundPublishedSeqNo = std::max(_inboundPublishedSeqNo, sequenceNumber + 1);
				if (_retransmitRequestEnd != 0 && sequenceNumber >= _inboundExpectedSeqNo && sequenceNumber < _retransmitRequestEnd)
				{
					_requestReplayed = _recoveryReplayed = true;
					_retransmitPrompts = 0;
				}
				if (sequenceNumber == _inboundExpectedSeqNo)
					Deliver(message);
				else if (sequenceNumber > _inboundExpectedSeqNo)
				{
					const uint8_t* frame = message.Body - MessagePrefixLength;
					_held.emplace(sequenceNumber, std::vector<uint8_t>(frame, frame + message.TotalLength));
					if (_held.size() > HeldMessageLimit)
					{
						MarkConnectionDead();
						throw std::runtime_error("Recovery stalled with " + std::to_string(_held.size()) + " messages held; retrying the session.");
					}
				}
				if (sequenceNumber + 1 == _retransmitRequestEnd)
					_retransmitRequestEnd = 0;
				Advance();
				break;
			}
		}
	}

	// ---- persistence, logging, and framing helpers ----
	// Mirror the sequence counters into the persistent store; callers persist BEFORE the message reaches the wire, so a crash replays as a benign gap (NotApplied resolves it) rather than a duplicate number that kills the session.
	void PersistSequences()
	{
		if (!_sessionStore.IsOpen())
			return;
		_sessionStore.State().OutboundSeqNo = _outboundSeqNo;
		_sessionStore.State().InboundSeqNo = _inboundExpectedSeqNo;
	}

	// Log a received message, strictly after it has been framed.
	void LogRecv(int64_t stamp, const FramedMessage& message)
	{
		if (_cmeLogger != nullptr)
			_cmeLogger->Log(Direction::Recv, stamp, 0, std::span<const uint8_t>(_recvBuffer.data() + _recvBufferConsumed, message.TotalLength));
	}

	// Blocking wait for the next single message during logon (a few timeouts, then give up).
	bool ReceiveMessage(FramedMessage& message)
	{
		// Step 1: Try to frame, reading more only when needed.
		for (int attempt = 0; attempt < 5; ++attempt)
		{
			if (TryFrame(std::span<const uint8_t>(_recvBuffer).subspan(_recvBufferConsumed), message))
			{
				LogRecv(Tools::Timestamp::UtcNow().NanosSinceEpoch, message);
				_recvBufferConsumed += message.TotalLength;
				return true;
			}
			ssize_t n;
			try
			{
				n = _connection.Recv(_recvChunk);
			}
			catch (const std::exception& error)
			{
				std::cout << "Connection lost on receive: " << error.what() << "\n";
				MarkConnectionDead();
				return false;
			}
			if (n == 0)
			{
				MarkConnectionDead();
				return false;
			}
			if (n < 0)
				continue;   // timeout, try again
			_recvBuffer.insert(_recvBuffer.end(), _recvChunk.begin(), _recvChunk.begin() + n);
		}
		return false;
	}

	// Print a decoded reject/unexpected reply during logon, body included, so a reject shows its reason.
	void ReportUnexpected(const char* stage, const FramedMessage& message)
	{
		std::cout << stage << " got unexpected reply " << ToObjectType(message.TemplateId) << ": " << ToJsonLine(message.TemplateId, message.Body) << "\n";
	}

};

// The kernel-socket form: bring-up, certification, and every environment reached over an ordinary network path.
using MarketSegmentGateway = BasicMarketSegmentGateway<TcpConnection>;

} // namespace ILink3
