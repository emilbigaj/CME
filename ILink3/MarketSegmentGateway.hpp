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
	// ---- fixed configuration (set once at construction) ----
	ILink3Config _ilink3Config;
	MarketSegment _marketSegment;
	bool _useSecondary;
	CmeLogger* _cmeLogger;

	// ---- connection + session state (owned by the single driving thread) ----
	Connection _connection;
	SessionState _state = SessionState::Disconnected;
	uint64_t _uuid = 0;                 // this session's id; the same value signs both logon messages
	uint64_t _partyDetailsListId = 0;   // non-zero once the parties are pre-registered; 0 = on-demand
	uint32_t _outboundSeqNo = 1;        // next business message number we will send
	uint32_t _inboundSeqNo = 1;         // next business message number we expect from CME
	uint32_t _replayBelowSeq = 0;       // set at resume: replayed messages carry numbers below this
	uint32_t _recoverNextFrom = 0;      // where the next recovery batch starts
	uint32_t _recoverEnd = 0;           // one past the last missed number the recovery must cover
	uint32_t _batchEnd = 0;             // one past the outstanding batch's last number; 0 = none out
	uint32_t _reconnectAttempts = 0;    // alternates the primary/backup address across attempts
	// Report the first failed attempt and then one per this many, plus every success: a gateway CME
	// holds down for an hour is one condition, not thousands of identical console lines.
	static constexpr uint32_t LogEveryReconnectAttempts = 30;
	Tools::Timestamp _nextReconnect;    // earliest the next attempt may run; CME refuses one while it tears the old session down
	uint64_t _orderRequestIdGeneration = 1;   // the generation of the next order-request id: monotonic, clock-seeded on logon, unique across every order and router on this session

	// CME serves at most this many messages per retransmit request, one in flight; a bigger gap recovers as consecutive batches.
	static constexpr uint32_t RetransmitBatchLimit = 2500;

	// The most held-back bytes a recovery may accumulate before it is abandoned for liveness.
	static constexpr size_t HoldbackLimitBytes = 1 << 20;
	uint32_t _establishRejects = 0;     // consecutive Establish rejections of the resumed session

	// Discard a resumed session only after this many consecutive Establish rejections: the usual cause is CME still holding the dropped connection, and discarding early abandons the recovery replay queued on it.
	static constexpr uint32_t DiscardSessionAfterRejects = 5;
	Tools::Timestamp _lastSend;         // when we last sent anything, for the keep-alive clock
	SessionStore _sessionStore;         // when open, the session id and counters survive restarts

	// ---- buffers reused every message (no per-message allocation) ----
	std::array<uint8_t, 512> _sendBuffer{};
	std::vector<uint8_t> _recvBuffer;
	size_t _consumed = 0;               // how far into _recvBuffer we have already framed
	std::array<uint8_t, 8192> _chunk{};

	// New messages that arrived mid-recovery, kept whole and in arrival order so the owner sees sequence order (replays first, then these); only touched during a recovery.
	std::vector<uint8_t> _holdback;

public:
	// Called for each received business message; session-layer messages are handled internally and never reach here.
	std::function<void(const FramedMessage&)> BusinessMessage;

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

	SessionState State() const { return _state; }

	// The FIXP session is logged in — whether or not it has finished replaying missed messages. Session-layer traffic (keep-alives, retransmit requests, a polite Terminate) is valid here; strategy orders are not (they wait for Established).
	bool IsSessionOpen() const { return _state == SessionState::Recovering || _state == SessionState::Established; }
	int32_t MarketSegmentId() const { return _marketSegment.MarketSegmentID; }
	uint64_t Uuid() const { return _uuid; }

	// Shorten the receive time limit once logged on, so a quiet connection never stalls a loop serving this gateway alongside other work.
	void SetNonBlocking() { _connection.SetNonBlocking(); }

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
			_inboundSeqNo = _sessionStore.State().InboundSeqNo;
			std::cout << "Resuming session " << _uuid << " (outbound " << _outboundSeqNo
			          << ", inbound " << _inboundSeqNo << ").\n";
		}
		else
		{
			_uuid = NewUuid();
			_outboundSeqNo = 1;
			_inboundSeqNo = 1;
			if (_sessionStore.IsOpen())
				_sessionStore.BeginWeek(_uuid);
		}
		_partyDetailsListId = 0;
		_orderRequestIdGeneration = NewUuid();   // clock-seeded: unique across restarts of the same session
		_replayBelowSeq = 0;
		_recoverNextFrom = 0;
		_recoverEnd = 0;
		_batchEnd = 0;
		_holdback.clear();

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
			if (isResuming && ++_establishRejects >= DiscardSessionAfterRejects)
			{
				std::cout << "Discarding the stored session after " << _establishRejects
				          << " rejections and starting the week over.\n";
				_establishRejects = 0;
				_sessionStore.Clear();
				return Logon();
			}
			return false;
		}
		_establishRejects = 0;

		// Step 4: On a resume, anything between our counter and the ack's next-outbound was published while away: enter Recovering — logged in but NOT yet ready for orders — and ask for it back batch by batch; only once the replay drains do we reach Established (the live counter jumps to the ack, replays keep their lower numbers). Nothing missed means we are caught up at once.
		const EstablishmentAck* ack = message.As<EstablishmentAck>();
		if (isResuming && ack->NextSeqNo > _inboundSeqNo)
		{
			std::cout << "Missed " << (ack->NextSeqNo - _inboundSeqNo) << " messages while away; recovering.\n";
			_state = SessionState::Recovering;
			_replayBelowSeq = ack->NextSeqNo;
			_recoverNextFrom = _inboundSeqNo;
			_recoverEnd = ack->NextSeqNo;
			RequestNextRetransmitBatch();
			_inboundSeqNo = ack->NextSeqNo;
		}
		else
			_state = SessionState::Established;
		PersistSequences();
		return true;
	}

	// Non-zero once a registered party id is in effect; 0 means on-demand mode.
	uint64_t PartyDetailsListId() const { return _partyDetailsListId; }

	// Build the next order-request id for `instrumentId`: a fresh generation packed with the instrument, so a BusinessReject — which echoes only this id, no ClOrdID — routes straight back to that instrument's router. Echoed on every response, so it is not the per-order revision.
	OrderRequestId NextOrderRequestId(int32_t instrumentId) { return OrderRequestId{}.InstrumentId(instrumentId).Generation(_orderRequestIdGeneration++); }

	// Adopt a party id registered elsewhere, so every order this session sends references it instead of dragging its own definition.
	void SetPartyDetailsListId(uint64_t partyDetailsListId) { _partyDetailsListId = partyDetailsListId; }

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

	// Register the trading parties under a freshly minted id (independent of the session id, so a re-registration never collides with a list CME still holds); only the Order Entry Service Gateway accepts this, trading gateways demand id 0. False on any non-accepting reply.
	bool RegisterPartyDetails()
	{
		// Step 1: Only meaningful on an open session.
		if (_state != SessionState::Established)
			return false;

		// Step 2: Send the definition under a freshly minted id, as a sequenced business message.
		const uint64_t registrationId = NewUuid();
		const size_t length = EncodePartyDetailsDefinitionRequest(_ilink3Config.Parties, registrationId, _outboundSeqNo, static_cast<uint64_t>(Tools::Timestamp::UtcNow().NanosSinceEpoch), _sendBuffer);
		++_outboundSeqNo;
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
		++_inboundSeqNo;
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
			++_outboundSeqNo;
			PersistSequences();
			SendFramed(partyLength);
		}

		// Step 3: Stamp the fields the gateway owns — party id, sequence number, send time — then frame and send.
		message.PartyDetailsListReqID = _partyDetailsListId;
		message.SeqNum = _outboundSeqNo;
		message.SendingTimeEpoch = static_cast<uint64_t>(Tools::Timestamp::UtcNow().NanosSinceEpoch);
		const size_t length = FrameMessage(_sendBuffer, Message::TemplateId, Message::BlockLength, &message, sizeof(message), 0);
		++_outboundSeqNo;
		PersistSequences();
		SendFramed(length);
		return _state == SessionState::Established;   // false when the send found the connection dead
	}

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

	// Close the session cleanly: tell CME we are terminating, then drop the connection.
	void Disconnect(const std::string& reason = "normal")
	{
		// Step 1: If a session is open, send a Terminate so CME closes its side tidily.
		if (IsSessionOpen())
		{
			Terminate terminate{};
			terminate.Reason = reason;
			terminate.UUID = _uuid;
			terminate.RequestTimestamp = RequestTimestampUtcNow();
			SendFramed(FrameMessage(_sendBuffer, Terminate::TemplateId, Terminate::BlockLength, &terminate, sizeof(terminate), 0));
		}

		// Step 2: Drop the connection and reset state.
		_connection.Close();
		_state = SessionState::Disconnected;
	}

	// One reconnect attempt for a dropped session: alternate primary/backup addresses and log in again (a persistent gateway resumes the week's session); the owner paces the attempts. True once open again.
	// One paced attempt to bring this session back and make it usable again: reconnect and log in,
	// restore the settings a fresh logon clears, then drain the recovery replay so the exchange's view
	// of our working orders has landed before anything new happens. True only when a session came back,
	// so the owner can reconcile its orders against it. The party id is passed in because a logon
	// clears the one this session held, and the registration itself is the owner's, made once for
	// every segment on the service gateway.
	bool MaybeReconnect(uint64_t partyDetailsListId)
	{
		// Step 1: Pace the attempts; the address alternation across attempts covers primary and backup.
		const Tools::Timestamp now = Tools::Timestamp::UtcNow();
		if (now < _nextReconnect)
			return false;
		_nextReconnect = now + Tools::Duration::FromSeconds(int64_t{1});
		if (_reconnectAttempts % LogEveryReconnectAttempts == 0)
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

		// Step 2: Pick the address: the configured preference first, the other side on every second attempt (when a backup exists).
		bool secondary = _useSecondary;
		if (!_marketSegment.SecondaryIPAddress.empty() && (_reconnectAttempts % 2) == 1)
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
			if (_reconnectAttempts % LogEveryReconnectAttempts == 1)
				std::cout << "Reconnect to " << ip << " failed: " << error.what() << "\n";
			MarkConnectionDead();
			return false;
		}
	}

	// True while a resume's recovery is still owed messages (drains via Poll).
public:
	bool RecoveryOutstanding() const { return _batchEnd != 0; }

	// Test hook: kill the connection without a Terminate, as a network failure would, so the reconnect path can be exercised. Safe from another thread; the owner's next receive fails into the same dead-connection handling.
	void DropConnection()
	{
		_connection.Close();
		_state = SessionState::Disconnected;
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

	// Read once (bounded by the short receive timeout) and dispatch every complete message now buffered; never blocks for a specific message.
	void ReceiveAvailable()
	{
		// Step 1: One read. A timeout (-1) means nothing arrived this pass; a peer close or a read error means the connection is gone.
		ssize_t n;
		try
		{
			n = _connection.Recv(_chunk);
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
		_recvBuffer.insert(_recvBuffer.end(), _chunk.begin(), _chunk.begin() + n);

		// Step 2: Frame and dispatch every whole message now available.
		FramedMessage message{};
		while (TryFrame(std::span<const uint8_t>(_recvBuffer).subspan(_consumed), message))
		{
			LogRecv(stamp, message);
			Dispatch(message);
			_consumed += message.TotalLength;
		}

		// Step 3: Reclaim the buffer once everything in it has been consumed.
		if (_consumed == _recvBuffer.size())
		{
			_recvBuffer.clear();
			_consumed = 0;
		}
	}

	// Send a heartbeat once half the keep-alive interval has elapsed since our last send; CME terminates a session silent for two intervals.
	void MaybeSendKeepAlive()
	{
		// Step 1: Only meaningful once the session is open — keep-alives run through recovery too.
		if (!IsSessionOpen())
			return;

		// Step 2: Send at half the interval, so we are always comfortably inside it.
		const Tools::Duration halfInterval = Tools::Duration::FromMilliseconds(static_cast<int64_t>(_ilink3Config.KeepAliveIntervalMs) / 2);
		if (Tools::Timestamp::UtcNow() - _lastSend >= halfInterval)
			SendKeepAlive();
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
		_consumed = 0;
	}

	// Ask for the next slice of missed messages, or finish the recovery; CME serves one bounded request at a time, so each batch's last message triggers the next.
	void RequestNextRetransmitBatch()
	{
		if (_recoverNextFrom >= _recoverEnd)
		{
			_batchEnd = 0;
			_state = SessionState::Established;
			std::cout << "Recovery complete; session ready for orders.\n";
			FlushHoldback();
			return;
		}
		const uint32_t count = std::min(_recoverEnd - _recoverNextFrom, RetransmitBatchLimit);
		SendFramed(EncodeRetransmitRequest(_uuid, _recoverNextFrom, static_cast<uint16_t>(count), _sendBuffer));
		_batchEnd = _recoverNextFrom + count;
		_recoverNextFrom = _batchEnd;
	}

	// Deliver the new messages that waited behind the recovery — oldest first, counted and persisted one by one, as if they had just arrived.
	void FlushHoldback()
	{
		size_t consumed = 0;
		FramedMessage message{};
		while (TryFrame(std::span<const uint8_t>(_holdback).subspan(consumed), message))
		{
			if (BusinessMessage)
				BusinessMessage(message);
			++_inboundSeqNo;
			PersistSequences();
			consumed += message.TotalLength;
		}
		_holdback.clear();
	}

	// Mirror the sequence counters into the persistent store; callers persist BEFORE the message reaches the wire, so a crash replays as a benign gap (NotApplied resolves it) rather than a duplicate number that kills the session.
	void PersistSequences()
	{
		if (!_sessionStore.IsOpen())
			return;
		_sessionStore.State().OutboundSeqNo = _outboundSeqNo;
		_sessionStore.State().InboundSeqNo = _inboundSeqNo;
	}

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
				// CME saw a gap in OUR numbering (messages recorded as sent that never reached the wire); we never re-send, so a Sequence with our current next number tells CME to accept the gap.
				std::cout << "CME NotApplied (filling the gap): " << message.As<NotApplied>()->ToString() << "\n";
				SendKeepAlive();
				break;
			}
			case Retransmission::TemplateId:
			{
				// CME granting a retransmit request (recovered messages follow); the grant is authoritative about what will actually replay, so a short grant shrinks the batch rather than waiting forever.
				const Retransmission* grant = message.As<Retransmission>();
				std::cout << "CME Retransmission: " << grant->ToString() << "\n";
				const uint32_t grantEnd = grant->FromSeqNo + grant->MsgCount;
				if (_batchEnd != 0 && grantEnd != _batchEnd)
				{
					// A grant short of the request means part of the replay will never come — drop and raise it so recovery retries from scratch rather than reaching Established with a hole.
					MarkConnectionDead();
					throw std::runtime_error("Recovery batch granted short of the request: " + grant->ToString());
				}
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
				// A business message. Its leading number tells a recovery replay (below the resume point) from new flow: replays deliver at once and are never counted (the counter jumped past them at logon), the one finishing a batch asks for the next, and new messages landing mid-recovery wait uncounted in the holdback so a crash re-recovers them.
				uint32_t sequenceNumber = 0;
				std::memcpy(&sequenceNumber, message.Body, sizeof(sequenceNumber));
				if (_replayBelowSeq != 0 && sequenceNumber < _replayBelowSeq)
				{
					if (BusinessMessage)
						BusinessMessage(message);
					if (_batchEnd != 0 && sequenceNumber + 1 >= _batchEnd)
						RequestNextRetransmitBatch();
				}
				else if (RecoveryOutstanding())
				{
					const uint8_t* frame = message.Body - MessagePrefixLength;
					_holdback.insert(_holdback.end(), frame, frame + message.TotalLength);

					// A recovery CME never finishes must not grow the holdback without bound: drop and raise it so recovery retries from scratch rather than damming here (the held messages are uncounted, so the retry re-recovers them).
					if (_holdback.size() > HoldbackLimitBytes)
					{
						MarkConnectionDead();
						throw std::runtime_error("Recovery stalled with " + std::to_string(_holdback.size()) + " bytes held back; retrying the session.");
					}
				}
				else
				{
					if (BusinessMessage)
						BusinessMessage(message);
					++_inboundSeqNo;
					PersistSequences();
				}
				break;
			}
		}
	}

	// Log a received message, strictly after it has been framed.
	void LogRecv(int64_t stamp, const FramedMessage& message)
	{
		if (_cmeLogger != nullptr)
			_cmeLogger->Log(Direction::Recv, stamp, 0, std::span<const uint8_t>(_recvBuffer.data() + _consumed, message.TotalLength));
	}

	// Blocking wait for the next single message during logon (a few timeouts, then give up).
	bool ReceiveMessage(FramedMessage& message)
	{
		// Step 1: Try to frame, reading more only when needed.
		for (int attempt = 0; attempt < 5; ++attempt)
		{
			if (TryFrame(std::span<const uint8_t>(_recvBuffer).subspan(_consumed), message))
			{
				LogRecv(Tools::Timestamp::UtcNow().NanosSinceEpoch, message);
				_consumed += message.TotalLength;
				return true;
			}
			ssize_t n;
			try
			{
				n = _connection.Recv(_chunk);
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
			_recvBuffer.insert(_recvBuffer.end(), _chunk.begin(), _chunk.begin() + n);
		}
		return false;
	}

	// Print a decoded reject/unexpected reply during logon.
	void ReportUnexpected(const char* stage, const FramedMessage& message)
	{
		std::cout << stage << " got unexpected reply " << ToObjectType(message.TemplateId) << "\n";
	}
};

// The kernel-socket form: bring-up, certification, and every environment reached over an ordinary network path.
using MarketSegmentGateway = BasicMarketSegmentGateway<TcpConnection>;

} // namespace ILink3
