#pragma once

// The FIXP session layer of one connection to one CME market-segment gateway: the session id and
// the two sequence streams, logon and logoff, the keep-alive clock, recovery of what CME published
// while we were away, and the dispatch that keeps session-layer traffic here and hands business
// messages to the owner strictly in order. It rides a framed transport, takes its decisions about
// when and where to bind from the connection policy, and lends its sequenced streams to the business
// layer above it, which stamps and sends the orders. One thread owns it. Given a session directory it
// is persistent: CME expects one session id per trading week, so a restart resumes the same session —
// counters carry on, and messages CME published while we were away are recovered by retransmission
// at logon.
//
// When CME forgets a session (a Terminate with a reset code), the next logon negotiates a new id, and
// CME's acknowledgment names the previous id and the last number it sent under it. CME keeps the
// week's messages under every id it used, so whatever the forgotten session still owed us is asked
// for under that id and replayed first — in order, 2500 at a time, held until each turn comes — and
// only then is the current stream served, as the Session Layer pages prescribe. The same holds at the
// start of a week, when CME publishes for us under its default id 0 before the first binding.

#include "ConnectionPolicy.hpp"
#include "FramedTransport.hpp"
#include "ILink3Config.hpp"
#include "ILink3Sbe.hpp"
#include "InboundStream.hpp"
#include "KeepAliveClock.hpp"
#include "SentRequestRing.hpp"
#include "SessionErrorCodes.hpp"
#include "SessionStore.hpp"
#include "Wire.hpp"
#include "Timestamp.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <functional>
#include <iostream>
#include <span>
#include <stdexcept>
#include <string>

namespace ILink3
{

// Where a session is in its lifecycle.
enum class SessionState : uint8_t
{
	Disconnected = 0,   // no connection
	Connected = 1,      // network connected, not yet logged in
	Recovering = 2,     // logged in, still replaying missed messages; NOT yet ready for orders
	Established = 3,    // logged in and caught up; the sequenced session is open for orders
};

template <typename Connection>
class SessionLayer
{
public:
	// ---- events (wired by the owner) ----
	// Called for each received business message; session-layer messages are handled internally and never reach here.
	std::function<void(const FramedMessage&)> BusinessMessage;
	// An order request CME never received (a NotApplied named its outbound number); the owner fails it — the exchange holds nothing for it.
	std::function<void(uint64_t orderRequestId)> RequestNotApplied;

private:
	const ILink3Config& _ilink3Config;
	const MarketSegment& _marketSegment;
	FramedTransport<Connection> _transport;
	ConnectionPolicy _policy;
	KeepAliveClock _keepAlive;
	InboundStream _inbound;            // the current session's stream from CME
	SentRequestRing _sentRequests;     // what rode each outbound number, for a NotApplied
	SessionStore _sessionStore;        // when open, the session id and counters survive restarts
	SessionState _state = SessionState::Disconnected;
	uint64_t _uuid = 0;                // this session's id; the same value signs both logon messages
	uint32_t _outboundSeqNo = 1;       // next business message number we will send
	Tools::Timestamp _lastReset;       // when CME last said it had forgotten the stored session; zero if never. A reset wipes the week's party registration too, so the owner registers afresh after it
	std::string _lastAttemptFailure;   // why the last binding attempt failed, for the owner's alert; empty once bound

	// The session before this one, to recover from first: its id and its stream — the next number we were owed under it, and, once CME's acknowledgment has said, one past the last number CME sent under it. A next number of 0 means no previous session is remembered.
	uint64_t _previousUuid = 0;
	InboundStream _previousInbound;

public:
	// A session on one market segment's gateways; a session directory makes it persistent (a restart resumes the same session), otherwise every logon starts fresh.
	SessionLayer(const ILink3Config& ilink3Config, const MarketSegment& marketSegment, CmeLogger* cmeLogger, GatewayAddress preferredAddress, const std::filesystem::path& sessionDirectory)
		: _ilink3Config(ilink3Config), _marketSegment(marketSegment), _transport(cmeLogger), _policy(preferredAddress)
	{
		_previousInbound.Reset(0);
		if (!sessionDirectory.empty())
			_sessionStore.Open(sessionDirectory, marketSegment.MarketSegmentID);
	}

	// ---- what the owner reads ----
	SessionState State() const { return _state; }

	// The FIXP session is logged in — whether or not it has finished replaying missed messages. Session-layer traffic (keep-alives, retransmit requests, a polite Terminate) is valid here; strategy orders are not (they wait for Established).
	bool IsOpen() const { return _state == SessionState::Recovering || _state == SessionState::Established; }

	int32_t MarketSegmentId() const { return _marketSegment.MarketSegmentID; }
	uint64_t Uuid() const { return _uuid; }

	// When the last message left: the moment the transport accepted its final byte (a breath after the wire under kernel bypass).
	Tools::Timestamp LastSendTimestamp() const { return _keepAlive.LastSend(); }

	// The order just sent was triggered by a packet the adapter stamped: its tick to trade is recorded when the adapter's transmit stamp comes in.
	void NoteOrderTrigger(Tools::Timestamp triggerTimestamp) { _transport.NoteOrderTrigger(triggerTimestamp); }

	// When CME last said it had forgotten the stored session (zero if never): the week's party registration died with it, so the owner registers afresh before the first order after it.
	Tools::Timestamp LastResetAt() const { return _lastReset; }

	// True while messages CME has published are still owed to the owner (drains via Poll): the current stream's, or the previous session's being replayed ahead of it.
	bool IsClientBehindExchangeInboundSeqNum() const { return _inbound.IsClientBehindExchange() || IsRecoveringPreviousSession(); }

	// True while the previous session's stream is still being replayed; the current stream waits until it is done.
	bool IsRecoveringPreviousSession() const { return _previousInbound.IsClientBehindExchange(); }

	// Why the last binding attempt failed, for the owner's alert; empty once bound.
	const std::string& LastAttemptFailure() const { return _lastAttemptFailure; }
	void NoteAttemptFailure(const std::string& failure) { _lastAttemptFailure = failure; }

	// The connection policy's view: the hold and its reason, the addresses, the next attempt.
	const ConnectionPolicy& Policy() const { return _policy; }

	// The address text of one of the segment's two gateways.
	const std::string& AddressOf(GatewayAddress gatewayAddress) const { return gatewayAddress == GatewayAddress::Backup ? _marketSegment.SecondaryIPAddress : _marketSegment.PrimaryIPAddress; }

	// Copy the session page to its disk mirror: the owner's shutdown, after the session is closed.
	void MirrorSession() { _sessionStore.Mirror(); }

	// Shorten the receive time limit once logged on, so a quiet connection never stalls a loop serving this gateway alongside other work.
	void SetNonBlocking() { _transport.SetNonBlocking(); }

	// ---- lifecycle: connect, log on, close ----
	// Open the network connection to this segment's gateway on the address the policy has chosen (the configured preference until a binding or a refusal says otherwise); the caller logs on next. The direct path for the certification programs; the owner's serving loop goes through Dial.
	void Connect()
	{
		_policy.NoteAttemptStarted(Tools::Timestamp::UtcNow());
		_transport.Connect(AddressOf(_policy.CurrentAddress()), _ilink3Config.Port);
		_state = SessionState::Connected;
	}

	// Log in once, now: a persistent session resumes the week's (Negotiate only on first use of an id, then recovery after the EstablishmentAck) unless CME has said it forgot that session; an ephemeral one starts fresh. One Negotiate and one Establish at most, each awaited as the Session Layer page says (two keep-alive intervals for the Negotiate, one for the Establish) — CME's answer, or its silence, sets the policy for the next attempt rather than being retried here. True once the sequenced session is open.
	bool Logon()
	{
		// Step 1: Adopt the session identity: the stored one if it belongs to this trading week, else a fresh one (both streams from 1); with it, the previous session's stream to recover from first, as the page remembers it.
		const bool isResuming = _sessionStore.IsOpen() && _sessionStore.IsSameWeek() && _sessionStore.State().Uuid != 0;
		uint32_t inboundClientNextSeqNo = 1;
		if (isResuming)
		{
			_uuid = _sessionStore.State().Uuid;
			_outboundSeqNo = _sessionStore.State().OutboundSeqNo;
			inboundClientNextSeqNo = _sessionStore.State().InboundSeqNo;
			std::cout << "Resuming session " << _uuid << " (outbound " << _outboundSeqNo << ", inbound " << inboundClientNextSeqNo << ").\n";
		}
		else
		{
			_uuid = NewUuid();
			_outboundSeqNo = 1;
			if (_sessionStore.IsOpen())
				_sessionStore.BeginWeek(_uuid);
		}
		_inbound.Reset(inboundClientNextSeqNo);
		if (_sessionStore.IsOpen())
		{
			_previousUuid = _sessionStore.State().PreviousUuid;
			_previousInbound.Reset(_sessionStore.State().PreviousInboundSeqNo);
			_previousInbound.OnExchangeNextSeqNo(_sessionStore.State().PreviousExchangeNextSeqNo);
		}

		// Step 2: Negotiate only once per session id: a resumed id CME already confirmed skips straight to Establish.
		const int keepAliveReads = std::max(1, static_cast<int>(_ilink3Config.KeepAliveIntervalMs / 1000));
		FramedMessage message{};
		if (!isResuming || _sessionStore.State().Negotiated == 0)
		{
			SendFramed(EncodeNegotiate(_ilink3Config, _uuid, RequestTimestampUtcNow(), _transport.SendBuffer()));
			if (!ReceiveMessage(message, 2 * keepAliveReads))
				return OnLogonSilence("Negotiate");
			if (message.TemplateId != NegotiationResponse::TemplateId)
				return OnLogonRefusal("Negotiate", message);
			if (_sessionStore.IsOpen())
				_sessionStore.State().Negotiated = 1;
		}

		// Step 3: Establish carrying our next outbound number; anything but an EstablishmentAck ends this attempt.
		SendFramed(EncodeEstablish(_ilink3Config, _uuid, RequestTimestampUtcNow(), _outboundSeqNo, _transport.SendBuffer()));
		if (!ReceiveMessage(message, keepAliveReads))
			return OnLogonSilence("Establish");
		if (message.TemplateId != EstablishmentAck::TemplateId)
			return OnLogonRefusal("Establish", message);
		const EstablishmentAck* establishmentAck = message.As<EstablishmentAck>();
		_keepAlive.OnReceived(Tools::Timestamp::UtcNow());
		OnBound(establishmentAck->FaultToleranceIndicator);

		// Step 4: The ack names CME's next number, and the last number it sent under the previous session: anything the previous session still owed us is recovered first, then anything between our cursor and CME's next number, and the session stays Recovering — logged in but not yet ready for orders — until all of it has been delivered.
		_state = SessionState::Established;
		_inbound.OnExchangeNextSeqNo(establishmentAck->NextSeqNo);
		BeginPreviousSessionRecovery(establishmentAck->PreviousUUID, establishmentAck->PreviousSeqNo);
		TryDeliverOutOfOrderBusinessMessages();
		PersistSequences();
		return IsOpen();   // the first retransmit request can find the connection dead
	}

	// Close the session cleanly. FIXP terminates in pairs — send ours, then wait for CME's so the venue records a completed close rather than a vanished socket. Messages still in flight are dispatched as usual on the way, so a last fill is never dropped. Bounded: a dead peer must not stall a shutdown.
	void Disconnect(const std::string& reason = "normal", std::chrono::milliseconds terminateReplyTimeout = std::chrono::milliseconds(2000))
	{
		// Step 1: If a session is open, send a Terminate so CME closes its side tidily.
		if (IsOpen())
		{
			SendFramed(EncodeTerminate(_uuid, reason, _transport.SendBuffer()));

			// Step 2: Wait for CME's Terminate until the time runs out or the connection drops; anything arriving first goes through the usual dispatch, and a failure handling it must not skip the close.
			const std::chrono::steady_clock::time_point deadline = std::chrono::steady_clock::now() + terminateReplyTimeout;
			bool confirmed = false;
			FramedMessage message{};
			while (!confirmed && _state != SessionState::Disconnected && std::chrono::steady_clock::now() < deadline)
			{
				if (!ReceiveMessage(message))
					continue;
				if (message.TemplateId == Terminate::TemplateId)
				{
					confirmed = true;
					std::cout << "CME Terminate (close confirmed): " << message.As<Terminate>()->ToString() << "\n";
					continue;
				}
				try
				{
					Dispatch(message);
				}
				catch (const std::exception& error)
				{
					std::cout << "Segment " << MarketSegmentId() << " while closing: " << error.what() << "\n";
				}
			}
			if (!confirmed)
				std::cout << "Segment " << MarketSegmentId() << ": no Terminate from CME within " << terminateReplyTimeout.count() << " ms; closing anyway.\n";
		}

		// Step 3: Drop the connection and reset state.
		_transport.Close();
		_state = SessionState::Disconnected;
	}

	// Test hook: kill the connection without a Terminate, as a network failure would, so the reconnect path can be exercised. Safe from another thread; the owner's next receive fails into the same dead-connection handling.
	void DropConnection()
	{
		_transport.Sever();
		_state = SessionState::Disconnected;
	}

	// ---- binding attempts, under the policy ----
	// May a binding attempt be made now: none on hold, none before the pause runs out.
	bool MayAttempt(Tools::Timestamp now) const { return _policy.MayAttempt(now); }

	// One attempt's dial: connect on the address the policy chooses for it; false, the policy told, when no gateway answered. The caller logs on next. `now` is the owner's clock, so a test can run a week of attempts in a moment.
	bool Dial(Tools::Timestamp now)
	{
		// Step 1: The address: the primary — or, once per outage, after a bound primary has refused or stayed silent enough times in a row without CME having terminated us, the other, in case CME promoted it.
		if (_policy.BeginAttempt(now, !AddressOf(OtherAddress(_policy.PrimaryAddress())).empty()))
			std::cout << "Segment " << MarketSegmentId() << ": the " << AddressName(_policy.PrimaryAddress()) << " has not answered " << _policy.PrimaryFailures() << " attempts; probing the " << AddressName(_policy.CurrentAddress()) << " once in case CME promoted it.\n";

		// Step 2: Connect; a refusal at the transport sets the pause and the address for the next attempt.
		std::cout << "Segment " << MarketSegmentId() << ": binding on the " << AddressName(_policy.CurrentAddress()) << " address " << AddressOf(_policy.CurrentAddress()) << "...\n";
		try
		{
			Connect();
		}
		catch (const std::exception& error)
		{
			OnTransportFailure(error.what());
			return false;
		}
		return true;
	}

	// Drain the recovery replay after a binding, for up to `limit`, so the exchange's view of our working orders has landed before anything new happens.
	void DrainRecovery(Tools::Duration limit)
	{
		const Tools::Timestamp deadline = Tools::Timestamp::UtcNow() + limit;
		while (IsOpen() && IsClientBehindExchangeInboundSeqNum() && Tools::Timestamp::UtcNow() < deadline)
			Poll();
	}

	// The owner found this binding on a backup instance (CME refused a business message as not supported there): leave it politely, and dial the other address next — the one CME has made the primary.
	void AbandonBackupInstance()
	{
		std::cout << "Segment " << MarketSegmentId() << ": bound to a backup instance on the " << AddressName(_policy.CurrentAddress()) << " address; leaving it for the " << AddressName(OtherAddress(_policy.CurrentAddress())) << ".\n";
		Disconnect("bound to a backup instance");
		_policy.OnAbandonedBackupInstance(Tools::Timestamp::UtcNow());
	}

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

	// ---- the sequenced streams, lent to the business layer ----
	// The number the next sequenced message will carry.
	uint32_t NextOutboundSeqNo() const { return _outboundSeqNo; }

	// The buffer every outbound message is encoded into before it is sent.
	std::span<uint8_t> SendBuffer() { return _transport.SendBuffer(); }

	// Send the sequenced business message in the send buffer, stamped with the next outbound number: record what request (0 = none) rides that number, advance past it, persist, then send — in that order, so a crash replays as a benign gap (NotApplied resolves it) rather than a duplicate number that kills the session.
	void SendSequenced(size_t length, uint64_t orderRequestId)
	{
		_sentRequests.Record(_outboundSeqNo, orderRequestId);
		++_outboundSeqNo;
		PersistSequences();
		SendFramed(length);
	}

	// Send a Sequence(506) carrying our next outbound number: the keep-alive, the answer to CME's lapsed ping, the gap fill after a NotApplied, and the certification scripts' own exchanges — one message, one sender.
	void SendSequence(KeepAliveLapsed lapsed = KeepAliveLapsed::NotLapsed) { SendFramed(EncodeSequence(_uuid, _outboundSeqNo, _transport.SendBuffer(), lapsed)); }

	// Blocking wait for the next single message, up to `reads` bounded reads (a second each while logging on), then give up; a dead connection marks the session down.
	bool ReceiveMessage(FramedMessage& message, int reads = 5)
	{
		switch (_transport.WaitForMessage(message, reads))
		{
			case FramedTransport<Connection>::Receipt::Message: return true;
			case FramedTransport<Connection>::Receipt::Silence: return false;
			case FramedTransport<Connection>::Receipt::Dead: MarkConnectionDead(); return false;
		}
		return false;
	}

	// The owner has been given the business message owed next (received directly, outside the dispatch): the cursor moved past it and persisted.
	void AdvanceInbound() { Advance(_inbound); }

	// The connection is gone: close it, mark the session down, and tell the policy.
	void MarkConnectionDead()
	{
		_transport.Close();
		_state = SessionState::Disconnected;
		_policy.OnDropped(Tools::Timestamp::UtcNow());
	}

private:
	// Send a framed message (already in the send buffer); a dead connection marks the session down, and any send restarts the keep-alive clock.
	void SendFramed(size_t length)
	{
		const Tools::Timestamp sentAt = _transport.Send(length);
		if (sentAt.NanosSinceEpoch == 0)
		{
			MarkConnectionDead();
			return;
		}
		_keepAlive.OnSent(sentAt);
	}

	// Read once (bounded by the short receive timeout) and dispatch every complete message now buffered; never blocks for a specific message. Each is consumed before it is dispatched: an owner may raise from a callback to reach the alerts, and the message must not be dispatched again on the next poll.
	void ReceiveAvailable()
	{
		Tools::Timestamp stamp;
		switch (_transport.Read(stamp))
		{
			case FramedTransport<Connection>::ReadOutcome::Dead: MarkConnectionDead(); return;
			case FramedTransport<Connection>::ReadOutcome::Data: _keepAlive.OnReceived(stamp); break;
			case FramedTransport<Connection>::ReadOutcome::Nothing: break;
		}
		FramedMessage message{};
		while (_transport.TakeMessage(stamp.NanosSinceEpoch, message))
			Dispatch(message);
		_transport.PollTransmitStamps();
	}

	// What the keep-alive clock says is due: the heartbeat, the lapsed ping, or — after two silent intervals — the Terminate (error 20) and the drop, leaving the owner's reconnect path to bring the session back.
	void MaybeSendKeepAlive()
	{
		// Step 1: Only meaningful once the session is open — keep-alives run through recovery too.
		if (!IsOpen())
			return;
		const Tools::Duration interval = Tools::Duration::FromMilliseconds(static_cast<int64_t>(_ilink3Config.KeepAliveIntervalMs));

		// Step 2: Send what is due.
		switch (_keepAlive.Check(Tools::Timestamp::UtcNow(), interval))
		{
			case KeepAliveClock::Due::Terminate:
				std::cout << "CME silent for two keep-alive intervals; terminating the binding (error 20).\n";
				SendFramed(EncodeTerminate(_uuid, "keep alive interval lapsed", _transport.SendBuffer(), static_cast<uint16_t>(TerminateErrorCode::KeepAliveIntervalLapsed)));
				MarkConnectionDead();
				return;
			case KeepAliveClock::Due::SequenceLapsed:
				SendSequence(KeepAliveLapsed::Lapsed);
				return;
			case KeepAliveClock::Due::Sequence:
				SendSequence(KeepAliveLapsed::NotLapsed);
				return;
			case KeepAliveClock::Due::Nothing:
				return;
		}
	}

	// ---- what each outcome of a binding attempt means for the next ----
	// The attempt reached no gateway (the transport refused or timed out): a primary that keeps refusing earns the one probe of the other address.
	void OnTransportFailure(const std::string& what)
	{
		_lastAttemptFailure = std::string(AddressName(_policy.CurrentAddress())) + " " + AddressOf(_policy.CurrentAddress()) + " unreachable: " + what;
		MarkConnectionDead();
		_policy.OnNoAnswer(Tools::Timestamp::UtcNow());
		std::cout << "Segment " << MarketSegmentId() << ": " << _lastAttemptFailure << "; next binding attempt in " << _policy.LastPauseSeconds() << " s.\n";
	}

	// A logon message went unanswered, or the connection died waiting: counts like a refusal at the transport.
	bool OnLogonSilence(const char* stage)
	{
		_lastAttemptFailure = std::string("no answer to ") + stage + " on the " + AddressName(_policy.CurrentAddress()) + " address";
		MarkConnectionDead();
		_policy.OnNoAnswer(Tools::Timestamp::UtcNow());
		std::cout << "Segment " << MarketSegmentId() << ": " << _lastAttemptFailure << "; next binding attempt in " << _policy.LastPauseSeconds() << " s.\n";
		return false;
	}

	// CME answered a logon message with something other than its acknowledgment: read the code, set the policy for the next attempt, and end this one.
	bool OnLogonRefusal(const char* stage, const FramedMessage& message)
	{
		std::cout << "Segment " << MarketSegmentId() << ": " << stage << " got " << ToObjectType(message.TemplateId) << ": " << ToJsonLine(message.TemplateId, message.Body) << "\n";
		_lastAttemptFailure = std::string(stage) + " got " + std::string(ToObjectType(message.TemplateId));
		MarkConnectionDead();
		if (message.TemplateId == Terminate::TemplateId)
		{
			const uint16_t errorCode = message.As<Terminate>()->ErrorCodes;
			_lastAttemptFailure = std::string(stage) + " got Terminate " + ToText<TerminateErrorCode>(errorCode);
			OnTerminateCode(errorCode);
			// CME already holds this id as negotiated — its response never reached us — so the next attempt establishes without negotiating, rather than repeating a Negotiate it will refuse again.
			if (errorCode == static_cast<uint16_t>(TerminateErrorCode::AlreadyNegotiated) && _sessionStore.IsOpen() && _sessionStore.State().Uuid == _uuid)
			{
				_sessionStore.State().Negotiated = 1;
				std::cout << "Segment " << MarketSegmentId() << ": CME already holds session " << _uuid << " as negotiated; the next attempt establishes without negotiating.\n";
			}
		}
		else if (message.TemplateId == NegotiationReject::TemplateId)
		{
			const uint16_t errorCode = message.As<NegotiationReject>()->ErrorCodes;
			const std::string reject = "NegotiationReject " + ToText<NegotiationRejectErrorCode>(errorCode);
			_lastAttemptFailure = std::string(stage) + " got " + reject;
			OnRejectVerdict(_policy.OnNegotiationReject(errorCode, reject), reject);
		}
		else if (message.TemplateId == EstablishmentReject::TemplateId)
		{
			const uint16_t errorCode = message.As<EstablishmentReject>()->ErrorCodes;
			const std::string reject = "EstablishmentReject " + ToText<EstablishmentRejectErrorCode>(errorCode);
			_lastAttemptFailure = std::string(stage) + " got " + reject;
			OnRejectVerdict(_policy.OnEstablishmentReject(errorCode, reject), reject);
		}
		_policy.OnRefusalEnded(Tools::Timestamp::UtcNow());
		std::cout << "Segment " << MarketSegmentId() << ": next binding attempt in " << _policy.LastPauseSeconds() << " s.\n";
		return false;
	}

	// A Terminate's code, looked up in CME's table: the port closure ends attempts; a reset code means CME has forgotten the stored session and a new id is needed; the rest only end this binding.
	void OnTerminateCode(uint16_t errorCode)
	{
		const std::string terminate = "Terminate " + ToText<TerminateErrorCode>(errorCode);
		switch (_policy.OnTerminateCode(errorCode, terminate))
		{
			case TerminateVerdict::PortClosed:
				std::cout << "Segment " << MarketSegmentId() << ": CME closed the port (" << terminate << "); no further attempts until the Global Command Center reopens it and the server is restarted.\n";
				return;
			case TerminateVerdict::SessionReset:
				ForgetSession(terminate);
				return;
			case TerminateVerdict::EndsBinding:
				return;
		}
	}

	// What a reject's code meant, for the log: a designated-backup code says the address dialled is the backup, so the other is the primary; an identity refusal ends attempts.
	void OnRejectVerdict(RejectVerdict verdict, const std::string& reject)
	{
		if (verdict == RejectVerdict::DesignatedBackup)
			std::cout << "Segment " << MarketSegmentId() << ": " << reject << ": the " << AddressName(_policy.CurrentAddress()) << " address is CME's backup; the " << AddressName(_policy.PrimaryAddress()) << " is the primary.\n";
		else if (verdict == RejectVerdict::IdentityRefusal)
			std::cout << "Segment " << MarketSegmentId() << ": CME refused our identity or settings (" << reject << "); no further attempts until the configuration changes and the server is restarted.\n";
	}

	// CME no longer knows the stored session: forget it, so the next attempt negotiates a fresh id, and note when, since the week's party registration died with it. What this session still owed us becomes the stream to recover first under the next id.
	void ForgetSession(const std::string& terminate)
	{
		std::cout << "Segment " << MarketSegmentId() << ": CME has forgotten session " << _uuid << " (" << terminate << "); the next attempt starts a new one.\n";
		if (IsRecoveringPreviousSession())
			std::cout << "Segment " << MarketSegmentId() << ": previous session " << _previousUuid << " still owed " << PreviousRange() << "; it is superseded, since CME names only the one session before the next.\n";
		_previousUuid = _uuid;
		_previousInbound.Reset(_inbound.ClientNextSeqNo());
		if (_sessionStore.IsOpen())
			_sessionStore.Forget();
		_uuid = 0;
		_lastReset = Tools::Timestamp::UtcNow();
	}

	// Bound: the policy's counters start over on the address that answered, which is the primary from here.
	void OnBound(FTI faultToleranceIndicator)
	{
		_lastAttemptFailure.clear();
		if (_policy.OnBound())
			std::cout << "Segment " << MarketSegmentId() << ": the " << AddressName(_policy.CurrentAddress()) << " address answered as the primary; CME has promoted it.\n";
		if (faultToleranceIndicator == FTI::Backup)
			std::cout << "Segment " << MarketSegmentId() << ": acknowledged as a backup connection; business messages will be refused until the owner leaves it.\n";
	}

	// ---- protocol rules: the previous session's stream, recovered first ----
	// CME's acknowledgment of a new session names the previous id and the last number it sent under it. Whatever the session remembered still owed us, up to that number, is recovered first — in full, before the current stream is served. A recovery the last run left unfinished carries on from the page, whatever the acknowledgment names. CME names the latest session it sent a business message under and passes over an empty one (New Release, 2026-11-04: every skipped id had nothing from CME, every named id had something), so an id other than the remembered one means the remembered session has nothing to recover.
	void BeginPreviousSessionRecovery(uint64_t previousUuid, uint32_t previousSeqNo)
	{
		if (_previousInbound.ClientNextSeqNo() == 0)
			return;
		if (IsRecoveringPreviousSession())
		{
			std::cout << "Segment " << MarketSegmentId() << ": resuming previous session " << _previousUuid << "'s recovery of " << PreviousRange() << ".\n";
			return;
		}
		if (previousUuid != _previousUuid)
		{
			std::cout << "Segment " << MarketSegmentId() << ": CME names " << previousUuid << " as the session before this one, not " << _previousUuid << " as remembered; nothing to recover from it.\n";
			ForgetPreviousSession();
			return;
		}
		if (previousSeqNo < _previousInbound.ClientNextSeqNo())
		{
			std::cout << "Segment " << MarketSegmentId() << ": nothing owed under previous session " << _previousUuid << " (CME last sent " << previousSeqNo << "; everything before " << _previousInbound.ClientNextSeqNo() << " was delivered).\n";
			ForgetPreviousSession();
			return;
		}
		_previousInbound.OnExchangeNextSeqNo(previousSeqNo + 1);
		std::cout << "Segment " << MarketSegmentId() << ": CME sent up to " << previousSeqNo << " under previous session " << _previousUuid << "; " << PreviousRange() << " is owed and is recovered first, ahead of the current stream.\n";
	}

	// Nothing more to recover from the session before this one.
	void ForgetPreviousSession()
	{
		_previousUuid = 0;
		_previousInbound.Reset(0);
	}

	// What the previous session still owes, for the log.
	std::string PreviousRange() const { return "[" + std::to_string(_previousInbound.ClientNextSeqNo()) + ".." + std::to_string(_previousInbound.ExchangeNextSeqNo()) + ")"; }

	// CME will not replay the rest of the previous session's stream: what was not recovered is given up, the current stream is served, and the owner is told — a fill may be in what was lost — without ending the binding.
	void AbandonPreviousSessionRecovery(const std::string& reason)
	{
		const std::string what = "Segment " + std::to_string(MarketSegmentId()) + ": " + reason + "; previous session " + std::to_string(_previousUuid) + "'s " + PreviousRange() + " is not recovered (a fill in it would be missing: reconcile positions)";
		ForgetPreviousSession();
		PersistSequences();
		TryDeliverOutOfOrderBusinessMessages();
		throw std::runtime_error(what);
	}

	// The stream a business message belongs to, by the session id it carries: the current one, or the previous one being replayed; none for any other.
	InboundStream* StreamOf(uint64_t uuid)
	{
		if (uuid == _uuid)
			return &_inbound;
		if (IsRecoveringPreviousSession() && uuid == _previousUuid)
			return &_previousInbound;
		return nullptr;
	}

	// ---- protocol rules: in-order delivery and retransmit recovery ----
	// The owner has been given the number a stream owed next: the cursor moved past it and persisted.
	void Advance(InboundStream& inbound)
	{
		inbound.Advance();
		PersistSequences();
	}

	// Hand one business message to the owner, the cursor moved past it and persisted first: an owner that raises from its handler has still been given the message, and must not be given it again by the next retransmit (a crash resumes from exactly what the owner has seen).
	void DeliverBusinessMessage(InboundStream& inbound, const FramedMessage& businessMessage)
	{
		Advance(inbound);
		if (BusinessMessage)
			BusinessMessage(businessMessage);
	}

	// Deliver every held message of a stream whose turn has come.
	void DeliverHeld(InboundStream& inbound)
	{
		HeldBusinessMessage held;
		while (inbound.TakeHeld(held))
		{
			FramedMessage message{};
			TryFrame(held.Frame, message);
			message.NicTimestamp = held.NicTimestamp;
			DeliverBusinessMessage(inbound, message);
		}
	}

	// Deliver what is due and ask CME for what is still missing, one request at a time: the previous session's stream first, in full, then the current one. Called after anything that can move either number or conclude the request.
	void TryDeliverOutOfOrderBusinessMessages()
	{
		// Step 1: The previous session's stream, ahead of everything of the current one: its held replays in order, then the next batch of what is still missing.
		if (IsRecoveringPreviousSession())
		{
			DeliverHeld(_previousInbound);
			if (_previousInbound.HasRetransmitRequestOut())   // CME allows one at a time
				return;
			if (_previousInbound.IsClientBehindExchange())
			{
				SendNextGapRetransmitRequest(_previousUuid, _previousInbound);
				return;
			}
			std::cout << "Segment " << MarketSegmentId() << ": previous session " << _previousUuid << " recovered in full; serving the current stream.\n";
			ForgetPreviousSession();
			PersistSequences();
		}

		// Step 2: The current stream.
		const bool isRecovery = _state == SessionState::Recovering || _inbound.IsClientBehindExchange();
		if (!isRecovery)
			return;
		DeliverHeld(_inbound);
		if (_inbound.HasRetransmitRequestOut())
			return;
		if (!_inbound.IsClientBehindExchange())   // the client has everything the exchange has sent
		{
			if (_state == SessionState::Recovering)
			{
				_state = SessionState::Established;
				std::cout << "Recovery complete; session ready for orders.\n";
			}
			return;
		}
		SendNextGapRetransmitRequest(_uuid, _inbound);
	}

	// Ask CME for the next missing batch of a stream: from its next number, at most 2500, under the session id the numbers belong to.
	void SendNextGapRetransmitRequest(uint64_t uuid, InboundStream& inbound)
	{
		_state = SessionState::Recovering;
		const uint32_t fromSeqNo = inbound.ClientNextSeqNo();
		const uint32_t retransmitRequestEndNextSeqNum = inbound.OpenRetransmitRequest();
		std::cout << "Missing [" << fromSeqNo << ".." << retransmitRequestEndNextSeqNum << ")" << (uuid == _uuid ? std::string() : " under previous session " + std::to_string(uuid)) << "; asking CME to retransmit.\n";
		SendFramed(EncodeRetransmitRequest(_uuid, fromSeqNo, static_cast<uint16_t>(retransmitRequestEndNextSeqNum - fromSeqNo), _transport.SendBuffer(), uuid));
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
					SendSequence();
				_inbound.OnExchangeNextSeqNo(sequence->NextSeqNo);
				TryDeliverOutOfOrderBusinessMessages();
				break;
			}
			case Terminate::TemplateId:
			{
				// CME is closing the session: its code sets the policy (a port closure ends attempts, a reset means a new session id), it was CME's own act rather than a failure, so the other address is no candidate; drop our side and raise it so the alert manager hears.
				const uint16_t errorCode = message.As<Terminate>()->ErrorCodes;
				_policy.OnDroppedByCme();
				OnTerminateCode(errorCode);
				MarkConnectionDead();
				throw std::runtime_error("CME Terminate " + ToText<TerminateErrorCode>(errorCode) + ": " + message.As<Terminate>()->ToString());
			}
			case NotApplied::TemplateId:
			{
				// CME saw a gap in OUR numbering: the messages on those numbers never reached it. Each that
				// carried an order request is handed back so the router fails it — the exchange holds nothing
				// for it, and it must not be left in flight — then a Sequence with our current next number
				// tells CME to accept the gap. Nothing is ever re-sent.
				const NotApplied* notApplied = message.As<NotApplied>();
				std::cout << "CME NotApplied: " << notApplied->ToString() << "\n";
				SendSequence();   // the gap fill first: the owner may raise below, and CME must not be left repeating the NotApplied
				for (uint32_t sequenceNumber = notApplied->FromSeqNo; sequenceNumber < notApplied->FromSeqNo + notApplied->MsgCount; ++sequenceNumber)
				{
					const uint64_t orderRequestId = _sentRequests.RequestOn(sequenceNumber);
					if (orderRequestId != 0 && RequestNotApplied)
						RequestNotApplied(orderRequestId);
				}
				break;
			}
			case Retransmission::TemplateId:
			{
				// CME granting a retransmit request, named by the session id it was for: the replays follow, FromSeqNo..FromSeqNo+MsgCount-1. A grant short of the request shrinks it, so the last granted number landing concludes it and frees the next request for the rest. A grant of nothing for the current stream is a bug on one side or the other — we only ever ask for numbers below CME's own next number, and every one of those is a business message it keeps for the week — so it is treated like a reject: drop the binding and raise it, and the re-bind resyncs both numbers from CME's own EstablishmentAck rather than guessing past the range. For the previous session's stream it ends that recovery instead, the binding kept.
				const Retransmission* retransmission = message.As<Retransmission>();
				std::cout << "CME Retransmission: " << retransmission->ToString() << "\n";
				const bool forPrevious = IsRecoveringPreviousSession() && _previousInbound.HasRetransmitRequestOut() && retransmission->LastUUID == _previousUuid;
				InboundStream& inbound = forPrevious ? _previousInbound : _inbound;
				if (!inbound.OnRetransmission(retransmission->FromSeqNo, retransmission->MsgCount))
				{
					if (forPrevious)
						AbandonPreviousSessionRecovery("CME granted the retransmit request with nothing to replay");
					MarkConnectionDead();
					throw std::runtime_error("CME granted the retransmit request for [" + std::to_string(_inbound.ClientNextSeqNo()) + ".." + std::to_string(_inbound.RetransmitRequestEndNextSeqNum()) + ") with nothing to replay; re-binding to resync.");
				}
				TryDeliverOutOfOrderBusinessMessages();
				break;
			}
			case RetransmitReject::TemplateId:
			{
				// CME refused the request out (its Reason and ErrorCodes say why: over 2500, out of range, or one still in progress). For the previous session's stream that ends its recovery, the binding kept. For the current stream: drop the binding and raise it — the re-bind resyncs both numbers with CME and recovery starts over from the client's number, rather than reaching Established with the range unrecovered.
				const std::string reject = "CME RetransmitReject " + ToText<RetransmitRejectErrorCode>(message.As<RetransmitReject>()->ErrorCodes);
				if (IsRecoveringPreviousSession() && _previousInbound.HasRetransmitRequestOut())
					AbandonPreviousSessionRecovery(reject + ": " + message.As<RetransmitReject>()->ToString());
				MarkConnectionDead();
				throw std::runtime_error(reject + " for [" + std::to_string(_inbound.ClientNextSeqNo()) + ".." + std::to_string(_inbound.RetransmitRequestEndNextSeqNum()) + ") (missed messages not recovered): " + message.As<RetransmitReject>()->ToString());
			}
			default:
			{
				// A business message belongs to the stream of the session id it carries: delivered if it carries the number that stream owes next, held if it runs ahead of it, dropped if it repeats one already delivered. While the previous session's stream is being replayed, the current stream's are held too, so the owner sees the old session's messages first. Its number also moves that stream's exchange number, and the last granted number of the request out landing — delivered or held — concludes the batch and frees the next request.
				uint32_t sequenceNumber = 0;
				uint64_t uuid = 0;
				std::memcpy(&sequenceNumber, message.Body, sizeof(sequenceNumber));
				std::memcpy(&uuid, message.Body + sizeof(sequenceNumber), sizeof(uuid));
				InboundStream* inbound = StreamOf(uuid);
				if (inbound == nullptr)
				{
					std::cout << "Segment " << MarketSegmentId() << ": dropping " << ToObjectType(message.TemplateId) << " " << sequenceNumber << " under session " << uuid << ", neither the current session nor the previous one being recovered.\n";
					break;
				}
				inbound->OnExchangeNextSeqNo(sequenceNumber + 1);
				const bool waitsForPrevious = inbound == &_inbound && IsRecoveringPreviousSession();
				switch (inbound->StandingOf(sequenceNumber))
				{
					case InboundStream::Standing::Due:
						if (waitsForPrevious)
							inbound->Hold(sequenceNumber, message.Body - MessagePrefixLength, message.TotalLength, message.NicTimestamp);
						else
							DeliverBusinessMessage(*inbound, message);
						break;
					case InboundStream::Standing::Ahead:
						inbound->Hold(sequenceNumber, message.Body - MessagePrefixLength, message.TotalLength, message.NicTimestamp);
						break;
					case InboundStream::Standing::Behind:
						break;
				}
				inbound->OnNumberLanded(sequenceNumber);
				TryDeliverOutOfOrderBusinessMessages();
				break;
			}
		}
	}

	// Mirror the sequence counters into the persistent store — the current stream's and the previous session's; callers persist BEFORE the message reaches the wire, so a crash replays as a benign gap (NotApplied resolves it) rather than a duplicate number that kills the session.
	void PersistSequences()
	{
		if (!_sessionStore.IsOpen())
			return;
		StoredSession& stored = _sessionStore.State();
		stored.OutboundSeqNo = _outboundSeqNo;
		stored.InboundSeqNo = _inbound.ClientNextSeqNo();
		stored.PreviousUuid = _previousUuid;
		stored.PreviousInboundSeqNo = _previousInbound.ClientNextSeqNo();
		stored.PreviousExchangeNextSeqNo = _previousInbound.ExchangeNextSeqNo();
	}
};

} // namespace ILink3
