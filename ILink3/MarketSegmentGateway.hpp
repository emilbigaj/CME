#pragma once

// One connection to one CME market-segment gateway, from logon to logoff, as the composition of its
// layers: the session layer (the FIXP session — id, sequence streams, logon, keep-alive, recovery,
// dispatch — on a framed transport, under the connection policy) and the business layer (orders and
// party registration, stamped onto the session's sequenced stream). This class is the one face the
// owner sees: the serving loop binds through MaybeReconnect and polls; the router sends orders; the
// certification programs connect and log on directly. The class is a template on its connection type
// (kernel-socket TcpConnection for bring-up and certification, kernel-bypass ZfConnection in
// production), identical above the transport; the plain MarketSegmentGateway is the socket form.
//
// How it binds is a policy, not a retry loop. The owner asks for one attempt at a time, and only
// while the segment's schedule says there is a market to serve. The policy spaces the attempts so
// that CME's limit — the fifth invalid logon within sixty seconds closes both ports — can never be
// reached whatever answers; keeps to the address it believes is the primary, with one probe of the
// other after a bound primary has gone silent (CME promotes the backup only when the primary
// gateway fails, and refuses every logon to it otherwise); starts a new session when CME says it
// has forgotten the stored one; and stops entirely when CME closes the port or refuses our identity.

#include "BusinessLayer.hpp"
#include "ConnectionPolicy.hpp"
#include "ILink3Config.hpp"
#include "SessionLayer.hpp"
#include "TcpConnection.hpp"
#include "Timestamp.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <utility>

namespace ILink3
{

template <typename Connection>
class BasicMarketSegmentGateway
{
	// ---- fixed configuration (set once at construction) ----
	ILink3Config _ilink3Config;
	MarketSegment _marketSegment;

	// ---- the layers (owned by the single driving thread) ----
	SessionLayer<Connection> _session;
	BusinessLayer<SessionLayer<Connection>> _business;

public:
	// ---- events (wired by the owner) ----
	// Called for each received business message; session-layer messages are handled internally and never reach here.
	std::function<void(const FramedMessage&)>& BusinessMessage = _session.BusinessMessage;
	// An order request CME never received (a NotApplied named its outbound number); the owner fails it — the exchange holds nothing for it.
	std::function<void(uint64_t orderRequestId)>& RequestNotApplied = _session.RequestNotApplied;

	// ---- lifecycle: construct, connect, log on, close ----
	// Build a gateway for one market segment; a session directory makes it persistent (a restart resumes the same session), otherwise every logon starts fresh.
	BasicMarketSegmentGateway(const ILink3Config& ilink3Config, int32_t marketSegmentId, CmeLogger* cmeLogger, bool useSecondary = false, const std::filesystem::path& sessionDirectory = {})
		: _ilink3Config(ilink3Config), _marketSegment(ResolveMarketSegment(ilink3Config, marketSegmentId)), _session(_ilink3Config, _marketSegment, cmeLogger, useSecondary ? GatewayAddress::Backup : GatewayAddress::Primary, sessionDirectory), _business(_session, _ilink3Config)
	{
	}

	// The layers hold references into this object: it stays where it was built.
	BasicMarketSegmentGateway(const BasicMarketSegmentGateway&) = delete;
	BasicMarketSegmentGateway& operator=(const BasicMarketSegmentGateway&) = delete;

	// Open the network connection on the address the policy has chosen; the caller logs on next. The direct path for the certification programs; the owner's serving loop goes through MaybeReconnect.
	void Connect() { _session.Connect(); }

	// Log in once, now: a persistent gateway resumes the week's session, an ephemeral one starts fresh; the business of the session starts over either way. True once the sequenced session is open.
	bool Logon()
	{
		_business.BeginSession();
		return _session.Logon();
	}

	// Close the session cleanly: our Terminate, then CME's, bounded by the reply time limit.
	void Disconnect(const std::string& reason = "normal", std::chrono::milliseconds terminateReplyTimeout = std::chrono::milliseconds(2000)) { _session.Disconnect(reason, terminateReplyTimeout); }

	// Test hook: kill the connection without a Terminate, as a network failure would. Safe from another thread.
	void DropConnection() { _session.DropConnection(); }

	// ---- what the owner reads ----
	SessionState State() const { return _session.State(); }

	// The FIXP session is logged in — whether or not it has finished replaying missed messages. Session-layer traffic is valid here; strategy orders wait for Established.
	bool IsSessionOpen() const { return _session.IsOpen(); }

	int32_t MarketSegmentId() const { return _session.MarketSegmentId(); }
	uint64_t Uuid() const { return _session.Uuid(); }

	// When the last message left: the moment the transport accepted its final byte (a breath after the wire under kernel bypass).
	Tools::Timestamp LastSendTimestamp() const { return _session.LastSendTimestamp(); }

	// The order just sent was triggered by a packet the adapter stamped: its tick to trade is recorded when the adapter's transmit stamp comes in.
	void NoteOrderTrigger(Tools::Timestamp triggerTimestamp) { _session.NoteOrderTrigger(triggerTimestamp); }

	// Non-zero once a registered party id is in effect; 0 means on-demand mode.
	uint64_t PartyDetailsListId() const { return _business.PartyDetailsListId(); }

	// Why no binding attempt is being made, when none is; None while attempts are allowed. The reason names the message and code that imposed the hold.
	BindingHold Hold() const { return _session.Policy().Hold(); }
	const std::string& HoldReason() const { return _session.Policy().HoldReason(); }

	// The address the current or last attempt dialled, and the one the policy believes is the primary.
	GatewayAddress CurrentAddress() const { return _session.Policy().CurrentAddress(); }
	GatewayAddress PrimaryAddress() const { return _session.Policy().PrimaryAddress(); }

	// The earliest the next binding attempt may be made; zero means at once.
	Tools::Timestamp NextAttemptAt() const { return _session.Policy().NextAttemptAt(); }

	// Binding attempts begun in this process, so the owner can tell a failed attempt from a pass that was not due; and why the last one failed, for its alert (empty once bound).
	uint32_t AttemptCount() const { return _session.Policy().AttemptCount(); }
	const std::string& LastAttemptFailure() const { return _session.LastAttemptFailure(); }

	// When CME last said it had forgotten the stored session (zero if never): the week's party registration died with it, so the owner registers afresh before the first order after it.
	Tools::Timestamp LastResetAt() const { return _session.LastResetAt(); }

	// True while messages CME has published are still owed to the owner (drains via Poll): the current stream's, or the previous session's being replayed ahead of it.
	bool IsClientBehindExchangeInboundSeqNum() const { return _session.IsClientBehindExchangeInboundSeqNum(); }

	// True while the previous session's stream is still being replayed; nothing of the current stream reaches the owner until it is done.
	bool IsRecoveringPreviousSession() const { return _session.IsRecoveringPreviousSession(); }

	// Copy the session page to its disk mirror: the owner's shutdown, after the session is closed.
	void MirrorSession() { _session.MirrorSession(); }

	// Shorten the receive time limit once logged on, so a quiet connection never stalls a loop serving this gateway alongside other work.
	void SetNonBlocking() { _session.SetNonBlocking(); }

	// ---- the serving loop ----
	// One service pass, called in a loop by the owning thread: take in whatever arrived, then heartbeat if silent too long. A dropped session is left to MaybeReconnect.
	void Poll() { _session.Poll(); }

	// One paced binding attempt for a dropped session, when the policy allows one now: dial the
	// address it chooses, log on (a persistent gateway resumes the week's session), restore the
	// settings a fresh logon clears, then drain the recovery replay so the exchange's view of our
	// working orders has landed before anything new happens. True only when a session is open at the
	// end, so the owner can reconcile its orders against it. The party id is passed in because a logon
	// clears the one this session held, and the registration itself is the owner's. `now` is the
	// owner's clock, so a test can run a week of attempts in a moment.
	bool MaybeReconnect(uint64_t partyDetailsListId, Tools::Timestamp now = Tools::Timestamp::UtcNow())
	{
		// Step 1: Nothing to do on a live session; nothing allowed on hold, or before the pause runs out.
		if (_session.IsOpen())
			return true;
		if (!_session.MayAttempt(now))
			return false;

		// Step 2: Dial the address the policy chooses and log on; each outcome sets the pause and the address for the next attempt.
		if (!_session.Dial(now) || !Logon())
			return false;
		std::cout << "Segment " << MarketSegmentId() << ": bound on the " << AddressName(CurrentAddress()) << " address " << _session.AddressOf(CurrentAddress()) << ".\n";

		// Step 3: Session back — restore what the logon cleared, then drain the replay.
		_business.SetPartyDetailsListId(partyDetailsListId);
		_session.SetNonBlocking();
		_session.DrainRecovery(Tools::Duration::FromSeconds(int64_t{3}));
		if (!_session.IsOpen())   // the drain itself can find the connection dead
			_session.NoteAttemptFailure("bound, then the connection dropped while draining the recovery replay");
		return _session.IsOpen();
	}

	// The owner found this binding on a backup instance (CME refused a business message as not supported there): leave it politely, and dial the other address next — the one CME has made the primary.
	void AbandonBackupInstance() { _session.AbandonBackupInstance(); }

	// ---- the send path ----
	// Send one order-management message (new, cancel, or replace); the caller fills the order details and the gateway stamps the party id, sequence, and send time. False if the session cannot take the message.
	template <typename Message>
	bool SendOrder(Message message) { return _business.SendOrder(std::move(message)); }

	// Pull every order this session has working at CME — the kill switch. The id sent, so the caller can recognise the answer; 0 when the session is down.
	uint64_t CancelAllOrders() { return _business.CancelAllOrders(); }

	// Build the next order-request id for `instrumentId`: a fresh generation packed with the instrument, so a BusinessReject routes straight back to that instrument's router.
	OrderRequestId NextOrderRequestId(int32_t instrumentId) { return _business.NextOrderRequestId(instrumentId); }

	// Adopt a party id registered elsewhere, so every order this session sends references it instead of dragging its own definition.
	void SetPartyDetailsListId(uint64_t partyDetailsListId) { _business.SetPartyDetailsListId(partyDetailsListId); }

	// Ask the Order Entry Service Gateway to report the registered party card back; the report comes back as a business message. False when the session is not open.
	bool RequestPartyDetailsList() { return _business.RequestPartyDetailsList(); }

	// Register the trading parties under a freshly minted id; only the Order Entry Service Gateway accepts this. False on any non-accepting reply.
	bool RegisterPartyDetails() { return _business.RegisterPartyDetails(); }

	// Send a Sequence(506) carrying our next outbound number: the certification scripts' own exchanges, besides the session's keep-alive and gap fill.
	void SendSequence(KeepAliveLapsed lapsed = KeepAliveLapsed::NotLapsed) { _session.SendSequence(lapsed); }

private:
	// The market segment to connect to; without it there is nothing to connect to.
	static const MarketSegment& ResolveMarketSegment(const ILink3Config& ilink3Config, int32_t marketSegmentId)
	{
		const MarketSegment* marketSegment = ilink3Config.TryGetMarketSegment(marketSegmentId);
		if (marketSegment == nullptr)
			throw std::invalid_argument("MarketSegmentGateway: market segment " + std::to_string(marketSegmentId) + " not in config");
		return *marketSegment;
	}
};

// The kernel-socket form: bring-up, certification, and every environment reached over an ordinary network path.
using MarketSegmentGateway = BasicMarketSegmentGateway<TcpConnection>;

} // namespace ILink3
