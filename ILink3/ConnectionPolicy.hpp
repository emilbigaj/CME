#pragma once

// The gateway's connection policy as a state machine with no I/O: whether a binding attempt may be
// made now, which address it dials, and what each outcome means for the next one. The session layer
// dials, logs on and logs; this decides. CME's rules are its constants: the fifth invalid logon within
// sixty seconds closes both ports, so attempts are spaced so that can never be reached; a logon to
// the backup before the primary is refused with 27, so the other address is probed once per outage
// and only after a bound primary has failed; a Terminate with a reset code means CME forgot the
// session; a port closure or an identity refusal ends attempts until an operator acts. Every clock it
// reads is passed in, so a week of attempts runs in a moment in a test.

#include "SessionErrorCodes.hpp"
#include "Timestamp.hpp"

#include <algorithm>
#include <cstdint>
#include <iterator>
#include <string>

namespace ILink3
{

// Which of a segment's two addresses a binding uses.
enum class GatewayAddress : uint8_t
{
	Primary = 0,
	Backup = 1,
};

// Why no binding attempt is being made, when none is.
enum class BindingHold : uint8_t
{
	None = 0,         // attempts are paced and allowed
	PortClosed = 1,   // CME closed the port (Terminate 8): only the Global Command Center reopens it, and an operator restarts
	Refused = 2,      // CME refused our identity or settings: nothing to retry until the configuration changes
};

// What a Terminate's code meant to the policy.
enum class TerminateVerdict : uint8_t
{
	EndsBinding = 0,    // this binding is over; the next attempt follows the usual pace
	PortClosed = 1,     // CME closed the port: no further attempts until an operator acts
	SessionReset = 2,   // CME has forgotten the stored session: the next attempt negotiates a new id
};

// What a Negotiation or Establishment reject's code meant to the policy.
enum class RejectVerdict : uint8_t
{
	Pause = 0,              // a transient refusal: the growing pause, nothing else
	DesignatedBackup = 1,   // the address dialled is CME's backup; the other is the primary from here
	IdentityRefusal = 2,    // who we are or how we are configured was refused: no further attempts until the configuration changes
};

// The other of a segment's two addresses.
inline GatewayAddress OtherAddress(GatewayAddress gatewayAddress) { return gatewayAddress == GatewayAddress::Primary ? GatewayAddress::Backup : GatewayAddress::Primary; }

// An address's name for a log line.
inline const char* AddressName(GatewayAddress gatewayAddress) { return gatewayAddress == GatewayAddress::Backup ? "backup" : "primary"; }

class ConnectionPolicy
{
	GatewayAddress _primaryAddress;      // the address believed to be the primary: the configured one, or the one a binding was last made on
	GatewayAddress _address;             // the address the current or next attempt dials
	bool _wasBound = false;              // a binding was made in this process: the precondition for probing the other address
	bool _probeSpent = false;            // this outage's one probe of the other address has been made; a binding makes a new one available
	bool _droppedByCme = false;          // the last drop was CME's own Terminate: a gateway that terminates has not failed, so the other address is not a candidate
	uint32_t _primaryFailures = 0;       // attempts in a row the primary refused at the transport or left unanswered, since the last binding: three earn the probe
	uint32_t _failedAttempts = 0;        // attempts in a row that did not bind, since the last binding, whatever answered: the pause grows with them
	BindingHold _hold = BindingHold::None;
	std::string _holdReason;             // the message and code that imposed the hold, for the owner's alert
	Tools::Timestamp _nextAttempt;       // the earliest the next attempt may be made; zero means now
	Tools::Timestamp _attemptStartedAt;  // when the current attempt began, as the owner's clock has it
	int64_t _lastPauseSeconds = 0;       // the pause the last outcome imposed, for the log line
	uint32_t _attempts = 0;              // attempts begun in this process, so the owner can tell a failed attempt from a pass that was not due

public:
	// CME closes both ports on the fifth invalid logon attempt in sixty seconds. The one pace: the pauses after attempts in a row that did not bind, whatever answered (nothing, a refusal, or a reset), the last repeating, each timed from the attempt's start. A brief outage is back within seconds, a forgotten session is negotiated afresh five seconds on, a long outage or a refusing gateway is tried every forty-five seconds, and no sixty-second span holds more than three attempts, edges included (they start at 0, 5, 20, 65, 110, 155...), so the limit is out of reach whatever CME counts.
	static constexpr int64_t PausesSeconds[] = {5, 15, 45};

	// The pause after the n-th failed attempt in a row.
	static int64_t PauseAfter(uint32_t failedInARow) { return PausesSeconds[std::min<size_t>(failedInARow > 0 ? failedInARow - 1 : 0, std::size(PausesSeconds) - 1)]; }

	// The pause between a drop and the first attempt after it: a gateway grants a source one accept every few seconds and refuses the rest at the transport (measured on New Release: every accept at one per six, one in four at one per second), and the dropped connection is still being torn down on its side.
	static constexpr int64_t DropPauseSeconds = 5;

	// The primary must refuse at the transport, or stay silent, this many attempts in a row before the other address is probed once: a primary gateway that has failed answers nothing, a primary that is restarting answers soon.
	static constexpr uint32_t PrimaryFailuresBeforeProbe = 3;

	// Terminate codes after which CME requires a new session id ("re-Negotiate with a new UUID is required"), plus 10 and 13, which say the stored numbers or id are no longer CME's.
	static inline const Tools::Bitset64 SessionResetTerminateCodes{CodeMask({TerminateErrorCode::Unnegotiated, TerminateErrorCode::InvalidNextSeqNo, TerminateErrorCode::InvalidUUID, TerminateErrorCode::InvalidSOFH, TerminateErrorCode::DecodingError, TerminateErrorCode::RejectSplitMsgsQueued, TerminateErrorCode::ExceededMaxNoOfSplitMsgsQueued})};

	// Reject codes that refuse who we are or how we are configured — keys, firm, session, the port's authorisation, the trading-system identity, the keep-alive interval: nothing to retry until the configuration changes. The others (the HMAC component down, volume controls, split-message queues) pass.
	static inline const Tools::Bitset64 IdentityRefusalNegotiationCodes{CodeMask({NegotiationRejectErrorCode::HMACNotAuthenticated, NegotiationRejectErrorCode::InvalidTimestamp, NegotiationRejectErrorCode::RequiredHMACSignatureMissing, NegotiationRejectErrorCode::RequiredAccessKeyIDMissing, NegotiationRejectErrorCode::RequiredSessionMissing, NegotiationRejectErrorCode::RequiredFirmMissing, NegotiationRejectErrorCode::RequiredRequestTimestampMissing, NegotiationRejectErrorCode::SessionBlocked, NegotiationRejectErrorCode::InvalidAccessKeyID, NegotiationRejectErrorCode::InvalidSession, NegotiationRejectErrorCode::InvalidFirm})};
	static inline const Tools::Bitset64 IdentityRefusalEstablishmentCodes{CodeMask({EstablishmentRejectErrorCode::HMACNotAuthenticated, EstablishmentRejectErrorCode::InvalidTimestamp, EstablishmentRejectErrorCode::RequiredHMACSignatureMissing, EstablishmentRejectErrorCode::RequiredAccessKeyIDMissing, EstablishmentRejectErrorCode::RequiredSessionMissing, EstablishmentRejectErrorCode::RequiredFirmMissing, EstablishmentRejectErrorCode::RequiredRequestTimestampMissing, EstablishmentRejectErrorCode::SessionBlocked, EstablishmentRejectErrorCode::InvalidKeepAliveInterval, EstablishmentRejectErrorCode::InvalidAccessKeyID, EstablishmentRejectErrorCode::InvalidSession, EstablishmentRejectErrorCode::InvalidFirm, EstablishmentRejectErrorCode::RequiredTradingSystemNameMissing, EstablishmentRejectErrorCode::RequiredTradingSystemVersionMissing, EstablishmentRejectErrorCode::RequiredTradingSystemVendorMissing, EstablishmentRejectErrorCode::RequiredKeepAliveIntervalMissing, EstablishmentRejectErrorCode::InvalidTradingSystemName, EstablishmentRejectErrorCode::InvalidTradingSystemVersion, EstablishmentRejectErrorCode::InvalidTradingSystemVendor})};

	// Reject codes that say the address dialled is CME's backup, so the other is the primary.
	static inline const Tools::Bitset64 DesignatedBackupNegotiationCodes{CodeMask({NegotiationRejectErrorCode::DesignatedBackup, NegotiationRejectErrorCode::NegotiateNotAllowed})};
	static inline const Tools::Bitset64 DesignatedBackupEstablishmentCodes{CodeMask({EstablishmentRejectErrorCode::DesignatedBackup})};

	// The configured preference is the primary until a binding or a refusal says otherwise.
	explicit ConnectionPolicy(GatewayAddress preferredAddress) : _primaryAddress(preferredAddress), _address(preferredAddress) {}

	// ---- what the session and its owner read ----
	BindingHold Hold() const { return _hold; }
	const std::string& HoldReason() const { return _holdReason; }
	GatewayAddress CurrentAddress() const { return _address; }
	GatewayAddress PrimaryAddress() const { return _primaryAddress; }
	Tools::Timestamp NextAttemptAt() const { return _nextAttempt; }
	uint32_t PrimaryFailures() const { return _primaryFailures; }
	int64_t LastPauseSeconds() const { return _lastPauseSeconds; }
	uint32_t AttemptCount() const { return _attempts; }

	// ---- the decisions ----
	// May an attempt be made now: none on hold, none before the pause runs out.
	bool MayAttempt(Tools::Timestamp now) const { return _hold == BindingHold::None && now >= _nextAttempt; }

	// Begin an attempt: on the primary — or, once per outage, after a bound primary has refused or stayed silent enough times in a row without CME having terminated us, on the other address, in case CME promoted it. True when this attempt is that probe.
	bool BeginAttempt(Tools::Timestamp now, bool hasOtherAddress)
	{
		++_attempts;
		_attemptStartedAt = now;
		_address = _primaryAddress;
		if (!(_wasBound && !_droppedByCme && !_probeSpent && _primaryFailures >= PrimaryFailuresBeforeProbe && hasOtherAddress))
			return false;
		_address = OtherAddress(_primaryAddress);
		_probeSpent = true;
		return true;
	}

	// An attempt made without BeginAttempt (a direct Connect) is timed from now.
	void NoteAttemptStarted(Tools::Timestamp now)
	{
		if (_attemptStartedAt.NanosSinceEpoch == 0)
			_attemptStartedAt = now;
	}

	// ---- what each outcome means for the next attempt ----
	// The attempt reached no gateway, or its logon went unanswered: the pause grows, and a primary that keeps failing earns the one probe of the other address.
	void OnNoAnswer(Tools::Timestamp now)
	{
		if (_address == _primaryAddress)
			++_primaryFailures;
		Pause(now);
	}

	// A Terminate's code, looked up in CME's table: the port closure ends attempts (the text becomes the hold reason); a reset code means CME has forgotten the stored session; the rest only end this binding.
	TerminateVerdict OnTerminateCode(uint16_t errorCode, const std::string& terminate)
	{
		if (errorCode == static_cast<uint16_t>(TerminateErrorCode::CMEAdministeredPortClosure))
		{
			_hold = BindingHold::PortClosed;
			_holdReason = terminate;
			return TerminateVerdict::PortClosed;
		}
		return IsIn<TerminateErrorCode>(SessionResetTerminateCodes, errorCode) ? TerminateVerdict::SessionReset : TerminateVerdict::EndsBinding;
	}

	// A Negotiation or Establishment reject's code, classified by its own table; the text becomes the hold reason on an identity refusal.
	RejectVerdict OnNegotiationReject(uint16_t errorCode, const std::string& reject) { return OnReject(reject, IsIn<NegotiationRejectErrorCode>(DesignatedBackupNegotiationCodes, errorCode), IsIn<NegotiationRejectErrorCode>(IdentityRefusalNegotiationCodes, errorCode)); }
	RejectVerdict OnEstablishmentReject(uint16_t errorCode, const std::string& reject) { return OnReject(reject, IsIn<EstablishmentRejectErrorCode>(DesignatedBackupEstablishmentCodes, errorCode), IsIn<EstablishmentRejectErrorCode>(IdentityRefusalEstablishmentCodes, errorCode)); }

	// CME answered a logon with a code, whatever it meant: the same pace as an attempt nothing answered. The table alone keeps every minute under CME's five, and a gateway that is refusing is asked again no more than once a minute.
	void OnRefusalEnded(Tools::Timestamp now) { Pause(now); }

	// Bound. A backup instance refuses every logon, so an acknowledgment comes from the primary: the address answering is the primary from here, and the outage's counters start over. True when it was the other address, which CME has promoted.
	bool OnBound()
	{
		const bool promoted = _address != _primaryAddress;
		_primaryAddress = _address;
		_wasBound = true;
		_probeSpent = false;
		_droppedByCme = false;
		_primaryFailures = 0;
		_failedAttempts = 0;
		_nextAttempt = Tools::Timestamp{};
		_attemptStartedAt = Tools::Timestamp{};
		return promoted;
	}

	// The connection is gone: the first attempt after a drop waits the drop pause.
	void OnDropped(Tools::Timestamp now) { _nextAttempt = now + Tools::Duration::FromSeconds(DropPauseSeconds); }

	// The drop was CME's own Terminate: not a failure of the gateway, so the other address is no candidate this outage.
	void OnDroppedByCme() { _droppedByCme = true; }

	// The binding was on a backup instance and has been left: the other address is the primary to dial next, after the drop pause.
	void OnAbandonedBackupInstance(Tools::Timestamp now)
	{
		_primaryAddress = OtherAddress(_address);
		OnDropped(now);
	}

private:
	// A designated-backup code says the address dialled is the backup, so the other is the primary and this outage's probe is spent; an identity refusal ends attempts.
	RejectVerdict OnReject(const std::string& reject, bool isDesignatedBackup, bool isIdentityRefusal)
	{
		if (isDesignatedBackup)
		{
			_primaryAddress = OtherAddress(_address);
			_probeSpent = true;
			return RejectVerdict::DesignatedBackup;
		}
		if (!isIdentityRefusal)
			return RejectVerdict::Pause;
		_hold = BindingHold::Refused;
		_holdReason = reject;
		return RejectVerdict::IdentityRefusal;
	}

	// Space the attempts from the one just made: the pause for the failed attempts in a row, whatever answered; a binding starts the count over.
	void Pause(Tools::Timestamp now)
	{
		const Tools::Timestamp from = _attemptStartedAt.NanosSinceEpoch != 0 ? _attemptStartedAt : now;
		++_failedAttempts;
		_lastPauseSeconds = PauseAfter(_failedAttempts);
		_nextAttempt = from + Tools::Duration::FromSeconds(_lastPauseSeconds);
	}
};

} // namespace ILink3
