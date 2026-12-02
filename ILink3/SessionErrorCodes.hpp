#pragma once

// CME's session-layer error codes, one enum per message that carries them, named exactly as the
// Session Layer pages of the Client Systems Wiki name them (Terminate, Negotiation Reject,
// Establishment Reject, Retransmit Reject; CME's own spellings kept, "Misssing" included). A code
// off the wire is looked up here, so a log line, an exception and the alert it becomes all say
// "8: CMEAdministeredPortClosure" rather than "8"; and the sets the connection policy acts on are
// bitsets over these enums, built from the names, so the policy reads as CME's rules do.

#include "Bitset.hpp"

#include <magic_enum.hpp>

#include <cstdint>
#include <initializer_list>
#include <string>

namespace ILink3
{

// Terminate (tag 39012). Sent by either side; CME's codes say why it ends the binding.
enum class TerminateErrorCode : uint16_t
{
	Finished = 0,                                 // session is being terminated
	EstablishmentTimeout = 1,                     // Establish not sent within 60 seconds of NegotiateResponse
	Unnegotiated = 2,                             // any message when the session has not been Negotiated
	NotEstablished = 3,                           // any message but Negotiate when the session has not been Established
	AlreadyNegotiated = 4,                        // NegotiationResponse was already sent; Negotiate was redundant
	NegotiationInProgress = 5,                    // previous Negotiate still being processed
	AlreadyEstablished = 6,                       // EstablishmentAck was already sent; Establish was redundant
	EstablishInProgress = 7,                      // previous Establish still being processed
	CMEAdministeredPortClosure = 8,               // invalid number of Negotiate/Establish attempts exceeded: the port is closed
	VolumeControls = 9,                           // exceeding the TPS limit defined for volume controls (logout action)
	InvalidNextSeqNo = 10,                        // not greater than the last used for the UUID, not 1 at the week's start, out of range, or non-zero on a backup
	InvalidMsgSeqNo = 11,                         // lower than the last used for the UUID, not 1 at the week's start, out of range, or non-zero on a backup
	InvalidLastSeqNo = 12,                        // lower than the last used for the UUID or out of range
	InvalidUUID = 13,                             // does not match the current UUID, out of range, or not greater than the last used
	InvalidTimestamp = 14,                        // does not match the RequestTimestamp CME sent or out of range
	RequiredUUIDMisssing = 15,                    // null UUID
	RequiredRequestTimestampMissing = 16,         // null RequestTimestamp
	RequiredCodeMisssing = 17,                    // null Code
	InvalidSOFH = 18,                             // invalid message length or encoding type
	DecodingError = 19,                           // the message could not be decoded
	KeepAliveIntervalLapsed = 20,                 // the KeepAliveInterval lapsed without any response
	RequiredNextSeqNoMissing = 21,                // null NextSeqNo
	RequiredKeepAliveIntervalLapsedMissing = 22,  // null KeepAliveIntervalLapsed
	Other = 23,                                   // any other error, such as a customer Terminate with a non-zero code
	TerminateInProgress = 24,                     // previous Terminate still being processed
	NotBeingUsed25 = 25,
	DisconnectOrTerminateFromPrimary = 26,        // the backup session is terminated with the primary
	NotBeingUsed27 = 27,
	RejectSplitMsgsQueued = 28,                   // messages queued under the split-message penalty rejected on terminate or disconnect
	ExceededMaxNoOfSplitMsgsQueued = 29,          // the split-message queue reached its threshold
};

// Negotiation Reject (tag 39012).
enum class NegotiationRejectErrorCode : uint16_t
{
	HMACNotAuthenticated = 0,                     // identity not recognized
	HMACNotAvailable = 1,                         // the HMAC component is not responding (5 s)
	InvalidTimestamp = 3,                         // not greater than the last used, or out of range
	RequiredHMACSignatureMissing = 4,
	RequiredAccessKeyIDMissing = 5,
	RequiredSessionMissing = 6,
	RequiredFirmMissing = 7,
	RequiredRequestTimestampMissing = 9,
	SessionBlocked = 10,                          // session and firm are not authorized for this port
	InvalidAccessKeyID = 12,                      // non-printable ASCII
	InvalidSession = 13,
	InvalidFirm = 14,
	VolumeControls = 15,                          // exceeding the TPS limit defined for volume controls (reject action)
	SplitMessageRejected = 16,                    // messages queued under the split-message penalty rejected on logout or disconnect
	SplitMessageQueue = 17,                       // the split-message queue reached its threshold
	DesignatedBackup = 27,                        // using the designated backup before the designated primary is not allowed
	NegotiateNotAllowed = 28,                     // not allowed to negotiate on the backup when established on the primary
};

// Establishment Reject (tag 39012).
enum class EstablishmentRejectErrorCode : uint16_t
{
	HMACNotAuthenticated = 0,
	HMACNotAvailable = 1,
	InvalidTimestamp = 3,
	RequiredHMACSignatureMissing = 4,
	RequiredAccessKeyIDMissing = 5,
	RequiredSessionMissing = 6,
	RequiredFirmMissing = 7,
	RequiredRequestTimestampMissing = 9,
	SessionBlocked = 10,
	InvalidKeepAliveInterval = 11,                // out of CME's range
	InvalidAccessKeyID = 12,
	InvalidSession = 13,
	InvalidFirm = 14,
	VolumeControls = 15,
	SplitMessageRejected = 16,
	SplitMessageQueue = 17,
	RequiredTradingSystemNameMissing = 18,
	RequiredTradingSystemVersionMissing = 19,
	RequiredTradingSystemVendorMissing = 20,
	RequiredKeepAliveIntervalMissing = 21,
	InvalidTradingSystemName = 23,                // non-printable ASCII
	InvalidTradingSystemVersion = 24,
	InvalidTradingSystemVendor = 25,
	DesignatedBackup = 27,
};

// Retransmit Reject (tag 39012).
enum class RetransmitRejectErrorCode : uint16_t
{
	OutOfRange = 0,                               // FromSeqNo + Count is beyond the range of sequence numbers
	InvalidUUID = 1,                              // unknown, or not authorized for the requester
	RequestLimitExceeded = 2,                     // the count exceeds the maximum of one request
	RetransmitAlreadyInProgress = 3,              // a prior retransmit is still in progress
	InvalidTimestamp = 4,                         // RequestTimestamp out of range
	InvalidFromSeqNo = 5,                         // FromSeqNo out of range
	RequiredUUIDMisssing = 6,
	RequiredRequestTimestampMissing = 7,
	RequiredFromSeqNoMissing = 8,
};

// A set of codes as a bitset mask, built from the names, for a policy to test membership in.
template <typename Code>
constexpr uint64_t CodeMask(std::initializer_list<Code> codes)
{
	uint64_t mask = 0;
	for (const Code code : codes)
		mask |= uint64_t{1} << static_cast<uint16_t>(code);
	return mask;
}

// Is this code in the set?
template <typename Code>
inline bool IsIn(const Tools::Bitset64& set, uint16_t code)
{
	return code < 64 && set[static_cast<int32_t>(code)];
}

// A code as "number: Name", or "number: unknown" for one the table does not list: what a log line, an exception and the alert it becomes should say.
template <typename Code>
inline std::string ToText(uint16_t code)
{
	const auto named = magic_enum::enum_cast<Code>(static_cast<std::underlying_type_t<Code>>(code));
	return std::to_string(code) + ": " + (named.has_value() ? std::string(magic_enum::enum_name(*named)) : std::string("unknown"));
}

} // namespace ILink3
