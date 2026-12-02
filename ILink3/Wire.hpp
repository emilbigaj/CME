#pragma once

// Turns iLink 3 messages into the exact bytes that go on the connection, and locates one
// complete message inside a receive buffer — the boundary between our typed structs and the
// raw stream.
//
// Every message has the same little-endian shape:
//   [framing header : 2-byte total length, 2-byte encoding marker 0xCAFE ]
//   [message header : 2-byte block length, 2-byte template id, 2-byte schema id, version ]
//   [fixed body     : the generated struct for that template; its size == the block length ]
//   [trailing data  : repeating channels or variable-length fields, when a message has them ]
// The framing total length counts the whole message including its own four bytes. The two logon
// messages (Negotiate and Establish) end with a variable-length Credentials field CME requires
// present but empty — two 0x00 bytes appended after the body.

#include "ILink3Config.hpp"
#include "ILink3Sbe.hpp"
#include "Hmac.hpp"
#include "OrderIdAllocator.hpp"   // Execution::OrderId (the packed client order id)
#include "String.hpp"
#include "Timestamp.hpp"

#include <charconv>
#include <cstdint>
#include <cstring>
#include <span>
#include <stdexcept>

namespace ILink3
{

inline constexpr size_t FramingHeaderLength = sizeof(SimpleOpenFramingHeader);              // 4
inline constexpr size_t MessagePrefixLength = FramingHeaderLength + sizeof(MessageHeader);  // 12

// Write framing header + message header + body + trailing zero bytes into `dst`; returns bytes written.
inline size_t FrameMessage(std::span<uint8_t> dst, uint16_t templateId, uint16_t blockLength, const void* body, size_t bodyLength, size_t trailingZeros)
{
	// Step 1: Work out the full size and make sure it fits in the caller's buffer.
	const size_t total = MessagePrefixLength + bodyLength + trailingZeros;
	if (dst.size() < total)
		throw std::runtime_error("ILink3::FrameMessage: destination buffer too small");

	// Step 2: Write the framing header — total length (including these four bytes) and encoding marker.
	SimpleOpenFramingHeader framing{};
	framing.MessageLength = static_cast<uint16_t>(total);
	framing.EncodingType = SbeEncodingType;   // 0xCAFE
	std::memcpy(dst.data(), &framing, FramingHeaderLength);

	// Step 3: Write the message header — which template this is and which schema decodes it.
	MessageHeader header{};
	header.BlockLength = blockLength;
	header.TemplateId = templateId;
	header.SchemaId = SchemaId;            // 8
	header.Version = SchemaVersion;        // 9
	std::memcpy(dst.data() + FramingHeaderLength, &header, sizeof(MessageHeader));

	// Step 4: Copy the message body straight after the two headers.
	std::memcpy(dst.data() + MessagePrefixLength, body, bodyLength);

	// Step 5: Zero the trailing bytes (the empty Credentials field on the logon messages).
	if (trailingZeros > 0)
		std::memset(dst.data() + MessagePrefixLength + bodyLength, 0, trailingZeros);

	return total;
}

// A session identifier: microseconds since 1970, which strictly increases through the week as CME requires.
inline uint64_t NewUuid()
{
	return static_cast<uint64_t>(Tools::Timestamp::UtcNow().NanosSinceEpoch) / 1000ULL;
}

// Current time in nanoseconds since 1970 for a request timestamp; CME rejects one over five seconds old.
inline uint64_t RequestTimestampUtcNow()
{
	return static_cast<uint64_t>(Tools::Timestamp::UtcNow().NanosSinceEpoch);
}

// Build a fully signed, framed Negotiate message ready to send. Returns bytes written.
inline size_t EncodeNegotiate(const ILink3Config& config, uint64_t uuid, uint64_t requestTimestamp, std::span<uint8_t> dst)
{
	// Step 1: Pull the session and firm identity from the config.
	const std::string session = config.SessionID.ToString();
	const std::string firm = config.GFID.ToString();

	// Step 2: Build the signing string for these values and sign it with the account secret.
	const std::string canonical = Hmac::BuildNegotiateCanonicalMessage(requestTimestamp, uuid, session, firm);
	const std::array<uint8_t, 32> signature = Hmac::Sign(config.SecretKey.Value, canonical);

	// Step 3: Fill the message body, copying the raw signature bytes into its signature field.
	Negotiate negotiate{};
	std::memcpy(negotiate.HMACSignature.Chars, signature.data(), signature.size());
	negotiate.AccessKeyID = config.AccessKeyID;
	negotiate.UUID = uuid;
	negotiate.RequestTimestamp = requestTimestamp;
	negotiate.Session = session;
	negotiate.Firm = firm;

	// Step 4: Frame it, appending the two-byte empty Credentials field CME requires.
	return FrameMessage(dst, Negotiate::TemplateId, Negotiate::BlockLength, &negotiate, sizeof(negotiate), sizeof(uint16_t));
}

// Build a fully signed, framed Establish message ready to send. Returns bytes written.
inline size_t EncodeEstablish(const ILink3Config& config, uint64_t uuid, uint64_t requestTimestamp, uint32_t nextSeqNo, std::span<uint8_t> dst)
{
	// Step 1: Pull the session and firm identity from the config.
	const std::string session = config.SessionID.ToString();
	const std::string firm = config.GFID.ToString();

	// Step 2: Build the (longer) signing string and sign it with the account secret.
	const std::string canonical = Hmac::BuildEstablishCanonicalMessage( requestTimestamp, uuid, session, firm, config.TradingSystem, nextSeqNo, config.KeepAliveIntervalMs);
	const std::array<uint8_t, 32> signature = Hmac::Sign(config.SecretKey.Value, canonical);

	// Step 3: Fill the message body, including the trading-system identity and session fields.
	Establish establish{};
	std::memcpy(establish.HMACSignature.Chars, signature.data(), signature.size());
	establish.AccessKeyID = config.AccessKeyID;
	establish.TradingSystemName = config.TradingSystem.Name;
	establish.TradingSystemVersion = config.TradingSystem.Version;
	establish.TradingSystemVendor = config.TradingSystem.Vendor;
	establish.UUID = uuid;
	establish.RequestTimestamp = requestTimestamp;
	establish.NextSeqNo = nextSeqNo;
	establish.Session = session;
	establish.Firm = firm;
	establish.KeepAliveInterval = config.KeepAliveIntervalMs;

	// Step 4: Frame it, appending the two-byte empty Credentials field CME requires.
	return FrameMessage(dst, Establish::TemplateId, Establish::BlockLength, &establish, sizeof(establish), sizeof(uint16_t));
}

// Write the client order id into a message's text ClOrdID field on the stack — allocation-free decimal formatting on the hot path.
inline void SetClientOrderId(Tools::StringN<20>& clOrdId, uint64_t clientOrderId)
{
	char buffer[24];
	char* end = std::to_chars(buffer, buffer + sizeof(buffer) - 1, clientOrderId).ptr;
	*end = '\0';
	clOrdId.Set(buffer);
}

// Read the client order id back out of a report's text ClOrdID field, straight from the fixed chars — the exact inverse of SetClientOrderId, kept beside it so one place owns the encoding both ways.
inline bool TryParseClientOrderId(const Tools::StringN<20>& clOrdId, Execution::OrderId& clientOrderId)
{
	const char* begin = reinterpret_cast<const char*>(clOrdId.Chars);
	size_t length = 0;
	while (length < clOrdId.Capacity && clOrdId.Chars[length] != 0) ++length;
	return length > 0 && std::from_chars(begin, begin + length, clientOrderId.ClientOrderId).ec == std::errc{};
}

// The server's time-in-force as CME's. Immediate-or-cancel is what CME calls fill-and-kill — fill what
// can be filled now, cancel the rest — so the names differ while the meaning does not. The auction
// qualifiers have no time-in-force on Globex (auction participation rides on the order type), so they
// are refused rather than quietly sent as a resting day order, which is what a silent default would do.
inline bool TryGetTimeInForce(Execution::TimeInForce timeInForce, TimeInForce& wireTimeInForce)
{
	switch (timeInForce)
	{
		case Execution::TimeInForce::Day:               wireTimeInForce = TimeInForce::Day;            return true;
		case Execution::TimeInForce::GoodTillCancel:    wireTimeInForce = TimeInForce::GoodTillCancel; return true;
		case Execution::TimeInForce::ImmediateOrCancel: wireTimeInForce = TimeInForce::FillAndKill;    return true;
		case Execution::TimeInForce::FillOrKill:        wireTimeInForce = TimeInForce::FillOrKill;     return true;
		default:                                        return false;
	}
}

// Set every shared optional order field to its "not present" sentinel in one place, so a zero mistaken for a real price or quantity can only go wrong here.
template <typename Order>
void SetUnusedOptionalFields(Order& order)
{
	constexpr int64_t PriceNull = INT64_MAX;          // PRICENULL9 not present
	constexpr uint32_t QuantityNull = UINT32_MAX;     // optional quantity not present
	constexpr uint16_t DateNull = 65535;              // optional date not present
	constexpr uint8_t ByteNull = 255;                 // optional single-byte enum not present
	order.StopPx.Mantissa = PriceNull;
	order.MinQty = QuantityNull;
	order.DisplayQty = QuantityNull;
	order.ExpireDate = DateNull;
	order.ExecInst.Value = 0;
	order.ExecutionMode = static_cast<ExecMode>(0);   // absent -> aggressive default
	order.LiquidityFlag = static_cast<BooleanNULL>(ByteNull);
	order.ManagedOrder = static_cast<BooleanNULL>(ByteNull);
	order.ShortSaleType = static_cast<ShortSaleType>(ByteNull);
	order.DiscretionPrice.Mantissa = PriceNull;
}

// Build a Limit NewOrderSingle; price is in units of ten-to-the-minus-nine, and the gateway fills SeqNum and SendingTimeEpoch on send.
inline NewOrderSingle NewLimitOrder(int32_t securityId, SideReq side, uint32_t quantity, int64_t priceMantissa, TimeInForce timeInForce, uint64_t clientOrderId, const std::string& senderId, uint64_t partyDetailsListReqId, uint64_t orderRequestId, const std::string& location, bool manual = false)
{
	// Step 1: The order the strategy actually wants.
	NewOrderSingle order{};
	order.Price.Mantissa = priceMantissa;
	order.OrderQty = quantity;
	order.SecurityID = securityId;
	order.Side = side;
	order.SenderID = senderId;
	SetClientOrderId(order.ClOrdID, clientOrderId);
	order.PartyDetailsListReqID = partyDetailsListReqId;
	order.OrderRequestID = orderRequestId;
	order.Location = location;
	order.OrdType = OrderTypeReq::Limit;
	order.TimeInForce = timeInForce;
	order.ManualOrderIndicator = manual ? ManualOrdIndReq::Manual : ManualOrdIndReq::Automated;

	// Step 2: Everything optional we are not using, set to "not present".
	SetUnusedOptionalFields(order);
	order.ReservationPrice.Mantissa = INT64_MAX;   // the report echoes it; the request leaves it absent
	return order;
}

// Build an OrderCancelRequest to pull a working order by the exchange's own id (so no party details); the gateway fills SeqNum and SendingTimeEpoch on send.
inline OrderCancelRequest NewCancel(int32_t securityId, SideReq side, uint64_t exchangeOrderId, uint64_t clientOrderId, const std::string& senderId, uint64_t orderRequestId, const std::string& location, bool manual = false)
{
	OrderCancelRequest cancel{};
	cancel.OrderID = exchangeOrderId;
	cancel.PartyDetailsListReqID = 0;                       // references an existing order; no parties
	cancel.ManualOrderIndicator = manual ? ManualOrdIndReq::Manual : ManualOrdIndReq::Automated;
	cancel.SenderID = senderId;
	SetClientOrderId(cancel.ClOrdID, clientOrderId);
	cancel.OrderRequestID = orderRequestId;
	cancel.Location = location;
	cancel.SecurityID = securityId;
	cancel.Side = side;
	cancel.LiquidityFlag = static_cast<BooleanNULL>(255);   // not present
	return cancel;
}

// Build an OrderCancelReplaceRequest to move a working order to a new price/size by the exchange's own id; the gateway fills SeqNum and SendingTimeEpoch on send.
inline OrderCancelReplaceRequest NewReplace(int32_t securityId, SideReq side, uint64_t exchangeOrderId, uint32_t quantity, int64_t priceMantissa, TimeInForce timeInForce, uint64_t clientOrderId, const std::string& senderId, uint64_t orderRequestId, const std::string& location, bool manual = false)
{
	// Step 1: The new price and size, referencing the working order.
	OrderCancelReplaceRequest replace{};
	replace.Price.Mantissa = priceMantissa;
	replace.OrderQty = quantity;
	replace.SecurityID = securityId;
	replace.Side = side;
	replace.SenderID = senderId;
	SetClientOrderId(replace.ClOrdID, clientOrderId);
	replace.OrderID = exchangeOrderId;
	replace.OrderRequestID = orderRequestId;
	replace.Location = location;
	replace.OrdType = OrderTypeReq::Limit;
	replace.TimeInForce = timeInForce;
	replace.ManualOrderIndicator = manual ? ManualOrdIndReq::Manual : ManualOrdIndReq::Automated;
	replace.OFMOverride = OFMOverrideReq::Enabled;   // total-order-quantity semantics: booked fills count against the new OrderQty; Disabled rebases the chain (CumQty 0) and overfills by whatever filled before the amend

	// Step 2: Everything optional we are not using, set to "not present".
	SetUnusedOptionalFields(replace);
	return replace;
}

// Build an OrderMassStatusRequest asking what this session still has working. The scope is the
// session's own market segment, stated explicitly: the "all orders" scope (585=7) exists only on
// the legacy Convenience Gateway, and an MSGW session sending it draws reject 115 "Enum Not
// Supported" — segment scope (585=100) with tag 1300 named is the widest a Market Segment Gateway
// serves, and the session is one segment, so it is the same answer. Every remaining filter stays
// absent so nothing narrows it: a filter that failed to match would come back as "nothing working"
// and condemn a live order. The gateway fills SeqNum and SendingTimeEpoch on send.
inline OrderMassStatusRequest NewOrderMassStatusRequest(uint64_t massStatusReqId, int32_t marketSegmentId, const std::string& senderId, const std::string& location, bool manual = false)
{
	constexpr int32_t Int32Null = 2147483647;   // Int32NULL not present
	constexpr uint8_t ByteNull = 255;           // uInt8NULL not present

	OrderMassStatusRequest request{};
	request.MassStatusReqID = massStatusReqId;
	request.ManualOrderIndicator = manual ? ManualOrdIndReq::Manual : ManualOrdIndReq::Automated;
	request.SenderID = senderId;
	request.Location = location;
	request.MassStatusReqType = MassStatusReqTyp::MarketSegment;           // the one required filter: every working order on this segment (which is this whole session)
	request.MarketSegmentID = static_cast<uint8_t>(marketSegmentId);       // tag 1300 — required with segment scope
	request.OrdStatusReqType = static_cast<MassStatusOrdTyp>(ByteNull);    // absent: not narrowed to one operator or account
	request.TimeInForce = static_cast<MassStatusTIF>(ByteNull);            // absent: day, good-till-cancel and good-till-date
	request.SecurityID = Int32Null;                                       // absent: not one instrument
	return request;
}

// Build an OrderMassActionRequest to pull every order this session has working — the kill switch.
// The scope is the session's own market segment, stated explicitly: the "all" scope (1374=7) exists
// only on the legacy Convenience Gateway, and an MSGW session sending it draws reject 115 "Enum Not
// Supported" — segment scope with tag 1300 named covers everything a Market Segment Gateway session
// can hold. Every remaining filter is left absent, which CME reads as "both sides, all order types,
// all day and good-till orders": a filter set here would leave the orders it excluded resting, which
// is the one outcome a cancel-everything must never produce. The gateway fills SeqNum and
// SendingTimeEpoch on send.
inline OrderMassActionRequest NewOrderMassActionRequest(uint64_t orderRequestId, int32_t marketSegmentId, const std::string& senderId, const std::string& location, bool manual = false)
{
	constexpr int32_t Int32Null = 2147483647;   // Int32NULL not present
	constexpr uint8_t ByteNull = 255;           // uInt8NULL / enumNULL not present
	constexpr char CharNull = '\0';             // charNULL not present

	OrderMassActionRequest request{};
	request.OrderRequestID = orderRequestId;   // echoed on the report that answers this
	request.ManualOrderIndicator = manual ? ManualOrdIndReq::Manual : ManualOrdIndReq::Automated;
	request.SenderID = senderId;
	request.Location = location;
	request.MassActionScope = MassActionScope::MarketSegmentID;              // the one required filter: every working order on this segment (which is this whole session)
	request.MarketSegmentID = static_cast<uint8_t>(marketSegmentId);         // tag 1300 — required with segment scope
	request.SecurityID = Int32Null;                                          // absent: not one instrument
	request.MassCancelRequestType = static_cast<MassCxlReqTyp>(ByteNull);    // absent: not narrowed to one operator or account
	request.Side = static_cast<SideNULL>(ByteNull);                          // absent: both sides
	request.OrdType = static_cast<MassActionOrdTyp>(CharNull);               // absent: every order type
	request.TimeInForce = static_cast<MassCancelTIF>(ByteNull);              // absent: day and good-till alike
	request.LiquidityFlag = static_cast<BooleanNULL>(ByteNull);              // European regulated instruments only
	return request;
}

// Build a framed PartyDetailsDefinitionRequest(518): registers the trading parties under `partyDetailsListReqId`, which every order references; the caller supplies the sequence number and send time.
inline size_t EncodePartyDetailsDefinitionRequest(const PartyDetailsConfig& parties, uint64_t partyDetailsListReqId, uint32_t seqNum, uint64_t sendingTimeEpoch, std::span<uint8_t> dst)
{
	// Step 1: Fill the root block. Optional fields we are not using get their null values.
	constexpr uint64_t UInt64Null = UINT64_MAX;
	constexpr char CharNull = '\0';
	PartyDetailsDefinitionRequest root{};
	root.PartyDetailsListReqID = partyDetailsListReqId;
	root.SendingTimeEpoch = sendingTimeEpoch;
	root.ListUpdateAction = ListUpdAct::Add;
	root.SeqNum = seqNum;

	// Information required to accept and match the order on the central limit order book. Self-match
	// prevention is optional: an id of 0 means none registered for this firm in this environment, and
	// the instruction goes with it (an instruction without an id is refused).
	const bool selfMatchPrevention = parties.SelfMatchPreventionID != 0;
	root.SelfMatchPreventionID = selfMatchPrevention ? parties.SelfMatchPreventionID : UInt64Null;
	root.SelfMatchPreventionInstruction = selfMatchPrevention ? static_cast<SMPI>(parties.SelfMatchPreventionInstruction) : static_cast<SMPI>(CharNull);

	//Information required to clear the trade 
	root.CustOrderHandlingInst = static_cast<CustOrdHandlInst>(parties.CustOrderHandlingInst);
	root.AvgPxIndicator = static_cast<AvgPxInd>(parties.AvgPxIndicator);
	root.ClearingTradePriceType = static_cast<SLEDS>(parties.ClearingTradePriceType);
	root.CmtaGiveupCD = parties.TakeUpFirm.empty() ? static_cast<CmtaGiveUpCD>(0) : CmtaGiveUpCD::GiveUp;

	

	root.CustOrderCapacity = static_cast<CustOrderCapacity>(parties.CustOrderCapacity);
	root.ClearingAccountType = static_cast<ClearingAcctType>(parties.ClearingAccountType);
	root.Executor = UInt64Null;
	root.IDMShortCode = UInt64Null;

	// Step 2: Copy the root block to the start of the message body.
	uint8_t body[512];
	std::memcpy(body, &root, sizeof(root));
	size_t pos = PartyDetailsDefinitionRequest::BlockLength;

	// Step 3: Gather the party entries that are set, in CME's documented role order.
	PartyDetailsDefinitionRequest_NoPartyDetails entries[5]{};
	uint8_t count = 0;
	auto addParty = [&](const std::string& id, PartyDetailRole role)
	{
		if (id.empty())
			return;
		entries[count].PartyDetailID = id;
		entries[count].PartyDetailRole = role;
		++count;
	};
	addParty(parties.TakeUpFirm, PartyDetailRole::TakeUpFirm);           // 96
	addParty(parties.TakeUpAccount, PartyDetailRole::TakeUpAccount);     // 1000
	addParty(parties.ExecutingFirm, PartyDetailRole::ExecutingFirm);     // 1
	addParty(parties.AlgoOperatorId, PartyDetailRole::Operator);      // 118
	addParty(parties.CustomerAccount, PartyDetailRole::CustomerAccount); // 24

	// Step 4: Append the party group, then an empty regulatory-publications group.
	pos += Sbe::WriteGroup(body + pos, entries, count);
	pos += Sbe::WriteGroup<PartyDetailsDefinitionRequest_NoTrdRegPublications>(body + pos, nullptr, 0);

	// Step 5: Frame the whole body (root + channels); the header block length is the root only.
	return FrameMessage(dst, PartyDetailsDefinitionRequest::TemplateId, PartyDetailsDefinitionRequest::BlockLength, body, pos, 0);
}

// Build a framed PartyDetailsListRequest(537): ask the Order Entry Service Gateway to report a
// registered party card back by its id. Per CME's spec the two filter groups are alternatives:
// naming specific ids means NoRequestingPartyIDs stays EMPTY and NoPartyIDs carries one entry
// per wanted PartyDetailsListReqID with role 1000 (PartyDetailsDefinition), source 'C'. A
// sequenced business message; the caller supplies its number and send time.
inline size_t EncodePartyDetailsListRequest(uint64_t partyDetailsListId, uint64_t partyDetailsListReqId, uint32_t seqNum, uint64_t sendingTimeEpoch, std::span<uint8_t> dst)
{
	// Step 1: The fixed root.
	PartyDetailsListRequest request{};
	request.PartyDetailsListReqID = partyDetailsListReqId;
	request.SendingTimeEpoch = sendingTimeEpoch;
	request.SeqNum = seqNum;

	// Step 2: The one filter entry naming the registered list.
	PartyDetailsListRequest_NoPartyIDs filter{};
	filter.PartyID = partyDetailsListId;
	filter.PartyIDSource = 'C';   // generally accepted market participant identifier
	filter.PartyRole = 1000;      // PartyDetailsDefinition: the id names a registered card

	// Step 3: Root, the empty requesting group, then the filter group, framed with the root's block length.
	uint8_t body[64];
	std::memcpy(body, &request, sizeof(request));
	size_t pos = sizeof(request);
	pos += Sbe::WriteGroup<PartyDetailsListRequest_NoRequestingPartyIDs>(body + pos, nullptr, 0);
	pos += Sbe::WriteGroup(body + pos, &filter, 1);
	return FrameMessage(dst, PartyDetailsListRequest::TemplateId, PartyDetailsListRequest::BlockLength, body, pos, 0);
}

// Build a framed Sequence(506): the heartbeat that keeps the session alive and reports our next outbound sequence number; the lapsed flag tells a peer silent past its keep-alive interval that it must answer at once. Not signed, no trailing field.
inline size_t EncodeSequence(uint64_t uuid, uint32_t nextSeqNo, std::span<uint8_t> dst, KeepAliveLapsed keepAliveLapsed = KeepAliveLapsed::NotLapsed)
{
	// Step 1: Fill the small body.
	Sequence sequence{};
	sequence.UUID = uuid;
	sequence.NextSeqNo = nextSeqNo;
	sequence.FaultToleranceIndicator = FTI::Primary;
	sequence.KeepAliveIntervalLapsed = keepAliveLapsed;

	// Step 2: Frame it (no trailing bytes).
	return FrameMessage(dst, Sequence::TemplateId, Sequence::BlockLength, &sequence, sizeof(sequence), 0);
}

// Build a framed Terminate(507): close the session's binding on purpose (the UUID and its sequence numbers survive for a later Establish); a graceful close carries error code 0, a protocol-violation close names its code (20 = keep-alive lapsed). Not signed, no trailing field.
inline size_t EncodeTerminate(uint64_t uuid, const std::string& reason, std::span<uint8_t> dst, uint16_t errorCodes = 0)
{
	// Step 1: Fill the small body.
	Terminate terminate{};
	terminate.Reason = reason;
	terminate.UUID = uuid;
	terminate.RequestTimestamp = RequestTimestampUtcNow();
	terminate.ErrorCodes = errorCodes;
	terminate.SplitMsg = static_cast<SplitMsg>(255);   // not present

	// Step 2: Frame it (no trailing bytes).
	return FrameMessage(dst, Terminate::TemplateId, Terminate::BlockLength, &terminate, sizeof(terminate), 0);
}

// Build a framed RetransmitRequest(508): ask CME to resend `count` business messages from `fromSeqNo` to recover after a reconnect; `lastUuid` is the session id the numbers belong to — the current one, or a previous session's whose messages CME still keeps for the week. Not signed, no trailing field.
inline size_t EncodeRetransmitRequest(uint64_t uuid, uint32_t fromSeqNo, uint16_t count, std::span<uint8_t> dst, uint64_t lastUuid)
{
	// Step 1: Fill the small body.
	RetransmitRequest request{};
	request.UUID = uuid;
	request.LastUUID = lastUuid;
	request.RequestTimestamp = RequestTimestampUtcNow();
	request.FromSeqNo = fromSeqNo;
	request.MsgCount = count;

	// Step 2: Frame it (no trailing bytes).
	return FrameMessage(dst, RetransmitRequest::TemplateId, RetransmitRequest::BlockLength, &request, sizeof(request), 0);
}

// A non-owning pointer to one complete message located inside a receive buffer — where it is and how to read it.
struct FramedMessage
{
	uint16_t TemplateId = 0;
	uint16_t BlockLength = 0;
	const uint8_t* Body = nullptr;   // first byte of the message body (past both headers)
	size_t TotalLength = 0;          // whole message size, so the caller can advance past it
	Tools::Timestamp NicTimestamp;   // the adapter's arrival stamp of the segment that completed the frame; zero on a kernel socket

	// Reinterpret the body as a generated struct; the caller must have checked the template id first.
	template <typename T>
	const T* As() const
	{
		return reinterpret_cast<const T*>(Body);
	}
};

// Locate one whole message at the front of `buf`; false (out untouched) when no complete message is buffered yet.
inline bool TryFrame(std::span<const uint8_t> buf, FramedMessage& out)
{
	// Step 1: Need at least both headers before anything can be read.
	if (buf.size() < MessagePrefixLength)
		return false;

	// Step 2: Read the framing header; its length tells us how big the whole message is.
	SimpleOpenFramingHeader framing{};
	std::memcpy(&framing, buf.data(), FramingHeaderLength);
	if (buf.size() < framing.MessageLength)
		return false;   // whole message not buffered yet

	// Step 3: Read the message header to learn which template this is.
	MessageHeader header{};
	std::memcpy(&header, buf.data() + FramingHeaderLength, sizeof(MessageHeader));

	// Step 4: Point `out` at the body and record what the caller needs to decode and advance.
	out.TemplateId = header.TemplateId;
	out.BlockLength = header.BlockLength;
	out.Body = buf.data() + MessagePrefixLength;
	out.TotalLength = framing.MessageLength;
	return true;
}

} // namespace ILink3
