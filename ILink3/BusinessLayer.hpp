#pragma once

// The business layer of one connection to a CME market-segment gateway: the order-management
// messages and the party registration they reference, stamped and sent on the session layer's
// sequenced stream. The session decides whether a message may go (Established for new orders and
// replaces, Recovering is enough for a cancel); this fills in what the gateway owns on every order —
// the party id, the sequence number, the send time — and mints the order-request ids CME echoes
// back. A template on the session so it rides any connection the session does, with no virtual call
// on the send path.

#include "ILink3Config.hpp"
#include "ILink3Sbe.hpp"
#include "OrderRequestId.hpp"
#include "SessionLayer.hpp"
#include "Wire.hpp"
#include "Timestamp.hpp"

#include <cstdint>
#include <iostream>
#include <type_traits>

namespace ILink3
{

template <typename Session>
class BusinessLayer
{
	Session& _session;
	const ILink3Config& _ilink3Config;
	uint64_t _partyDetailsListId = 0;          // non-zero once the parties are pre-registered; 0 = on-demand
	uint64_t _orderRequestIdGeneration = 1;    // the generation of the next order-request id: monotonic, clock-seeded on logon, unique across every order and router on this session

public:
	BusinessLayer(Session& session, const ILink3Config& ilink3Config) : _session(session), _ilink3Config(ilink3Config) {}

	// A logon starts the session's business afresh: party registration is per run, and the order-request generation reseeds from the clock so ids stay unique across restarts of the same session.
	void BeginSession()
	{
		_partyDetailsListId = 0;
		_orderRequestIdGeneration = NewUuid();
	}

	// Non-zero once a registered party id is in effect; 0 means on-demand mode.
	uint64_t PartyDetailsListId() const { return _partyDetailsListId; }

	// Adopt a party id registered elsewhere, so every order this session sends references it instead of dragging its own definition.
	void SetPartyDetailsListId(uint64_t partyDetailsListId) { _partyDetailsListId = partyDetailsListId; }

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

	// Send one order-management message (new, cancel, or replace); the caller fills the order details and the gateway stamps the party id, sequence, and send time. An on-demand session first sends a PartyDetailsDefinitionRequest (id 0) that CME applies to what follows. New orders and replaces wait for Established; a cancel — one order's or the whole segment's — may go while still Recovering, since pulling orders back must never wait on the replay. False if the session cannot take the message.
	template <typename Message>
	bool SendOrder(Message message)
	{
		// Step 1: Only send on a session that can take this message.
		constexpr bool isCancel = std::is_same_v<Message, OrderCancelRequest> || std::is_same_v<Message, OrderMassActionRequest>;
		const SessionState state = _session.State();
		const bool canSend = state == SessionState::Established || (isCancel && state == SessionState::Recovering);
		if (!canSend)
			return false;

		// Step 2: On-demand only: define the parties for this message (id 0) as its own message, sent immediately before it.
		if (_partyDetailsListId == 0)
		{
			const size_t partyLength = EncodePartyDetailsDefinitionRequest(_ilink3Config.Parties, /*partyDetailsListReqId*/ 0, _session.NextOutboundSeqNo(), static_cast<uint64_t>(Tools::Timestamp::UtcNow().NanosSinceEpoch), _session.SendBuffer());
			_session.SendSequenced(partyLength, 0);
		}

		// Step 3: Stamp the fields the gateway owns — party id, sequence number, send time — then frame and send.
		message.PartyDetailsListReqID = _partyDetailsListId;
		message.SeqNum = _session.NextOutboundSeqNo();
		message.SendingTimeEpoch = static_cast<uint64_t>(Tools::Timestamp::UtcNow().NanosSinceEpoch);
		const size_t length = FrameMessage(_session.SendBuffer(), Message::TemplateId, Message::BlockLength, &message, sizeof(message), 0);
		_session.SendSequenced(length, RequestIdOf(message));
		return _session.IsOpen();   // false when the send found the connection dead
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
		return SendOrder(NewOrderMassActionRequest(orderRequestId, _session.MarketSegmentId(), _ilink3Config.Parties.AlgoOperatorId, _ilink3Config.Parties.Location)) ? orderRequestId.OrderRequestID : 0;
	}

	// Build the next order-request id for `instrumentId`: a fresh generation packed with the instrument, so a BusinessReject — which echoes only this id, no ClOrdID — routes straight back to that instrument's router. Echoed on every response, so it is not the per-order revision.
	OrderRequestId NextOrderRequestId(int32_t instrumentId) { return OrderRequestId{}.InstrumentId(instrumentId).Generation(_orderRequestIdGeneration++); }

	// Ask the Order Entry Service Gateway to report the registered party card back (the one this session adopted); the report comes back as a sequenced business message through the normal dispatch. False when the session is not open.
	bool RequestPartyDetailsList()
	{
		if (_session.State() != SessionState::Established)
			return false;
		const size_t length = EncodePartyDetailsListRequest(_partyDetailsListId, NewUuid(), _session.NextOutboundSeqNo(), static_cast<uint64_t>(Tools::Timestamp::UtcNow().NanosSinceEpoch), _session.SendBuffer());
		_session.SendSequenced(length, 0);
		return _session.State() == SessionState::Established;
	}

	// Register the trading parties under a freshly minted id (independent of the session id, so a re-registration never collides with a list CME still holds); only the Order Entry Service Gateway accepts this, trading gateways demand id 0. False on any non-accepting reply.
	bool RegisterPartyDetails()
	{
		// Step 1: Only meaningful on an open session.
		if (_session.State() != SessionState::Established)
			return false;

		// Step 2: Send the definition under a freshly minted id, as a sequenced business message.
		const uint64_t registrationId = NewUuid();
		const size_t length = EncodePartyDetailsDefinitionRequest(_ilink3Config.Parties, registrationId, _session.NextOutboundSeqNo(), static_cast<uint64_t>(Tools::Timestamp::UtcNow().NanosSinceEpoch), _session.SendBuffer());
		_session.SendSequenced(length, 0);

		// Step 3: Wait for the reply, skipping heartbeats; a terminate closes the session and gives up.
		FramedMessage message{};
		for (int attempt = 0; attempt < 5; ++attempt)
		{
			if (!_session.ReceiveMessage(message))
			{
				std::cout << "Party registration: no reply; staying on-demand.\n";
				return false;
			}
			if (message.TemplateId == Sequence::TemplateId)
				continue;
			if (message.TemplateId == Terminate::TemplateId)
			{
				std::cout << "CME Terminate during party registration: " << message.As<Terminate>()->ToString() << "\n";
				_session.MarkConnectionDead();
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
		_session.AdvanceInbound();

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
		std::cout << "Party registration rejected: " << ToObjectType(message.TemplateId) << ": " << ToJsonLine(message.TemplateId, message.Body) << "\n";
		return false;
	}
};

} // namespace ILink3
