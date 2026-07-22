#pragma once

// Bridges the trading server and CME for one instrument: it turns the server's order intents
// (create / amend / cancel, expressed in ticks and lots) into iLink3 order messages, and turns
// CME's execution reports back into the server's order events (accepted, rejected, filled). One
// router exists per allocated instrument.
//
// The single thread that owns the segment's gateway drives this router for both directions —
// it drains order intents and sends, and it reads execution reports and reconciles — so no
// locking is needed anywhere here.
//
// The router keeps no order book of its own: the server's shared order state is the single
// record. A client order id is a packed value carrying the order's client, strategy,
// instrument, and generation, and it rides to the exchange and back as the order's constant
// text ClOrdID (formatted and parsed on the stack). An order's identity, revision, resting
// profile, and exchange order id are all read back from the shared state keyed by that id;
// the only state held here is a small ring of in-flight requests, so a reject (which carries
// no price/size) can still be attributed to the exact revision and profile it refused.
//
// Prices cross a scale change at this boundary. The server works in ticks; the wire wants the
// exchange (Globex) price, which is a whole number of raw increments. One server tick equals a
// fixed Globex-price step, precomputed once as a nine-decimal mantissa, so turning a tick count
// into a wire price is a single multiply.

#include "ILink3Sbe.hpp"
#include "MarketSegmentGateway.hpp"
#include "Wire.hpp"
#include "Order.hpp"             // Execution::OrderTarget / OrderState / OrderRejected / Fill
#include "OrderIdAllocator.hpp"  // the client order id <-> global index packing
#include "String.hpp"
#include "Timestamp.hpp"

#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <string>
#include <vector>

namespace ILink3
{

template <typename Gateway>
class BasicInstrumentRouter
{
	// ---- fixed identity + routing (set once) ----
	int32_t _instrumentId;                 // the server's compact id for this instrument
	int32_t _securityId;                   // CME's id, named on the wire
	Gateway* _gateway;                     // the session this instrument's orders go out on
	int64_t _globexTickMantissa;           // wire price step (PRICE9 mantissa) per one server tick
	std::string _senderId;                 // operator id stamped on each order (built once)
	std::string _location;                 // desk location stamped on each order (built once)

	// ---- in-flight requests (owned by the single driving thread) ----

	// What one in-flight request asked for, keyed by its session-unique id: the revision and
	// the requested price/size. Acknowledgments describe the order themselves, but a REJECT
	// describes nothing — the saved profile is the only record of what was refused.
	struct Request
	{
		uint64_t RequestId = 0;   // 0 = empty slot (never a real id; the counter is clock-seeded)
		int32_t Seq = 0;
		Execution::OrderProfile OrderProfile{};

		bool IsEmpty() const { return RequestId == 0; }
	};

	// This instrument's in-flight requests, until their responses take them. A ring, not a
	// map: requests push in order and are almost always answered promptly, so the outstanding
	// window stays tiny; taking an entry frees its slot and the read frontier compacts past
	// consumed slots, so a live entry is only overwritten once a full capacity of requests on
	// THIS instrument sit genuinely unanswered. One thread drives both sides — all plain.
	class OrderRequestRing
	{
		static constexpr uint64_t Capacity = 1 << 16;
		std::vector<Request> _entries = std::vector<Request>(Capacity);
		uint64_t _writeIndex = 0;
		uint64_t _readIndex = 0;

	public:
		// Remember what `requestId` asked for; always claims the next slot.
		void Push(uint64_t requestId, int32_t seq, Execution::OrderProfile profile)
		{
			_entries[_writeIndex & (Capacity - 1)] = Request{requestId, seq, profile};
			++_writeIndex;
		}

		// Find `requestId`, hand back its request, and free the slot; empty on a miss. The
		// scan is bounded by the genuinely outstanding window.
		Request Take(uint64_t requestId)
		{
			// Step 1: A lapped ring has lost its oldest entries; never scan what is gone.
			if (_writeIndex - _readIndex > Capacity)
				_readIndex = _writeIndex - Capacity;

			// Step 2: Oldest first; on the find, free the slot and compact the frontier.
			for (uint64_t index = _readIndex; index < _writeIndex; ++index)
			{
				Request& entry = _entries[index & (Capacity - 1)];
				if (entry.RequestId == requestId && requestId != 0)
				{
					const Request taken = entry;
					entry.RequestId = 0;   // taken (0 marks the slot empty)
					while (_readIndex < _writeIndex && _entries[_readIndex & (Capacity - 1)].RequestId == 0)
						++_readIndex;   // compact past consumed slots at the front
					return taken;
				}
			}
			return Request{};
		}
	};
	OrderRequestRing _requests;

	// The last state the server acked for this order — the single confirmed-state source —
	// or an empty state when the reader is unwired or the id no longer matches (a reused slot).
	Execution::OrderState LastAcked(uint64_t clientOrderId)
	{
		if (ReadOrderState)
		{
			Execution::OrderState state = ReadOrderState(clientOrderId);
			if (state.OrderHeader.OrderId == clientOrderId)
				return state;
		}
		return Execution::OrderState{};
	}

public:
	// Called with the server's events for this instrument once each execution report is decoded.
	// The owner wires these to the server (or, in a test, to a printer).
	std::function<void(const Execution::OrderState&)> OnOrderState;
	std::function<void(const Execution::OrderRejected&, const std::string&)> OnOrderRejected;
	std::function<void(const Execution::Fill&)> OnFill;

	// Wired by the owner: the strategy's latest order target for a client order id, straight
	// from the shared target array. Read when a create's acknowledgment lands, to send any
	// newer revision the strategy asked for while the create was still in flight.
	std::function<Execution::OrderTarget(uint64_t clientOrderId)> ReadOrderTarget;

	// Wired by the owner: the last ACKED order state for a client order id, from the server's
	// shared state array — the durable truth a fill is attributed to (it outlives this
	// router: a fill recovered after a restart still finds the revision acked before it).
	std::function<Execution::OrderState(uint64_t clientOrderId)> ReadOrderState;

	// The order-lifecycle moments the queue tracking cares about: an order (or new price) going
	// to the wire, the exchange naming it, our remaining size changing, and it being done.
	std::function<void(uint64_t clientOrderId, int32_t ticks, int32_t quantity, bool isBid)> OnOrderSent;
	std::function<void(uint64_t clientOrderId, uint64_t exchangeOrderId)> OnOrderLive;
	std::function<void(uint64_t clientOrderId, int32_t remainingQuantity)> OnOrderQuantity;
	std::function<void(uint64_t clientOrderId)> OnOrderDone;

	BasicInstrumentRouter(int32_t instrumentId, int32_t securityId, Gateway* gateway,
	                 double tickSize, double displayFactor, const std::string& senderId,
	                 const std::string& location)
		: _instrumentId(instrumentId),
		  _securityId(securityId),
		  _gateway(gateway),
		  // One server tick = tickSize display units = tickSize/displayFactor raw Globex units;
		  // times a billion gives the nine-decimal mantissa the wire carries.
		  _globexTickMantissa(static_cast<int64_t>(std::llround(tickSize / displayFactor)) * 1'000'000'000LL),
		  _senderId(senderId),
		  _location(location)
	{
	}

	int32_t InstrumentId() const { return _instrumentId; }
	int32_t SecurityID() const { return _securityId; }
	const Gateway* GatewayUsed() const { return _gateway; }

	// Route one order intent from the server to CME.
	void OnOrderTarget(const Execution::OrderTarget& target)
	{
		switch (target.OrderTargetAction)
		{
			case Execution::OrderTargetAction::Create: SendNew(target); break;
			case Execution::OrderTargetAction::Amend:  SendReplace(target); break;
			case Execution::OrderTargetAction::Cancel: SendCancel(target); break;
		}
	}

	// Pull the client order id out of any execution report, so the owner can route the message
	// to the right instrument's router (the instrument id is packed inside the client order id).
	static bool TryGetClientOrderId(const FramedMessage& message, uint64_t& clientOrderId)
	{
		switch (message.TemplateId)
		{
			case ExecutionReportNew::TemplateId:           return TryParseClientOrderId(message.As<ExecutionReportNew>()->ClOrdID, clientOrderId);
			case ExecutionReportModify::TemplateId:        return TryParseClientOrderId(message.As<ExecutionReportModify>()->ClOrdID, clientOrderId);
			case ExecutionReportCancel::TemplateId:        return TryParseClientOrderId(message.As<ExecutionReportCancel>()->ClOrdID, clientOrderId);
			case ExecutionReportTradeOutright::TemplateId: return TryParseClientOrderId(message.As<ExecutionReportTradeOutright>()->ClOrdID, clientOrderId);
			case ExecutionReportReject::TemplateId:        return TryParseClientOrderId(message.As<ExecutionReportReject>()->ClOrdID, clientOrderId);
			case OrderCancelReject::TemplateId:            return TryParseClientOrderId(message.As<OrderCancelReject>()->ClOrdID, clientOrderId);
			case OrderCancelReplaceReject::TemplateId:     return TryParseClientOrderId(message.As<OrderCancelReplaceReject>()->ClOrdID, clientOrderId);
			default: return false;
		}
	}

	// Reconcile one execution report and publish the resulting server event: the message's
	// template selects the report type, and the report reconciles itself below.
	void OnExecutionReport(const FramedMessage& message)
	{
		switch (message.TemplateId)
		{
			case ExecutionReportNew::TemplateId:           OnOrderChanged(*message.As<ExecutionReportNew>()); break;
			case ExecutionReportModify::TemplateId:        OnOrderChanged(*message.As<ExecutionReportModify>()); break;
			case ExecutionReportCancel::TemplateId:        OnOrderChanged(*message.As<ExecutionReportCancel>()); break;
			case ExecutionReportTradeOutright::TemplateId: OnOrderChanged(*message.As<ExecutionReportTradeOutright>()); break;
			case ExecutionReportReject::TemplateId:        OnOrderChanged(*message.As<ExecutionReportReject>()); break;
			case OrderCancelReject::TemplateId:            OnOrderChanged(*message.As<OrderCancelReject>()); break;
			case OrderCancelReplaceReject::TemplateId:     OnOrderChanged(*message.As<OrderCancelReplaceReject>()); break;
			default: break;
		}
	}

	// Reconcile any execution report — one body for every kind, reading the wire report in
	// place (no copy). The report's own type picks the branch at compile time, so each branch
	// sees exactly the fields that report carries. The prologue resolves the order and the
	// revision once; the branch publishes. A fill is the telling exception: it answers no
	// request, so it consumes none and keeps the last acked revision — a trade re-confirms
	// nothing. Everything published follows the seam's contract: an OrderState always carries
	// the last acked revision and profile; an OrderRejected mirrors the exact target refused.
	template <typename Report>
	void OnOrderChanged(const Report& report)
	{
		uint64_t clientOrderId = 0;
		if (!TryParseClientOrderId(report.ClOrdID, clientOrderId))
			return;
		const Tools::Timestamp exchangeTime(static_cast<int64_t>(report.TransactTime));
		const Execution::OrderState acked = LastAcked(clientOrderId);

		if constexpr (std::is_same_v<Report, ExecutionReportTradeOutright>)
		{
			// A trade on the working order: publish the fill, then the order's advanced state.
			Execution::Fill fill{};
			fill.OrderHeader = MakeHeader(clientOrderId, acked.OrderHeader.Seq, exchangeTime);
			fill.FillType = report.AggressorIndicator == BooleanFlag::True ? Execution::FillType::Taker : Execution::FillType::Maker;
			fill.FillId = report.SecExecID;
			fill.OrderProfile = ProfileFrom(report.LastPx.Mantissa, report.LastQty, report.Side);
			if (OnFill)
				OnFill(fill);

			const bool done = report.LeavesQty == 0;
			if (done && OnOrderDone)
				OnOrderDone(clientOrderId);
			else if (!done && OnOrderQuantity)
				OnOrderQuantity(clientOrderId, static_cast<int32_t>(report.LeavesQty));

			// The resting profile and revision are the last acked (the report's own price/size
			// back the rare case where no ack has landed yet).
			const Execution::OrderProfile resting = acked.OrderHeader.OrderId == clientOrderId
				? acked.OrderProfile : ProfileFrom(report.Price.Mantissa, report.OrderQty, report.Side);
			PublishState(clientOrderId, acked.OrderHeader.Seq,
				done ? Execution::OrderStateStatus::Done : Execution::OrderStateStatus::Active,
				resting, SignedQuantity(report.CumQty, report.Side), exchangeTime, report.OrderID);
		}
		else
		{
			// Every other report answers a request: the echo resolves the revision, and on a
			// reject the exact price/size that was refused (the report carries neither).
			const Request request = _requests.Take(report.OrderRequestID);
			const int32_t seq = !request.IsEmpty() ? request.Seq : acked.OrderHeader.Seq;

			if constexpr (std::is_same_v<Report, ExecutionReportNew>)
			{
				// Accepted: adopt CME's order id (the preferred locator from now on), arm the
				// queue, and publish the confirmed state. Any cancel/replace that arrived while
				// the create was in flight was already sent — it located the order by its client
				// order id — so there is nothing to replay here.
				if (OnOrderLive)
					OnOrderLive(clientOrderId, report.OrderID);
				PublishState(clientOrderId, seq, Execution::OrderStateStatus::Active,
					ProfileFrom(report.Price.Mantissa, report.OrderQty, report.Side), 0, exchangeTime, report.OrderID);
			}
			else if constexpr (std::is_same_v<Report, ExecutionReportModify>)
			{
				// Replace confirmed: the new price/size is now the order's state.
				if (OnOrderLive)
					OnOrderLive(clientOrderId, report.OrderID);
				PublishState(clientOrderId, seq, Execution::OrderStateStatus::Active,
					ProfileFrom(report.Price.Mantissa, report.OrderQty, report.Side),
					SignedQuantity(report.CumQty, report.Side), exchangeTime, report.OrderID);
			}
			else if constexpr (std::is_same_v<Report, ExecutionReportCancel>)
			{
				// Cancelled and done; it rested at the last acked profile until now.
				PublishState(clientOrderId, seq, Execution::OrderStateStatus::Done, acked.OrderProfile, 0, exchangeTime, report.OrderID);
				if (OnOrderDone)
					OnOrderDone(clientOrderId);
			}
			else if constexpr (std::is_same_v<Report, ExecutionReportReject>)
			{
				// The order never worked: publish the rejection mirroring the exact create target
				// refused (the saved request, else the echo).
				if (OnOrderDone)
					OnOrderDone(clientOrderId);
				const Execution::OrderProfile refused = !request.IsEmpty() ? request.OrderProfile
					: ProfileFrom(report.Price.Mantissa, report.OrderQty, report.Side);
				PublishRejected(MakeHeader(clientOrderId, seq), Execution::OrderTargetAction::Create,
					Execution::OrderRejectedSource::Exchange, refused, {}, report.Text.ToString());
			}
			else if constexpr (std::is_same_v<Report, OrderCancelReject> || std::is_same_v<Report, OrderCancelReplaceReject>)
			{
				// The order stays working as it was; publish the rejection mirroring the exact
				// cancel/replace target refused.
				constexpr Execution::OrderTargetAction action = std::is_same_v<Report, OrderCancelReject>
					? Execution::OrderTargetAction::Cancel : Execution::OrderTargetAction::Amend;
				const Execution::OrderProfile refused = !request.IsEmpty() ? request.OrderProfile : acked.OrderProfile;
				PublishModifyReject(clientOrderId, action, report.Text.ToString(), seq, refused);
			}
		}
	}

private:
	// True once the shared order state shows this exact id as a live order (generation
	// included, so a report against a since-reused slot does not match).
	bool Exists(uint64_t clientOrderId)
	{
		return LastAcked(clientOrderId).OrderHeader.OrderId == clientOrderId;
	}

	// The tag 37 OrderID a cancel/replace should carry: the exchange's own id once the order
	// is accepted (it takes precedence at the exchange), or the "absent" null before then, so
	// the exchange locates the order by its constant client order id instead.
	uint64_t LocatorOrderId(uint64_t clientOrderId)
	{
		constexpr uint64_t OrderIdNull = UINT64_MAX;   // uInt64NULL nullValue for tag 37
		const uint64_t exchangeOrderId = LastAcked(clientOrderId).ExchangeOrderId;
		return exchangeOrderId != 0 ? exchangeOrderId : OrderIdNull;
	}

	// ---- outbound ----

	// Send a new order. The server has already written this order's Seq-0 state, so there is
	// no slot to claim here — the shared order state is the single record.
	void SendNew(const Execution::OrderTarget& target)
	{
		const uint64_t clientOrderId = target.OrderHeader.OrderId;
		const SideReq side = target.OrderProfile.Sign() >= 0 ? SideReq::Buy : SideReq::Sell;
		const uint32_t quantity = static_cast<uint32_t>(std::abs(target.OrderProfile.Quantity));
		const int64_t priceMantissa = static_cast<int64_t>(target.OrderProfile.Ticks) * _globexTickMantissa;

		const uint64_t requestId = _gateway->NextOrderRequestId();
		_requests.Push(requestId, target.OrderHeader.Seq, target.OrderProfile);
		NewOrderSingle order = NewLimitOrder(_securityId, side, quantity, priceMantissa,
			std::string(), _senderId, 0, requestId, _location, !target.OrderHeader.OrderId.IsAlgoOrder());
		FormatClientOrderId(clientOrderId, order.ClOrdID);
		if (OnOrderSent)
			OnOrderSent(clientOrderId, target.OrderProfile.Ticks, static_cast<int32_t>(quantity), side == SideReq::Buy);
		if (!_gateway->SendNewOrderSingle(order))
			FailUnsent(clientOrderId);   // the session is down; the exchange never saw this order
	}

	// Cancel a working order. The order is located by its constant client order id (tag 11),
	// so a cancel needs no wait for the acknowledgment: even before the create is acked, the
	// exchange processes this session's messages in order, so the create rests by the time it
	// reads the cancel. The exchange order id (tag 37) is supplied once known — it takes
	// precedence — and left absent otherwise, when the client order id does the locating.
	void SendCancel(const Execution::OrderTarget& target)
	{
		const uint64_t clientOrderId = target.OrderHeader.OrderId;
		if (!Exists(clientOrderId))
		{
			RejectUnsendable(target, Execution::OrderRejectedReason::OrderNotFound, "cancel: no such order");
			return;
		}

		const SideReq side = LastAcked(clientOrderId).OrderProfile.Sign() >= 0 ? SideReq::Buy : SideReq::Sell;
		const uint64_t requestId = _gateway->NextOrderRequestId();
		_requests.Push(requestId, target.OrderHeader.Seq, target.OrderProfile);
		OrderCancelRequest cancel = NewCancel(_securityId, side, LocatorOrderId(clientOrderId),
			std::string(), _senderId, requestId, _location, !target.OrderHeader.OrderId.IsAlgoOrder());
		FormatClientOrderId(clientOrderId, cancel.ClOrdID);
		if (!_gateway->SendOrderCancel(cancel))
			PublishModifyReject(clientOrderId, Execution::OrderTargetAction::Cancel,
				"session down: cancel not sent", target.OrderHeader.Seq, target.OrderProfile);
	}

	// Move a working order to a new price/size. Like the cancel, it locates the order by its
	// constant client order id and so needs no wait for the acknowledgment; the exchange order
	// id is supplied once known and left absent otherwise.
	void SendReplace(const Execution::OrderTarget& target)
	{
		const uint64_t clientOrderId = target.OrderHeader.OrderId;
		if (!Exists(clientOrderId))
		{
			RejectUnsendable(target, Execution::OrderRejectedReason::OrderNotFound, "replace: no such order");
			return;
		}

		const SideReq side = target.OrderProfile.Sign() >= 0 ? SideReq::Buy : SideReq::Sell;
		const uint32_t quantity = static_cast<uint32_t>(std::abs(target.OrderProfile.Quantity));
		const int64_t priceMantissa = static_cast<int64_t>(target.OrderProfile.Ticks) * _globexTickMantissa;

		const uint64_t requestId = _gateway->NextOrderRequestId();
		_requests.Push(requestId, target.OrderHeader.Seq, target.OrderProfile);
		OrderCancelReplaceRequest replace = NewReplace(_securityId, side, LocatorOrderId(clientOrderId),
			quantity, priceMantissa, _senderId, requestId, _location, !target.OrderHeader.OrderId.IsAlgoOrder());
		FormatClientOrderId(clientOrderId, replace.ClOrdID);
		if (OnOrderSent)
			OnOrderSent(clientOrderId, target.OrderProfile.Ticks,
				static_cast<int32_t>(quantity), side == SideReq::Buy);
		if (!_gateway->SendOrderCancelReplace(replace))
			PublishModifyReject(clientOrderId, Execution::OrderTargetAction::Amend,
				"session down: replace not sent", target.OrderHeader.Seq, target.OrderProfile);
	}

	// ---- publishing ----

	// One order header for a report on this router's instrument. The client, strategy, and
	// instrument ids are packed inside the client order id (the order carries them from
	// creation) and read back through the header's derived accessors — nothing to stamp here.
	Execution::OrderHeader MakeHeader(uint64_t clientOrderId, int32_t seq, Tools::Timestamp exchangeTime = Tools::Timestamp(0)) const
	{
		Execution::OrderHeader header{};
		header.OrderId = clientOrderId;
		header.Seq = seq;
		header.ExchangeTimestamp = exchangeTime;
		return header;
	}

	// Publish one order state — the order's last acked revision, profile, status, and the
	// exchange order id (the cancel/replace locator, carried on the shared state).
	void PublishState(uint64_t clientOrderId, int32_t seq, Execution::OrderStateStatus status,
	                  const Execution::OrderProfile& profile, int32_t quantityFilled, Tools::Timestamp exchangeTime,
	                  uint64_t exchangeOrderId)
	{
		Execution::OrderState state{};
		state.OrderHeader = MakeHeader(clientOrderId, seq, exchangeTime);
		state.ExchangeOrderId = exchangeOrderId;
		state.OrderStateStatus = status;
		state.OrderProfile = profile;
		state.QuantityFilled = quantityFilled;
		if (OnOrderState)
			OnOrderState(state);
	}

	// Publish one order rejection — mirroring exactly the order target refused: its header
	// (revision included, ids packed in the client order id), action, and price/size.
	void PublishRejected(Execution::OrderHeader header, Execution::OrderTargetAction action,
	                     Execution::OrderRejectedSource source, const Execution::OrderProfile& profile,
	                     Tools::Bitset64 reasons, const std::string& text)
	{
		Execution::OrderRejected rejected{};
		rejected.OrderHeader = header;
		rejected.OrderTargetAction = action;
		rejected.OrderRejectedSource = source;
		rejected.OrderProfile = profile;
		rejected.OrderRejectedReasons = reasons;
		if (OnOrderRejected)
			OnOrderRejected(rejected, text);
	}

	// A refused cancel or replace (from the exchange or a dead session): the order stays
	// working as it was. On a refused replace, re-arm the queue tracking at the still-acked
	// price before publishing the rejection.
	void PublishModifyReject(uint64_t clientOrderId, Execution::OrderTargetAction action,
	                         const std::string& text, int32_t seq, const Execution::OrderProfile& refusedProfile)
	{
		const Execution::OrderState acked = LastAcked(clientOrderId);
		const Execution::OrderProfile working = acked.OrderProfile;
		if (action == Execution::OrderTargetAction::Amend && acked.ExchangeOrderId != 0 && working.Quantity != 0)
		{
			if (OnOrderSent)
				OnOrderSent(clientOrderId, working.Ticks, std::abs(working.Quantity), working.Sign() >= 0);
			if (OnOrderLive)
				OnOrderLive(clientOrderId, acked.ExchangeOrderId);
		}
		PublishRejected(MakeHeader(clientOrderId, seq), action, Execution::OrderRejectedSource::Exchange, refusedProfile, {}, text);
	}

	// A cancel or replace the router cannot send — the order is unknown to the shared state:
	// reject the exact target at once so the strategy is never left believing a dropped intent
	// is working.
	void RejectUnsendable(const Execution::OrderTarget& target, Execution::OrderRejectedReason reason, const std::string& text)
	{
		Tools::Bitset64 reasons{};
		reasons.Set(static_cast<int32_t>(reason));
		PublishRejected(target.OrderHeader, target.OrderTargetAction, Execution::OrderRejectedSource::Server, target.OrderProfile, reasons, text);
	}

	// An order the exchange never saw (its send died with the connection): disarm the queue
	// tracking and reject the exact target so the strategy can decide again.
	void FailUnsent(uint64_t clientOrderId)
	{
		const Execution::OrderTarget target = ReadOrderTarget ? ReadOrderTarget(clientOrderId) : Execution::OrderTarget{};
		const bool valid = target.OrderHeader.OrderId == clientOrderId;
		if (OnOrderDone)
			OnOrderDone(clientOrderId);
		PublishRejected(valid ? target.OrderHeader : MakeHeader(clientOrderId, 0), Execution::OrderTargetAction::Create,
			Execution::OrderRejectedSource::Server, valid ? target.OrderProfile : Execution::OrderProfile{}, {},
			"session down: order never reached the exchange");
	}

	// ---- helpers ----

	// A view over a fixed-width text field, up to its first null, without copying — for the
	// reject reason carried straight into the published event.
	template <size_t N>
	static std::string_view TextView(const Tools::StringN<N>& field)
	{
		size_t length = 0;
		while (length < N && field.Chars[length] != 0)
			++length;
		return std::string_view(reinterpret_cast<const char*>(field.Chars), length);
	}

	// A wire quantity as the server's signed convention: positive buys, negative sells.
	static int32_t SignedQuantity(uint32_t quantity, SideReq side)
	{
		return side == SideReq::Buy ? static_cast<int32_t>(quantity) : -static_cast<int32_t>(quantity);
	}

	// Rebuild the server's tick/lot view of an order from an execution report's price and size.
	Execution::OrderProfile ProfileFrom(int64_t priceMantissa, uint32_t orderQty, SideReq side) const
	{
		Execution::OrderProfile profile{};
		profile.Ticks = _globexTickMantissa != 0 ? static_cast<int32_t>(priceMantissa / _globexTickMantissa) : 0;
		profile.Quantity = SignedQuantity(orderQty, side);
		return profile;
	}

	// Write the id into an order's text ClOrdID field, via the stack (no allocation).
	static void FormatClientOrderId(uint64_t clientOrderId, Tools::StringN<20>& clOrdId)
	{
		char buffer[24];
		char* end = std::to_chars(buffer, buffer + sizeof(buffer) - 1, clientOrderId).ptr;
		*end = '\0';
		clOrdId.Set(buffer);
	}

	// Read the id back out of a report's text ClOrdID field, straight from the fixed chars.
	static bool TryParseClientOrderId(const Tools::StringN<20>& clOrdId, uint64_t& value)
	{
		const char* begin = reinterpret_cast<const char*>(clOrdId.Chars);
		size_t length = 0;
		while (length < clOrdId.Capacity && clOrdId.Chars[length] != 0)
			++length;
		return length > 0 && std::from_chars(begin, begin + length, value).ec == std::errc{};
	}
};

// The kernel-socket form, matching the plain MarketSegmentGateway.
using InstrumentRouter = BasicInstrumentRouter<MarketSegmentGateway>;

} // namespace ILink3
