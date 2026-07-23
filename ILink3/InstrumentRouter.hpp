#pragma once

// Bridges the trading server and CME for one instrument: it turns the server's order intents
// (create / amend / cancel, in ticks and lots) into iLink3 order messages, and turns CME's
// execution reports back into the server's order events (accepted, rejected, filled). One
// router per allocated instrument; the single thread that owns the segment's gateway drives
// both directions, so nothing here locks.
//
// The router keeps no order book of its own — the server's shared order state is the single
// record. A client order id packs the order's client, strategy, instrument, and generation and
// rides to the exchange and back as its constant text ClOrdID; identity, revision, resting
// profile, and exchange order id are all read from the shared state keyed by it. The only state
// held here is a small ring of in-flight requests, so a reject (which carries no price/size)
// can still be attributed to the exact revision it refused. Prices cross a scale change here:
// one server tick is a fixed Globex-price step (a precomputed nine-decimal mantissa), so a tick
// count becomes a wire price in one multiply.

#include "ILink3Sbe.hpp"
#include "TickDivision.hpp"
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
	Schema::TickDivision _tickDivision;          // exact tick<->price conversion for this instrument
	std::string _senderId;                 // operator id stamped on each order (built once)
	std::string _location;                 // desk location stamped on each order (built once)

	// ---- in-flight requests (owned by the single driving thread) ----

	// What one in-flight request asked for, keyed by its session-unique id: a reject carries no
	// price/size, so this saved profile is the only record of what was refused.
	struct OrderRequest
	{
		uint64_t RequestId = 0;   // 0 = empty slot
		int32_t Seq = 0;
		Execution::OrderProfile OrderProfile{};

		bool IsEmpty() const { return RequestId == 0; }
	};

	// This instrument's in-flight requests until their responses take them. A ring, not a map:
	// pushes are in order and answered promptly, so a live entry is overwritten only if a full
	// capacity of requests sit genuinely unanswered.
	class OrderRequestRing
	{
		static constexpr uint64_t Capacity = 1 << 16;
		std::vector<OrderRequest> _entries = std::vector<OrderRequest>(Capacity);
		uint64_t _writeIndex = 0;
		uint64_t _readIndex = 0;

	public:
		// Remember what `orderRequestId` asked for; always claims the next slot.
		void Push(uint64_t orderRequestId, int32_t seq, Execution::OrderProfile orderProfile)
		{
			_entries[_writeIndex & (Capacity - 1)] = OrderRequest{orderRequestId, seq, orderProfile};
			++_writeIndex;
		}

		// Find `orderRequestId`, hand back its request, and free the slot; empty on a miss. The
		// scan is bounded by the genuinely outstanding window.
		OrderRequest Take(uint64_t orderRequestId)
		{
			// Step 1: A lapped ring has lost its oldest entries; never scan what is gone.
			if (_writeIndex - _readIndex > Capacity)
				_readIndex = _writeIndex - Capacity;

			// Step 2: Oldest first; on the find, free the slot and compact the frontier.
			for (uint64_t index = _readIndex; index < _writeIndex; ++index)
			{
				OrderRequest& entry = _entries[index & (Capacity - 1)];
				if (entry.RequestId == orderRequestId && orderRequestId != 0)
				{
					const OrderRequest taken = entry;
					entry.RequestId = 0;   // taken
					while (_readIndex < _writeIndex && _entries[_readIndex & (Capacity - 1)].RequestId == 0)
						++_readIndex;   // compact past consumed slots
					return taken;
				}
			}
			return OrderRequest{};
		}
	};
	OrderRequestRing _requests;

	// The last state the server acked for this order, or empty when the id no longer matches.
	Execution::OrderState LastAcked(uint64_t clientOrderId)
	{
		if (ReadOrderState)
		{
			Execution::OrderState orderState = ReadOrderState(clientOrderId);
			if (orderState.OrderHeader.OrderId == clientOrderId)
				return orderState;
		}
		return Execution::OrderState{};
	}

public:
	// The server events this router publishes; the owner wires them to the server (or a test printer).
	std::function<void(const Execution::OrderState&)> OrderState;
	std::function<void(const Execution::OrderRejected&, const std::string&)> OrderRejected;
	std::function<void(const Execution::Fill&)> OnFill;

	// Wired by the owner: the last acked order state for a client order id (a fill's durable truth).
	std::function<Execution::OrderState(uint64_t clientOrderId)> ReadOrderState;

	// The order-lifecycle moments the queue tracker cares about: sent, live, size-changed, done.
	std::function<void(uint64_t clientOrderId, int32_t ticks, int32_t quantity, bool isBid)> OnOrderSent;
	std::function<void(uint64_t clientOrderId, uint64_t exchangeOrderId)> OnOrderLive;
	std::function<void(uint64_t clientOrderId, int32_t remainingQuantity)> OnOrderQuantity;
	std::function<void(uint64_t clientOrderId)> OnOrderDone;

	BasicInstrumentRouter(int32_t instrumentId, int32_t securityId, Gateway* gateway, double tickSize, double displayFactor, const std::string& senderId, const std::string& location)
		: _instrumentId(instrumentId), _securityId(securityId), _gateway(gateway), _tickDivision(Schema::TickDivision::FromDisplayTick(tickSize, displayFactor)), _senderId(senderId), _location(location)
	{
	}

	int32_t InstrumentId() const { return _instrumentId; }
	int32_t SecurityID() const { return _securityId; }
	const Gateway* GatewayUsed() const { return _gateway; }

	// Route one order intent to CME — one body for create, amend, and cancel. A cancel or replace
	// locates the order by its constant client order id (tag 11), so it needs no create ack.
	void OnOrderTarget(const Execution::OrderTarget& orderTarget)
	{
		const Execution::OrderTargetAction action = orderTarget.OrderTargetAction;
		const uint64_t clientOrderId = orderTarget.OrderHeader.OrderId;
		const Execution::OrderState acked = LastAcked(clientOrderId);

		// Step 1: The shared wire ingredients. The risk layer already rejected a cancel/replace
		// naming an unknown order before routing, so anything here is a known order; a cancel's
		// side is the resting order's, and tag 37 is null until the exchange's id is known.
		const bool isCreate = action == Execution::OrderTargetAction::Create;
		const bool isCancel = action == Execution::OrderTargetAction::Cancel;
		const SideReq side = (isCancel ? acked.OrderProfile : orderTarget.OrderProfile).Sign() >= 0 ? SideReq::Buy : SideReq::Sell;
		const uint32_t quantity = static_cast<uint32_t>(std::abs(orderTarget.OrderProfile.Quantity));
		const int64_t priceMantissa = _tickDivision.ToPriceMantissa(orderTarget.OrderProfile.Ticks);
		const uint64_t exchangeOrderId = acked.ExchangeOrderId != 0 ? acked.ExchangeOrderId : UINT64_MAX;
		const bool isAlgoOrder = orderTarget.OrderHeader.OrderId.IsAlgoOrder();
		const uint64_t orderRequestId = _gateway->NextOrderRequestId();
		_requests.Push(orderRequestId, orderTarget.OrderHeader.Seq, orderTarget.OrderProfile);
		if (!isCancel)
			QueueSent(clientOrderId, orderTarget.OrderProfile);

		// Step 2: Build and send this action's wire message.
		bool sent = false;
		if (isCreate)
			sent = _gateway->SendOrder(NewLimitOrder(_securityId, side, quantity, priceMantissa, clientOrderId, _senderId, 0, orderRequestId, _location, !isAlgoOrder));
		else if (isCancel)
			sent = _gateway->SendOrder(NewCancel(_securityId, side, exchangeOrderId, clientOrderId, _senderId, orderRequestId, _location, !isAlgoOrder));
		else
			sent = _gateway->SendOrder(NewReplace(_securityId, side, exchangeOrderId, quantity, priceMantissa, clientOrderId, _senderId, orderRequestId, _location, !isAlgoOrder));

		// Step 3: A failed send means the session is down and the exchange never saw the message.
		if (!sent)
		{
			// Settle the queue tracker — disarm a create, roll a replace back — then reject.
			if (isCreate)
				QueueDone(clientOrderId);
			else
				RearmQueue(clientOrderId, action, acked.OrderProfile, acked.ExchangeOrderId);
			OnOrderRejected(orderTarget.OrderHeader, action, Execution::OrderRejectedSource::Server, orderTarget.OrderProfile, {}, "session down: request never reached the exchange");
		}
	}

	// Decode this message as its concrete report type and hand it to `visit`; false if not an
	// execution report. The one runtime-to-compile-time dispatch; visit is a template parameter,
	// so it inlines into the switch (no indirect call, no copy).
	template <typename Visitor>
	static bool VisitReport(const FramedMessage& message, Visitor&& visit)
	{
		switch (message.TemplateId)
		{
			case ExecutionReportNew::TemplateId:           visit(*message.As<ExecutionReportNew>()); return true;
			case ExecutionReportModify::TemplateId:        visit(*message.As<ExecutionReportModify>()); return true;
			case ExecutionReportCancel::TemplateId:        visit(*message.As<ExecutionReportCancel>()); return true;
			case ExecutionReportTradeOutright::TemplateId: visit(*message.As<ExecutionReportTradeOutright>()); return true;
			case ExecutionReportReject::TemplateId:        visit(*message.As<ExecutionReportReject>()); return true;
			case OrderCancelReject::TemplateId:            visit(*message.As<OrderCancelReject>()); return true;
			case OrderCancelReplaceReject::TemplateId:     visit(*message.As<OrderCancelReplaceReject>()); return true;
			default: return false;
		}
	}

	// Pull the client order id (instrument id packed inside) out of any report, for routing.
	static bool TryGetClientOrderId(const FramedMessage& message, uint64_t& clientOrderId)
	{
		bool parsed = false;
		VisitReport(message, [&](const auto& report) { parsed = TryParseClientOrderId(report.ClOrdID, clientOrderId); });
		return parsed;
	}

	// Reconcile one execution report: a state change advances the order, a modify-reject does not.
	void OnExecutionReport(const FramedMessage& message)
	{
		VisitReport(message, [this](const auto& report)
		{
			using Report = std::decay_t<decltype(report)>;
			if constexpr (std::is_same_v<Report, OrderCancelReject> || std::is_same_v<Report, OrderCancelReplaceReject>)
				OnOrderChangeRejected(report);
			else
				OnOrderChanged(report);
		});
	}

	// Reconcile one state-changing report (accept, replace, cancel, trade, or a refused create)
	// into the single OnOrderState at the tail; a trade also emits the fill, a reject the rejection.
	template <typename Report> 
	void OnOrderChanged(const Report& report)
	{
		uint64_t clientOrderId = 0;
		if (!TryParseClientOrderId(report.ClOrdID, clientOrderId))
			return;
		const Tools::Timestamp exchangeTimestamp(static_cast<int64_t>(report.TransactTime));

		OrderRequest request{};
		if constexpr (!std::is_same_v<Report, ExecutionReportTradeOutright>)   // a trade answers no request
			request = _requests.Take(report.OrderRequestID);
		const int32_t seq = !request.IsEmpty() ? request.Seq : LastAcked(clientOrderId).OrderHeader.Seq;

		// CME's echo is authority on the order's price/size (a trade's LastPx/LastQty are the fill's).
		const Execution::OrderProfile orderProfile = ProfileFrom(report.Price.Mantissa, report.OrderQty, report.Side);
		Execution::OrderStateStatus status = Execution::OrderStateStatus::Active;
		int32_t quantityFilled = 0;

		if constexpr (std::is_same_v<Report, ExecutionReportTradeOutright>)
		{
			// The execution itself, priced at the trade (tag 31/32), not at the order.
			Execution::Fill fill{};
			fill.OrderHeader = MakeHeader(clientOrderId, seq, exchangeTimestamp);
			fill.FillType = report.AggressorIndicator == BooleanFlag::True ? Execution::FillType::Taker : Execution::FillType::Maker;
			fill.FillId = report.SideTradeID;   // the exchange's unique per-trade id (tag 1506)
			fill.OrderProfile = ProfileFrom(report.LastPx.Mantissa, report.LastQty, report.Side);
			if (OnFill)
				OnFill(fill);

			status = report.LeavesQty == 0 ? Execution::OrderStateStatus::Done : Execution::OrderStateStatus::Active;
			quantityFilled = SignedQuantity(report.CumQty, report.Side);
			if (status == Execution::OrderStateStatus::Done)
				QueueDone(clientOrderId);
			else
				QueueQuantity(clientOrderId, static_cast<int32_t>(report.LeavesQty));
		}
		else if constexpr (std::is_same_v<Report, ExecutionReportCancel>)
		{
			// Cancelled and done; whatever filled before the cancel stays filled.
			status = Execution::OrderStateStatus::Done;
			quantityFilled = SignedQuantity(report.CumQty, report.Side);
			QueueDone(clientOrderId);
		}
		else if constexpr (std::is_same_v<Report, ExecutionReportReject>)
		{
			status = Execution::OrderStateStatus::Done;
			QueueDone(clientOrderId);
			OnOrderRejected(MakeHeader(clientOrderId, seq), Execution::OrderTargetAction::Create,
				Execution::OrderRejectedSource::Exchange, orderProfile, {}, report.Text.ToString());
		}
		else   // ExecutionReportNew / ExecutionReportModify: now working at the echoed price/size.
		{
			if constexpr (std::is_same_v<Report, ExecutionReportModify>)
				quantityFilled = SignedQuantity(report.CumQty, report.Side);
			QueueLive(clientOrderId, report.OrderID);
		}

		OnOrderState(clientOrderId, seq, status, orderProfile, quantityFilled, exchangeTimestamp, report.OrderID);
	}

	// Reconcile one refused cancel or replace: the order stays working, so only the rejection
	// (mirroring the refused target) goes back — no OrderState.
	template <typename Report>
	void OnOrderChangeRejected(const Report& report)
	{
		uint64_t clientOrderId = 0;
		if (!TryParseClientOrderId(report.ClOrdID, clientOrderId))
			return;
		const Execution::OrderState acked = LastAcked(clientOrderId);
		const OrderRequest request = _requests.Take(report.OrderRequestID);
		const int32_t seq = !request.IsEmpty() ? request.Seq : acked.OrderHeader.Seq;
		constexpr Execution::OrderTargetAction action = std::is_same_v<Report, OrderCancelReject> ? Execution::OrderTargetAction::Cancel : Execution::OrderTargetAction::Amend;
		const Execution::OrderProfile refused = !request.IsEmpty() ? request.OrderProfile : acked.OrderProfile;

		// A rejected replace rolls the queue tracker back to the still-working price.
		RearmQueue(clientOrderId, action, acked.OrderProfile, acked.ExchangeOrderId);
		OnOrderRejected(MakeHeader(clientOrderId, seq), action, Execution::OrderRejectedSource::Exchange, refused, {}, report.Text.ToString());
	}

private:
	// ---- server events (named as the HFT library names them) ----

	// One order header for a report; the client/strategy/instrument ids are packed in the client order id.
	Execution::OrderHeader MakeHeader(uint64_t clientOrderId, int32_t seq, Tools::Timestamp exchangeTimestamp = Tools::Timestamp(0)) const
	{
		Execution::OrderHeader header{};
		header.OrderId = clientOrderId;
		header.Seq = seq;
		header.ExchangeTimestamp = exchangeTimestamp;
		return header;
	}

	// Publish one order state — revision, profile, status, and the exchange order id locator.
	void OnOrderState(uint64_t clientOrderId, int32_t seq, Execution::OrderStateStatus status, const Execution::OrderProfile& orderProfile, int32_t quantityFilled, Tools::Timestamp exchangeTimestamp, uint64_t exchangeOrderId)
	{
		Execution::OrderState orderState{};
		orderState.OrderHeader = MakeHeader(clientOrderId, seq, exchangeTimestamp);
		orderState.ExchangeOrderId = exchangeOrderId;
		orderState.OrderStateStatus = status;
		orderState.OrderProfile = orderProfile;
		orderState.QuantityFilled = quantityFilled;
		if (OrderState)
			OrderState(orderState);
	}

	// Publish one order rejection, mirroring the refused target's header, action, and price/size.
	void OnOrderRejected(Execution::OrderHeader header, Execution::OrderTargetAction action, Execution::OrderRejectedSource source, const Execution::OrderProfile& orderProfile, Tools::Bitset64 reasons, const std::string& text)
	{
		Execution::OrderRejected orderRejected{};
		orderRejected.OrderHeader = header;
		orderRejected.OrderTargetAction = action;
		orderRejected.OrderRejectedSource = source;
		orderRejected.OrderProfile = orderProfile;
		orderRejected.OrderRejectedReasons = reasons;
		if (OrderRejected)
			OrderRejected(orderRejected, text);
	}

	// ---- queue tracking (each call guards its optional callback, so the sites do not) ----

	// The order, or its new resting price, went to the wire: pre-arm the tracker at that price.
	void QueueSent(uint64_t clientOrderId, const Execution::OrderProfile& orderProfile)
	{
		if (OnOrderSent)
			OnOrderSent(clientOrderId, orderProfile.Ticks, std::abs(orderProfile.Quantity), orderProfile.Sign() >= 0);
	}

	// The exchange named the order: arm the tracker with its exchange order id.
	void QueueLive(uint64_t clientOrderId, uint64_t exchangeOrderId)
	{
		if (OnOrderLive)
			OnOrderLive(clientOrderId, exchangeOrderId);
	}

	// Our remaining size changed (a partial fill).
	void QueueQuantity(uint64_t clientOrderId, int32_t remainingQuantity)
	{
		if (OnOrderQuantity)
			OnOrderQuantity(clientOrderId, remainingQuantity);
	}

	// The order is done — filled, cancelled, or rejected: disarm the tracker slot.
	void QueueDone(uint64_t clientOrderId)
	{
		if (OnOrderDone)
			OnOrderDone(clientOrderId);
	}

	// Roll the queue tracker back to the still-working price after a replace that did not take
	// (sending it re-pointed the tracker). A no-op for anything but a live amend.
	void RearmQueue(uint64_t clientOrderId, Execution::OrderTargetAction action, const Execution::OrderProfile& working, uint64_t exchangeOrderId)
	{
		if (action == Execution::OrderTargetAction::Amend && exchangeOrderId != 0 && working.Quantity != 0)
		{
			QueueSent(clientOrderId, working);
			QueueLive(clientOrderId, exchangeOrderId);
		}
	}

	// ---- helpers ----

	// A no-copy view over a fixed-width text field, up to its first null.
	template <size_t N>
	static std::string_view TextView(const Tools::StringN<N>& field)
	{
		size_t length = 0;
		while (length < N && field.Chars[length] != 0) ++length;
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
		Execution::OrderProfile orderProfile{};
		orderProfile.Ticks = static_cast<int32_t>(_tickDivision.ToTicks(priceMantissa));
		orderProfile.Quantity = SignedQuantity(orderQty, side);
		return orderProfile;
	}

	// Read the id back out of a report's text ClOrdID field, straight from the fixed chars.
	static bool TryParseClientOrderId(const Tools::StringN<20>& clOrdId, uint64_t& value)
	{
		const char* begin = reinterpret_cast<const char*>(clOrdId.Chars);
		size_t length = 0;
		while (length < clOrdId.Capacity && clOrdId.Chars[length] != 0) ++length;
		return length > 0 && std::from_chars(begin, begin + length, value).ec == std::errc{};
	}
};

// The kernel-socket form, matching the plain MarketSegmentGateway.
using InstrumentRouter = BasicInstrumentRouter<MarketSegmentGateway>;

} // namespace ILink3
