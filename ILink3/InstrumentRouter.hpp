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

#include "Bitset.hpp"
#include "ILink3Sbe.hpp"
#include "TickDivision.hpp"
#include "MarketSegmentGateway.hpp"
#include "Wire.hpp"
#include "Order.hpp"             // Execution::OrderTarget / OrderState / OrderRejected / Fill
#include "OrderIdAllocator.hpp"  // the client order id <-> global index packing
#include "LatencyName.hpp"
#include "String.hpp"
#include "Timestamp.hpp"

#include <cstdint>
#include <cstdlib>
#include <functional>
#include <span>
#include <stdexcept>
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
	double _displayFactor;                 // wire price mantissa x 1e-9 x this = the conventional price the server accounts in
	std::string _algoOperatorId;           // operator id (SenderID) stamped on each algo order
	std::string _manualOperatorId;         // operator id (SenderID) stamped on each manual order
	std::string _location;                 // desk location stamped on each order (built once)

	// ---- spread legs (a spread only; a future never sets these) ----
	// A spread's position is on its legs, so its router keeps each leg's routing identity: the SecurityID
	// that names the leg in a trade report, the instrument id its fills carry, and the price scale its
	// wire price is in. Long/short are the spread definition's legs; a fill's own LegSide gives the
	// position direction (selling the spread flips both legs).
	static constexpr size_t CalendarLegs = 2;   // the legs a one-to-one calendar spread trades
	bool _isSpread = false;
	int32_t _longLegSecurityId = 0;
	int32_t _shortLegSecurityId = 0;
	int32_t _longLegInstrumentId = -1;
	int32_t _shortLegInstrumentId = -1;
	double _longLegDisplayFactor = 1.0;
	double _shortLegDisplayFactor = 1.0;

	// ---- in-flight requests (owned by the single driving thread) ----

	// One order request we sent (new, cancel, or replace), kept by its OrderRequestID until CME answers: a reject echoes only that id — no price/size, and a BusinessReject not even a ClOrdID — so this saved context is the only way to tie the answer back to the order.
	struct OrderRequest
	{
		uint64_t OrderRequestId = 0;    // 0 = empty slot; CME tag 2422
		uint64_t ClientOrderId = 0;     // the order this request belonged to
		int32_t Seq = 0;
		Execution::OrderTargetAction Action{};
		Execution::OrderProfile OrderProfile{};
		Tools::Timestamp SentTimestamp;  // when the request left us; against the answer's exchange time, the way to the match engine

		bool IsEmpty() const { return OrderRequestId == 0; }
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
		void Push(uint64_t orderRequestId, uint64_t clientOrderId, int32_t seq, Execution::OrderTargetAction action, Execution::OrderProfile orderProfile)
		{
			_entries[_writeIndex & (Capacity - 1)] = OrderRequest{orderRequestId, clientOrderId, seq, action, orderProfile, Tools::Timestamp{}};
			++_writeIndex;
		}

		// The request pushed last, to complete once its message has left.
		OrderRequest& Last() { return _entries[(_writeIndex - 1) & (Capacity - 1)]; }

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
				if (entry.OrderRequestId == orderRequestId && orderRequestId != 0)
				{
					const OrderRequest taken = entry;
					entry.OrderRequestId = 0;   // taken
					while (_readIndex < _writeIndex && _entries[_readIndex & (Capacity - 1)].OrderRequestId == 0)
						++_readIndex;   // compact past consumed slots
					return taken;
				}
			}
			return OrderRequest{};
		}
	};
	OrderRequestRing _orderRequests;
	Tools::Timestamp _reportNicTimestamp;   // the arrival of the exchange message being reconciled, for every header it makes; zero outside one, where a header takes the moment it is made

	// Holds an exchange message's arrival for every header made while it is reconciled, and clears it on the way out — thrown or not — so no later header inherits it.
	struct ReportArrival
	{
		Tools::Timestamp& Slot;
		ReportArrival(Tools::Timestamp& slot, Tools::Timestamp arrival) : Slot(slot) { Slot = arrival; }
		~ReportArrival() { Slot = Tools::Timestamp{}; }
		ReportArrival(const ReportArrival&) = delete;
		ReportArrival& operator=(const ReportArrival&) = delete;
	};

	// The wire both ways around an exchange answer: the request from leaving us to the match engine's clock (when the answer names a request we sent), and the answer from that clock to its arrival here.
	void RecordWire(const OrderRequest& orderRequest, Tools::Timestamp exchangeTimestamp, LatencyName reply) const
	{
		if (exchangeTimestamp.NanosSinceEpoch == 0)
			return;
		if (!orderRequest.IsEmpty() && orderRequest.SentTimestamp.NanosSinceEpoch != 0)
			RecordLatency(LatencyName::OrderRequestWire, exchangeTimestamp - orderRequest.SentTimestamp);
		if (_reportNicTimestamp.NanosSinceEpoch != 0)
			RecordLatency(reply, _reportNicTimestamp - exchangeTimestamp);
	}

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
	// One trade as one event: the order state it moved to and every fill it produced, in booking order —
	// the order's own instrument first (a spread's own units and price), then one per leg — so the owner
	// writes state, filled count and every position under one lock. The owner may stamp the fills.
	std::function<void(const Execution::OrderState&, std::span<Execution::Fill>)> Fill;

	// Wired by the owner: the last acked order state for a client order id (a fill's durable truth).
	std::function<Execution::OrderState(uint64_t clientOrderId)> ReadOrderState;

	BasicInstrumentRouter(int32_t instrumentId, int32_t securityId, Gateway* gateway, double tickSize, double displayFactor, const std::string& algoOperatorId, const std::string& manualOperatorId, const std::string& location)
		: _instrumentId(instrumentId), _securityId(securityId), _gateway(gateway), _tickDivision(Schema::TickDivision::FromDisplayTick(tickSize, displayFactor)), _displayFactor(displayFactor), _algoOperatorId(algoOperatorId), _manualOperatorId(manualOperatorId), _location(location)
	{
	}

	int32_t InstrumentId() const { return _instrumentId; }
	int32_t SecurityID() const { return _securityId; }
	const Gateway* GatewayUsed() const { return _gateway; }

	// Mark this router as a spread and give it its two legs' routing identity — each leg's SecurityID (named in a trade report's leg group), the allocated instrument id its fills carry, and its tick scale. A future never calls this.
	void SetSpreadLegs(int32_t longLegSecurityId, int32_t longLegInstrumentId, double longLegDisplayFactor, int32_t shortLegSecurityId, int32_t shortLegInstrumentId, double shortLegDisplayFactor)
	{
		_isSpread = true;
		_longLegSecurityId = longLegSecurityId;
		_longLegInstrumentId = longLegInstrumentId;
		_longLegDisplayFactor = longLegDisplayFactor;
		_shortLegSecurityId = shortLegSecurityId;
		_shortLegInstrumentId = shortLegInstrumentId;
		_shortLegDisplayFactor = shortLegDisplayFactor;
	}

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

		// A time-in-force CME has no equivalent for is refused here rather than sent as something else: an
		// order the strategy meant to kill immediately must never be left resting on the book instead.
		TimeInForce timeInForce{};
		if (!TryGetTimeInForce(orderTarget.TimeInForce, timeInForce))
		{
			OnOrderRefused(orderTarget, Execution::OrderRejectedReason::OrderTypeNotSupported, "time in force is not one CME accepts");
			return;
		}

		const OrderRequestId orderRequestId = _gateway->NextOrderRequestId(_instrumentId);
		_orderRequests.Push(orderRequestId, clientOrderId, orderTarget.OrderHeader.Seq, action, orderTarget.OrderProfile);

		// Step 2: Build and send this action's wire message, under the operator id registered for its kind (algo or manual); the send is timed, the moment it left is kept with the request, and a triggered order waits for the adapter's transmit stamp.
		const std::string& senderId = isAlgoOrder ? _algoOperatorId : _manualOperatorId;
		bool sent = false;
		{
			Tools::Latency sendOrderLatency(static_cast<int32_t>(LatencyName::SendOrder));
			if (isCreate)
				sent = _gateway->SendOrder(NewLimitOrder(_securityId, side, quantity, priceMantissa, timeInForce, clientOrderId, senderId, 0, orderRequestId, _location, !isAlgoOrder));
			else if (isCancel)
				sent = _gateway->SendOrder(NewCancel(_securityId, side, exchangeOrderId, clientOrderId, senderId, orderRequestId, _location, !isAlgoOrder));
			else
				sent = _gateway->SendOrder(NewReplace(_securityId, side, exchangeOrderId, quantity, priceMantissa, timeInForce, clientOrderId, senderId, orderRequestId, _location, !isAlgoOrder));
		}
		if (sent)
		{
			_orderRequests.Last().SentTimestamp = _gateway->LastSendTimestamp();
			if (orderTarget.TriggerTimestamp.NanosSinceEpoch != 0)
				_gateway->NoteOrderTrigger(orderTarget.TriggerTimestamp);
		}

		// Step 3: A failed send means the session is down and the exchange never saw the message; the rejection settles everything downstream (the server's reject event rolls the queue tracker back).
		if (!sent)
			OnOrderRefused(orderTarget, Execution::OrderRejectedReason::ConnectionBroken, "session down: request never reached the exchange");
	}

	// Refuse a request that never reached the wire. The rejection mirrors the refused target; for a refused
	// create the hub publishes the Done itself, ahead of the rejection, so an order that does not exist is
	// never left working. A refused replace, reduce or cancel leaves the original order exactly as it was.
	// Why a header of its own: the target's carries the client's send time, and the server keeps whatever stamp it is handed; the refusal is made now
	void OnOrderRefused(const Execution::OrderTarget& orderTarget, Execution::OrderRejectedReason reason, const std::string& text)
	{
		OnOrderRejected(MakeHeader(orderTarget.OrderHeader.OrderId, orderTarget.OrderHeader.Seq), orderTarget.OrderTargetAction, Execution::OrderRejectedSource::Server, orderTarget.OrderProfile, Reasons(reason), text);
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
			case ExecutionReportElimination::TemplateId:   visit(*message.As<ExecutionReportElimination>()); return true;
			case ExecutionReportTradeOutright::TemplateId: visit(*message.As<ExecutionReportTradeOutright>()); return true;
			case ExecutionReportTradeSpread::TemplateId:   visit(*message.As<ExecutionReportTradeSpread>()); return true;
			case ExecutionReportReject::TemplateId:        visit(*message.As<ExecutionReportReject>()); return true;
			case OrderCancelReject::TemplateId:            visit(*message.As<OrderCancelReject>()); return true;
			case OrderCancelReplaceReject::TemplateId:     visit(*message.As<OrderCancelReplaceReject>()); return true;
			case BusinessReject::TemplateId:               visit(*message.As<BusinessReject>()); return true;
			default: return false;
		}
	}

	// Pull the client order id (instrument id packed inside) out of any report, for routing.
	static bool TryGetClientOrderId(const FramedMessage& message, Execution::OrderId& clientOrderId)
	{
		bool parsed = false;
		VisitReport(message, [&](const auto& report)
		{
			using Report = std::decay_t<decltype(report)>;
			if constexpr (!std::is_same_v<Report, BusinessReject>)   // a BusinessReject has no ClOrdID; it routes by the instrument packed in its order-request id
				parsed = TryParseClientOrderId(report.ClOrdID, clientOrderId);
		});
		return parsed;
	}

	// Reconcile one report from CME: a state change advances the order, a modify-reject leaves it working, a business reject settles the message CME refused. The message's arrival stamps everything the report publishes.
	void OnBusinessMessage(const FramedMessage& message)
	{
		const ReportArrival reportArrival(_reportNicTimestamp, message.NicTimestamp);
		VisitReport(message, [this](const auto& report)
		{
			using Report = std::decay_t<decltype(report)>;
			if constexpr (std::is_same_v<Report, BusinessReject>)
				OnBusinessReject(report);
			else if constexpr (std::is_same_v<Report, OrderCancelReject> || std::is_same_v<Report, OrderCancelReplaceReject>)
				OnOrderChangeRejected(report);
			else
				OnOrderChanged(report);
		});
	}

	// Reconcile a BusinessReject: CME refused one of our messages, named only by its order-request id — the ring holds the order it belonged to (client order id, seq, and profile), so there is no ClOrdID to parse. A ref id we no longer hold has no order to attribute it to.
	void OnBusinessReject(const BusinessReject& report)
	{
		const OrderRequest orderRequest = _orderRequests.Take(report.BusinessRejectRefID);
		if (orderRequest.IsEmpty())
			return;
		OnRequestRefused(orderRequest, ReasonsFromBusinessReject(report.BusinessRejectReason), RejectText(report.BusinessRejectReason, report.Text.ToString()), Tools::Timestamp(static_cast<int64_t>(report.SendingTimeEpoch)));
	}

	// CME never received the request on this id: a NotApplied named the number it rode. The exchange holds nothing for it, so it settles exactly as a refusal would.
	void OnRequestNotApplied(uint64_t orderRequestId)
	{
		const OrderRequest orderRequest = _orderRequests.Take(orderRequestId);
		if (orderRequest.IsEmpty())
			return;
		OnRequestRefused(orderRequest, Reasons(Execution::OrderRejectedReason::ConnectionBroken), "not applied: the request never reached the exchange", Tools::Timestamp::UtcNow());
	}

	// Settle a request the exchange refused or never received: only the rejection goes back. For a refused new order the hub publishes its Done ahead of it, exactly like an ExecutionReportReject; a refused cancel, replace or reduce leaves the original working, like an OrderCancelReject.
	void OnRequestRefused(const OrderRequest& orderRequest, Tools::Bitset64 reasons, const std::string& text, Tools::Timestamp exchangeTimestamp)
	{
		OnOrderRejected(MakeHeader(orderRequest.ClientOrderId, orderRequest.Seq, exchangeTimestamp), orderRequest.Action, Execution::OrderRejectedSource::Exchange, orderRequest.OrderProfile, reasons, text);
	}

	// Reconcile one state-changing report (accept, replace, cancel, trade, or a refused create) into
	// one order state. A trade publishes that state together with every fill it produced as one event
	// — an outright's one fill; a spread's own fill and then one per leg — so the server writes the
	// filled count and every position under one lock and no strategy sees one ahead of another. Every
	// other report publishes the state alone, except a reject: it sends only the rejection, and the hub
	// publishes the Done ahead of it.
	template <typename Report>
	void OnOrderChanged(const Report& report)
	{
		Execution::OrderId clientOrderId{};
		if (!TryParseClientOrderId(report.ClOrdID, clientOrderId))
			return;
		const Tools::Timestamp exchangeTimestamp(static_cast<int64_t>(report.TransactTime));

		OrderRequest orderRequest{};
		constexpr bool isTrade = std::is_same_v<Report, ExecutionReportTradeOutright> || std::is_same_v<Report, ExecutionReportTradeSpread>;
		if (!isTrade)   // a trade answers no request
			orderRequest = _orderRequests.Take(report.OrderRequestID);
		RecordWire(orderRequest, exchangeTimestamp, isTrade ? LatencyName::FillWire : LatencyName::OrderReplyWire);
		const int32_t seq = !orderRequest.IsEmpty() ? orderRequest.Seq : LastAcked(clientOrderId).OrderHeader.Seq;

		// CME's echo is authority on the order's price/size (a trade's LastPx/LastQty are the fill's).
		const Execution::OrderProfile orderProfile = ProfileFrom(report.Price.Mantissa, report.OrderQty, report.Side);
		Execution::OrderStateStatus status = Execution::OrderStateStatus::Active;
		Execution::OrderStateReason reason = Execution::OrderStateReason::Acked;
		int32_t quantityFilled = 0;

		if constexpr (isTrade)
		{
			status = report.LeavesQty == 0 ? Execution::OrderStateStatus::Done : Execution::OrderStateStatus::Active;
			reason = Execution::OrderStateReason::Fill;   // partial vs complete is the status: Fill+Active, Fill+Done
			quantityFilled = SignedQuantity(report.CumQty, report.Side);
		}
		else if constexpr (std::is_same_v<Report, ExecutionReportCancel> || std::is_same_v<Report, ExecutionReportElimination>)
		{
			// Cancelled by us, or eliminated by CME (GTD/GTC expiry, self-match prevention, session close) — done; whatever filled before stays filled. The two are separate reasons because only one of them was asked for.
			status = Execution::OrderStateStatus::Done;
			reason = std::is_same_v<Report, ExecutionReportCancel> ? Execution::OrderStateReason::Canceled : Execution::OrderStateReason::Eliminated;
			quantityFilled = SignedQuantity(report.CumQty, report.Side);
		}
		else if constexpr (std::is_same_v<Report, ExecutionReportReject>)
		{
			status = Execution::OrderStateStatus::Done;
			reason = Execution::OrderStateReason::Rejected;
			OnOrderRejected(MakeHeader(clientOrderId, seq, exchangeTimestamp), Execution::OrderTargetAction::Create,
				Execution::OrderRejectedSource::Exchange, orderProfile, ReasonsFromCmeReject(report.OrdRejReason), RejectText(report.OrdRejReason, report.Text.ToString()));
		}
		else if constexpr (std::is_same_v<Report, ExecutionReportModify>)   // New / Modify: now working at the echoed price/size.
			quantityFilled = SignedQuantity(report.CumQty, report.Side);

		const Execution::OrderState orderState = MakeOrderState(clientOrderId, seq, status, reason, orderProfile, quantityFilled, exchangeTimestamp, report.OrderID);

		if constexpr (std::is_same_v<Report, ExecutionReportTradeOutright>)
		{
			// The execution itself, priced at the trade (tag 31/32), not at the order; SideTradeID (tag 1506) is the exchange's unique per-trade id.
			Execution::Fill fill = MakeFill(MakeHeader(clientOrderId, seq, exchangeTimestamp), report.AggressorIndicator, report.SideTradeID, PriceFrom(report.LastPx.Mantissa, _displayFactor), SignedQuantity(report.LastQty, report.Side));
			OnFill(orderState, std::span<Execution::Fill>(&fill, 1));
		}
		else if constexpr (std::is_same_v<Report, ExecutionReportTradeSpread>)
		{
			// A spread execution is one event of several fills in booking order: the spread's own first (its
			// id, units and price — the volume view; risk lives on the legs), then one real fill per leg future,
			// booked to the leg (the spread order id re-pointed to the leg, generation kept) at the leg's own
			// wire price. More legs than a calendar has is an error state, not a bigger array.
			Execution::Fill fills[1 + CalendarLegs]{};
			fills[0] = MakeFill(MakeHeader(clientOrderId, seq, exchangeTimestamp), report.AggressorIndicator, report.SideTradeID, PriceFrom(report.LastPx.Mantissa, _displayFactor), SignedQuantity(report.LastQty, report.Side));
			size_t count = 1;
			for (const ExecutionReportTradeSpread_NoLegs& leg : ExecutionReportTradeSpreadGroups::Of(report).NoLegs())
			{
				if (count > CalendarLegs)
					throw std::runtime_error("InstrumentRouter: spread " + std::to_string(_securityId) + " traded more than " + std::to_string(CalendarLegs) + " legs");
				fills[count++] = MakeLegFill(clientOrderId, seq, leg, report.AggressorIndicator, exchangeTimestamp);
			}
			OnFill(orderState, std::span<Execution::Fill>(fills, count));
		}
		else if constexpr (!std::is_same_v<Report, ExecutionReportReject>)
			OnOrderState(orderState);
	}

	// Reconcile one refused cancel or replace: the order stays working, so only the rejection
	// (mirroring the refused target) goes back — no OrderState.
	template <typename Report>
	void OnOrderChangeRejected(const Report& report)
	{
		Execution::OrderId clientOrderId{};
		if (!TryParseClientOrderId(report.ClOrdID, clientOrderId))
			return;
		const Execution::OrderState acked = LastAcked(clientOrderId);
		const OrderRequest orderRequest = _orderRequests.Take(report.OrderRequestID);
		RecordWire(orderRequest, Tools::Timestamp(static_cast<int64_t>(report.TransactTime)), LatencyName::OrderReplyWire);
		const int32_t seq = !orderRequest.IsEmpty() ? orderRequest.Seq : acked.OrderHeader.Seq;
		const Execution::OrderTargetAction action = std::is_same_v<Report, OrderCancelReject> ? Execution::OrderTargetAction::Cancel : !orderRequest.IsEmpty() ? orderRequest.Action : Execution::OrderTargetAction::Replace;   // a modify echoes its own action: Replace or Reduce
		const Execution::OrderProfile refused = !orderRequest.IsEmpty() ? orderRequest.OrderProfile : acked.OrderProfile;

		OnOrderRejected(MakeHeader(clientOrderId, seq), action, Execution::OrderRejectedSource::Exchange, refused, ReasonsFromCmeReject(report.CxlRejReason), RejectText(report.CxlRejReason, report.Text.ToString()));
	}

	// One leg of a spread execution as a real fill in a leg future: the spread order id with only the instrument id overwritten (same slot and generation, so the fill still names the originating spread order), size and direction the fill's own LegSide (selling the spread sells the long-definition leg), price the leg's own straight off the wire. A leg that is not one of this spread's, or one the strategy never allocated, is an error state — the position would have nowhere to book — so it throws rather than vanish.
	Execution::Fill MakeLegFill(Execution::OrderId spreadOrderId, int32_t seq, const ExecutionReportTradeSpread_NoLegs& leg, BooleanFlag aggressor, Tools::Timestamp exchangeTimestamp) const
	{
		const bool isLong = leg.LegSecurityID == _longLegSecurityId;
		const bool isShort = leg.LegSecurityID == _shortLegSecurityId;
		const int32_t legInstrumentId = isLong ? _longLegInstrumentId : _shortLegInstrumentId;
		if ((!isLong && !isShort) || legInstrumentId < 0)
			throw std::runtime_error("InstrumentRouter: spread " + std::to_string(_securityId) + " traded leg SecurityID " + std::to_string(leg.LegSecurityID) + (isLong || isShort ? ", which the strategy never allocated" : ", which is not one of its legs"));

		Execution::OrderId legOrderId = spreadOrderId;
		legOrderId.InstrumentId(legInstrumentId);   // same slot + generation, leg instrument
		return MakeFill(MakeHeader(legOrderId, seq, exchangeTimestamp), aggressor, leg.LegTradeID, PriceFrom(leg.LegLastPx.Mantissa, isLong ? _longLegDisplayFactor : _shortLegDisplayFactor), SignedQuantity(leg.LegLastQty, leg.LegSide));
	}

	// Settle an order the exchange has confirmed gone, named outside this instrument's own report flow — a mass cancel pulled it. It advances to Done off the state we last acked, so its price, size, filled quantity and exchange id all carry over untouched; only the status moves.
	void OnOrderMassCancelled(Execution::OrderId clientOrderId, Tools::Timestamp exchangeTimestamp, Tools::Timestamp nicTimestamp)
	{
		const ReportArrival reportArrival(_reportNicTimestamp, nicTimestamp);
		const Execution::OrderState acked = LastAcked(clientOrderId);
		if (acked.OrderHeader.OrderId != clientOrderId)
			return;   // no longer ours to settle
		OnOrderState(clientOrderId, acked.OrderHeader.Seq, Execution::OrderStateStatus::Done, Execution::OrderStateReason::Canceled, acked.OrderProfile, acked.QuantityFilled, exchangeTimestamp, acked.ExchangeOrderId);
	}

	// Fail an order the exchange does not have — the reconcile after a reconnect asked, and this one was not in the answer. It is failed as a refused create, which frees its queue-tracker slot and makes the hub publish its Done (keeping its filled quantity and exchange order id): an order that does not exist must not be left Active, or the strategy waits on it forever.
	void OnOrderSendFailed(Execution::OrderId clientOrderId)
	{
		const Execution::OrderState acked = LastAcked(clientOrderId);
		if (acked.OrderHeader.OrderId != clientOrderId)
			return;   // no longer ours to fail
		Tools::Bitset64 reason{};
		reason.Set(static_cast<int32_t>(Execution::OrderRejectedReason::ConnectionBroken));
		OnOrderRejected(MakeHeader(clientOrderId, acked.OrderHeader.Seq), Execution::OrderTargetAction::Create, Execution::OrderRejectedSource::Server, acked.OrderProfile, reason, "not working at the exchange: cancelled on disconnect, or its request never arrived");
	}

private:
	// ---- server events (named as the HFT library names them) ----

	// One order header; the client/strategy/instrument ids are packed in the client order id. Its arrival time is the exchange message being reconciled (the adapter's wire stamp, or the software receive stamp on a kernel socket), or the moment it is made when the server itself originates it.
	Execution::OrderHeader MakeHeader(uint64_t clientOrderId, int32_t seq, Tools::Timestamp exchangeTimestamp = Tools::Timestamp(0)) const
	{
		Execution::OrderHeader header{};
		header.OrderId = clientOrderId;
		header.Seq = seq;
		header.ExchangeTimestamp = exchangeTimestamp;
		header.NicTimestamp = _reportNicTimestamp.NanosSinceEpoch != 0 ? _reportNicTimestamp : Tools::Timestamp::UtcNow();
		return header;
	}

	// One order state — revision, profile, status, why it moved, and the exchange order id locator.
	// The reason is not commentary: the risk ledger retires a slot's reservation on Acked and releases
	// it on Done, so a state that mislabels an acknowledgement leaves exposure reserved against an
	// order the exchange has already confirmed.
	Execution::OrderState MakeOrderState(uint64_t clientOrderId, int32_t seq, Execution::OrderStateStatus status, Execution::OrderStateReason reason, const Execution::OrderProfile& orderProfile, int32_t quantityFilled, Tools::Timestamp exchangeTimestamp, uint64_t exchangeOrderId) const
	{
		Execution::OrderState orderState{};
		orderState.OrderHeader = MakeHeader(clientOrderId, seq, exchangeTimestamp);
		orderState.ExchangeOrderId = exchangeOrderId;
		orderState.OrderStateStatus = status;
		orderState.OrderStateReason = reason;
		orderState.OrderProfile = orderProfile;
		orderState.QuantityFilled = quantityFilled;
		return orderState;
	}

	// Publish one order state that no fill produced, built from its parts.
	void OnOrderState(uint64_t clientOrderId, int32_t seq, Execution::OrderStateStatus status, Execution::OrderStateReason reason, const Execution::OrderProfile& orderProfile, int32_t quantityFilled, Tools::Timestamp exchangeTimestamp, uint64_t exchangeOrderId)
	{
		OnOrderState(MakeOrderState(clientOrderId, seq, status, reason, orderProfile, quantityFilled, exchangeTimestamp, exchangeOrderId));
	}

	// Publish one order state on its own.
	void OnOrderState(const Execution::OrderState& orderState)
	{
		if (OrderState)
			OrderState(orderState);
	}

	// Publish one trade: the order state it moved to with every fill it produced, as one event.
	void OnFill(const Execution::OrderState& orderState, std::span<Execution::Fill> fills)
	{
		if (Fill)
			Fill(orderState, fills);
	}

	// One fill: the order it fills, maker or taker by the aggressor flag, the exchange's per-trade id, and the executed price and signed size.
	static Execution::Fill MakeFill(Execution::OrderHeader header, BooleanFlag aggressor, uint64_t fillId, double price, int32_t quantity)
	{
		Execution::Fill fill{};
		fill.OrderHeader = header;
		fill.FillType = aggressor == BooleanFlag::True ? Execution::FillType::Taker : Execution::FillType::Maker;
		fill.FillId = fillId;
		fill.Price = price;
		fill.Quantity = quantity;
		return fill;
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

	// ---- CME reject reason -> the framework's semantic reason bitset ----
	// The strategy reads the bitset, operators read the Text. CME's Futures-and-Options reject codes fill OrdRejReason (103) on an order reject and CxlRejReason (102) on a cancel/replace reject — one code table for both, so both route through ReasonsFromCmeReject; BusinessRejectReason (380) is a separate, smaller enum. Only codes with a clean framework match set a bit; the rest stay Unknown and reach the operator through the Text.

	static Tools::Bitset64 Reasons(Execution::OrderRejectedReason reason)
	{
		Tools::Bitset64 bitset;
		bitset.Set(static_cast<int32_t>(reason));
		return bitset;
	}

	static Tools::Bitset64 ReasonsFromCmeReject(uint16_t rejectCode)
	{
		using Reason = Execution::OrderRejectedReason;
		switch (rejectCode)
		{
			case 1003: return Reasons(Reason::NotInSession);          // market is closed or paused
			case 1012: return Reasons(Reason::PriceNotValid);         // price must be greater than zero
			case 1013: return Reasons(Reason::OrderTypeNotSupported); // invalid order qualifier
			case 1014: return Reasons(Reason::NotAuthorizedToTrade);  // user is not authorized to trade
			case 2013: return Reasons(Reason::OrderTypeNotSupported); // market orders not supported by opposite limit
			case 2045: return Reasons(Reason::OrderNotFound);         // this order is not on the book
			case 2046: return Reasons(Reason::QuantityNotValid);      // disclosed quantity exceeds total or remaining
			case 2047: return Reasons(Reason::InstrumentIdNotValid);  // order contract is unknown
			case 2051: return Reasons(Reason::SideNotValid);          // cancel names a different side than the order
			case 2058:
			case 2059:
			case 2060:
			case 2061: return Reasons(Reason::PriceNotValid);         // stop / trigger price out of order vs last trade
			case 2100: return Reasons(Reason::InstrumentIdIsWrong);   // modify names a different product than the original
			case 2115: return Reasons(Reason::QuantityNotValid);      // order quantity is outside the allowable range
			case 2130: return Reasons(Reason::NotInSession);          // order type not permitted in Post-Close / Pre-Open
			case 2137: return Reasons(Reason::PriceNotValid);         // order price is outside the limits
			case 2179: return Reasons(Reason::PriceNotValid);         // order price is outside bands
			case 2311: return Reasons(Reason::OrderTypeNotSupported); // order type not permitted for group
			case 2501: return Reasons(Reason::QuantityNotValid);      // order quantity too low
			case 3012: return Reasons(Reason::InstrumentIdNotValid);  // business reject: unknown security
			case 5102: return Reasons(Reason::OrderTypeNotSupported); // iceberg <-> non-iceberg modify not allowed
			case 7005: return Reasons(Reason::InstrumentIdNotValid);  // order contract is unknown
			case 7009: return Reasons(Reason::PositionIsSuspended);   // contract expired or not yet activated
			case 7010: return Reasons(Reason::PriceNotValid);         // invalid spread price
			case 7011: return Reasons(Reason::TooManyActiveOrders);   // max working orders for this contract exceeded
			case 7012: return Reasons(Reason::DuplicateOrderId);      // would overwrite an existing order on book
			case 7015: return Reasons(Reason::SideNotValid);          // modify has a different side than the existing order
			case 7024: return Reasons(Reason::NotInSession);          // cannot modify or cancel while market is in No Cancel
			case 7027: return Reasons(Reason::NotInSession);          // order type not permitted while market is reserved
			case 7029: return Reasons(Reason::PositionIsSuspended);   // market is forbidden
			case 7613: return Reasons(Reason::QuantityNotValid);      // disclosed quantity below the minimum
			default:   return Reasons(Reason::Unknown);
		}
	}

	static Tools::Bitset64 ReasonsFromBusinessReject(uint16_t businessRejectReason)
	{
		using Reason = Execution::OrderRejectedReason;
		switch (businessRejectReason)
		{
			case 2:   return Reasons(Reason::InstrumentIdNotValid);   // unknown security
			case 6:   return Reasons(Reason::NotAuthorizedToTrade);   // not authorized
			case 8:   return Reasons(Reason::TooManyOrdersPerSecond); // throttle limit exceeded (volume controls)
			case 102: return Reasons(Reason::PositionIsSuspended);    // rejected due to kill switch
			case 103: return Reasons(Reason::PositionIsSuspended);    // rejected due to Risk Management API
			case 104: return Reasons(Reason::NotEnoughMargin);        // rejected due to Globex credit controls
			case 105:
			case 106: return Reasons(Reason::NotAuthorizedToTrade);   // not authorized to trade DSF / IRS
			case 107: return Reasons(Reason::NotEnoughMargin);        // rejected due to inline credit controls
			case 113: return Reasons(Reason::NotEnoughMargin);        // rejected due to cross-venue risk
			case 133: return Reasons(Reason::DuplicateOrderId);       // duplicate ClOrdID not allowed
			case 136: return Reasons(Reason::PriceNotValid);          // non-zero limit price not allowed for eFix
			case 139: return Reasons(Reason::QuantityTooLarge);       // max order size exceeded
			case 140: return Reasons(Reason::OrderTypeNotSupported);  // GFS not allowed (only FAK / FOK)
			case 147: return Reasons(Reason::NotAuthorizedToTrade);   // not authorized to cancel for OrigOrderUser
			default:  return Reasons(Reason::Unknown);
		}
	}

	// The reject's operator string: CME's raw reject code ahead of its Text, so the log keeps the exact code the general bitset reason had to fold away (e.g. "2179  Order price is outside bands").
	static std::string RejectText(uint16_t rejectCode, const std::string& text)
	{
		return std::to_string(rejectCode) + ": " + text;
	}

	// ---- helpers ----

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

	// A wire price (nine-decimal mantissa) as the conventional price the server accounts in — exact as the wire has it, never rounded to a trading grid (spread legs are assigned finer than theirs).
	static double PriceFrom(int64_t priceMantissa, double displayFactor)
	{
		return static_cast<double>(priceMantissa) / 1'000'000'000.0 * displayFactor;
	}

};

// The kernel-socket form, matching the plain MarketSegmentGateway.
using InstrumentRouter = BasicInstrumentRouter<MarketSegmentGateway>;

} // namespace ILink3
