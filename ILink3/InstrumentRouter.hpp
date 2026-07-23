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

	// What one in-flight request asked for, keyed by its session-unique id: the revision and
	// the requested price/size. Acknowledgments describe the order themselves, but a REJECT
	// describes nothing — the saved profile is the only record of what was refused.
	struct OrderRequest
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
		std::vector<OrderRequest> _entries = std::vector<OrderRequest>(Capacity);
		uint64_t _writeIndex = 0;
		uint64_t _readIndex = 0;

	public:
		// Remember what `requestId` asked for; always claims the next slot.
		void Push(uint64_t requestId, int32_t seq, Execution::OrderProfile profile)
		{
			_entries[_writeIndex & (Capacity - 1)] = OrderRequest{requestId, seq, profile};
			++_writeIndex;
		}

		// Find `requestId`, hand back its request, and free the slot; empty on a miss. The
		// scan is bounded by the genuinely outstanding window.
		OrderRequest Take(uint64_t requestId)
		{
			// Step 1: A lapped ring has lost its oldest entries; never scan what is gone.
			if (_writeIndex - _readIndex > Capacity)
				_readIndex = _writeIndex - Capacity;

			// Step 2: Oldest first; on the find, free the slot and compact the frontier.
			for (uint64_t index = _readIndex; index < _writeIndex; ++index)
			{
				OrderRequest& entry = _entries[index & (Capacity - 1)];
				if (entry.RequestId == requestId && requestId != 0)
				{
					const OrderRequest taken = entry;
					entry.RequestId = 0;   // taken (0 marks the slot empty)
					while (_readIndex < _writeIndex && _entries[_readIndex & (Capacity - 1)].RequestId == 0)
						++_readIndex;   // compact past consumed slots at the front
					return taken;
				}
			}
			return OrderRequest{};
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
	std::function<void(const Execution::OrderState&)> OrderState;
	std::function<void(const Execution::OrderRejected&, const std::string&)> OrderRejected;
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
		  _tickDivision(Schema::TickDivision::FromDisplayTick(tickSize, displayFactor)),
		  _senderId(senderId),
		  _location(location)
	{
	}

	int32_t InstrumentId() const { return _instrumentId; }
	int32_t SecurityID() const { return _securityId; }
	const Gateway* GatewayUsed() const { return _gateway; }

	// Route one order intent from the server to CME — one body for create, amend, and cancel.
	// The prologue resolves everything the wire needs once (the acked order, side, size, price,
	// request id); only the message built differs per action. A cancel or replace goes out
	// immediately, locating the order by its constant client order id (tag 11) — no wait for
	// the create's acknowledgment, since the exchange processes this session's messages in
	// order — with the exchange's own id (tag 37) supplied once known and absent before then.
	void OnOrderTarget(const Execution::OrderTarget& target)
	{
		const Execution::OrderTargetAction action = target.OrderTargetAction;
		const uint64_t clientOrderId = target.OrderHeader.OrderId;
		const Execution::OrderState acked = LastAcked(clientOrderId);

		// Step 1: A cancel or replace must name an order the shared state knows; reject the
		// exact target at once so the strategy is never left believing a dropped intent works.
		const bool isCreate = action == Execution::OrderTargetAction::Create;
		if (!isCreate && !(acked.OrderHeader.OrderId == clientOrderId))
		{
			Tools::Bitset64 reasons{};
			reasons.Set(static_cast<int32_t>(Execution::OrderRejectedReason::OrderNotFound));
			OnOrderRejected(target.OrderHeader, action, Execution::OrderRejectedSource::Server,
				target.OrderProfile, reasons, "Order Not Found");
			return;
		}

		// Step 2: The shared wire ingredients. A cancel carries no price/size of its own, so
		// its side is the resting order's; tag 37 is uInt64NULL until the exchange's id is known.
		const bool isCancel = action == Execution::OrderTargetAction::Cancel;
		const SideReq side = (isCancel ? acked.OrderProfile : target.OrderProfile).Sign() >= 0 ? SideReq::Buy : SideReq::Sell;
		const uint32_t quantity = static_cast<uint32_t>(std::abs(target.OrderProfile.Quantity));
		const int64_t priceMantissa = _tickDivision.ToPriceMantissa(target.OrderProfile.Ticks);
		const uint64_t exchangeOrderId = acked.ExchangeOrderId != 0 ? acked.ExchangeOrderId : UINT64_MAX;
		const bool isManual = !target.OrderHeader.OrderId.IsAlgoOrder();
		const uint64_t requestId = _gateway->NextOrderRequestId();
		_requests.Push(requestId, target.OrderHeader.Seq, target.OrderProfile);
		if (!isCancel)
			QueueSent(clientOrderId, target.OrderProfile);

		// Step 3: Build and send this action's wire message. Each builder stamps the client
		// order id into the message's ClOrdID itself, on the stack.
		bool sent = false;
		if (isCreate)
			sent = _gateway->SendOrder(NewLimitOrder(_securityId, side, quantity, priceMantissa,
				clientOrderId, _senderId, 0, requestId, _location, isManual));
		else if (isCancel)
			sent = _gateway->SendOrder(NewCancel(_securityId, side, exchangeOrderId,
				clientOrderId, _senderId, requestId, _location, isManual));
		else
			sent = _gateway->SendOrder(NewReplace(_securityId, side, exchangeOrderId,
				quantity, priceMantissa, clientOrderId, _senderId, requestId, _location, isManual));

		// Step 4: A failed send means the session is down and the exchange never saw the
		// message: fail an unsent create outright; a cancel/replace leaves the order working.
		if (!sent)
		{
			if (isCreate)
				FailUnsent(clientOrderId);
			else
				RejectModify(clientOrderId, action, "session down: request not sent",
					target.OrderHeader.Seq, target.OrderProfile);
		}
	}

	// Decode this message as its concrete report type (chosen by the template id) and hand it to
	// `visit`; false if it is not an execution report. This is the one place the wire's runtime
	// type becomes a compile-time type — every typed handler funnels through here rather than
	// repeating the switch. `visit` is a template parameter, so it inlines flat into the switch:
	// the same code the hand-written switches produced, no indirect call and no copy of the report.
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

	// Pull the client order id out of any execution report, so the owner can route the message
	// to the right instrument's router (the instrument id is packed inside the client order id).
	static bool TryGetClientOrderId(const FramedMessage& message, uint64_t& clientOrderId)
	{
		bool parsed = false;
		VisitReport(message, [&](const auto& report) { parsed = TryParseClientOrderId(report.ClOrdID, clientOrderId); });
		return parsed;
	}

	// Reconcile one execution report and publish the resulting server event: a state change
	// (accept, replace, cancel, trade) advances the order; a reject changes no state and only
	// mirrors back the target refused.
	void OnExecutionReport(const FramedMessage& message)
	{
		VisitReport(message, [this](const auto& report)
		{
			using Report = std::decay_t<decltype(report)>;
			if constexpr (std::is_same_v<Report, OrderCancelReject> || std::is_same_v<Report, OrderCancelReplaceReject>)
				OnOrderReject(report);
			else
				OnOrderChanged(report);
		});
	}

	// Reconcile one state-changing report — accept, replace, cancel, trade, or a refused
	// create (the order dies, so its state changes too) — reading the wire report in place
	// (no copy). Every one ends in the single OnOrderState at the tail; only the status and
	// the filled count vary. A trade additionally emits the fill, a refused create the
	// rejection. The revision is the echoed request's, falling back to the last acked when no
	// request answers (a trade, or a replay whose request has aged out of the ring).
	template <typename Report>
	void OnOrderChanged(const Report& report)
	{
		uint64_t clientOrderId = 0;
		if (!TryParseClientOrderId(report.ClOrdID, clientOrderId))
			return;
		const Tools::Timestamp exchangeTime(static_cast<int64_t>(report.TransactTime));

		OrderRequest request{};
		if constexpr (!std::is_same_v<Report, ExecutionReportTradeOutright>)   // a trade answers no request
			request = _requests.Take(report.OrderRequestID);
		const int32_t seq = !request.IsEmpty() ? request.Seq : LastAcked(clientOrderId).OrderHeader.Seq;

		// CME's echo is the authority on the order itself: every report here carries the
		// order's own price/size/side (a trade's LastPx/LastQty price the execution, not the
		// order — the fill below uses those).
		const Execution::OrderProfile orderProfile = ProfileFrom(report.Price.Mantissa, report.OrderQty, report.Side);
		Execution::OrderStateStatus status = Execution::OrderStateStatus::Active;
		int32_t quantityFilled = 0;

		if constexpr (std::is_same_v<Report, ExecutionReportTradeOutright>)
		{
			// The execution itself, priced at the trade (tag 31/32), not at the order.
			Execution::Fill fill{};
			fill.OrderHeader = MakeHeader(clientOrderId, seq, exchangeTime);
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

		OnOrderState(clientOrderId, seq, status, orderProfile, quantityFilled, exchangeTime, report.OrderID);
	}

	// Reconcile one refused cancel or replace. The order's state does NOT change — it stays
	// working exactly as acked, so nothing reaches OnOrderState; only the rejection mirroring
	// the exact target refused goes back (the report carries no price/size, so the refused
	// profile is the saved request's, else the still-working acked profile).
	template <typename Report>
	void OnOrderReject(const Report& report)
	{
		uint64_t clientOrderId = 0;
		if (!TryParseClientOrderId(report.ClOrdID, clientOrderId))
			return;
		const Execution::OrderState acked = LastAcked(clientOrderId);
		const OrderRequest request = _requests.Take(report.OrderRequestID);
		const int32_t seq = !request.IsEmpty() ? request.Seq : acked.OrderHeader.Seq;
		constexpr Execution::OrderTargetAction action = std::is_same_v<Report, OrderCancelReject>
			? Execution::OrderTargetAction::Cancel : Execution::OrderTargetAction::Amend;
		RejectModify(clientOrderId, action, report.Text.ToString(), seq,
			!request.IsEmpty() ? request.OrderProfile : acked.OrderProfile);
	}

private:
	// ---- server events (named as the HFT library names them) ----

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
	void OnOrderState(uint64_t clientOrderId, int32_t seq, Execution::OrderStateStatus status,
	                  const Execution::OrderProfile& profile, int32_t quantityFilled, Tools::Timestamp exchangeTime,
	                  uint64_t exchangeOrderId)
	{
		Execution::OrderState state{};
		state.OrderHeader = MakeHeader(clientOrderId, seq, exchangeTime);
		state.ExchangeOrderId = exchangeOrderId;
		state.OrderStateStatus = status;
		state.OrderProfile = profile;
		state.QuantityFilled = quantityFilled;
		if (OrderState)
			OrderState(state);
	}

	// Publish one order rejection — mirroring exactly the order target refused: its header
	// (revision included, ids packed in the client order id), action, and price/size.
	void OnOrderRejected(Execution::OrderHeader header, Execution::OrderTargetAction action,
	                     Execution::OrderRejectedSource source, const Execution::OrderProfile& profile,
	                     Tools::Bitset64 reasons, const std::string& text)
	{
		Execution::OrderRejected rejected{};
		rejected.OrderHeader = header;
		rejected.OrderTargetAction = action;
		rejected.OrderRejectedSource = source;
		rejected.OrderProfile = profile;
		rejected.OrderRejectedReasons = reasons;
		if (OrderRejected)
			OrderRejected(rejected, text);
	}

	// ---- queue tracking (each call guards its optional callback, so the sites do not) ----

	// The order, or its new resting price, went to the wire: pre-arm the tracker at that price.
	void QueueSent(uint64_t clientOrderId, const Execution::OrderProfile& profile)
	{
		if (OnOrderSent)
			OnOrderSent(clientOrderId, profile.Ticks, std::abs(profile.Quantity), profile.Sign() >= 0);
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

	// A refused cancel or replace (from the exchange or a dead session): the order stays
	// working as it was. On a refused replace, re-arm the queue tracking at the still-acked
	// price before publishing the rejection.
	void RejectModify(uint64_t clientOrderId, Execution::OrderTargetAction action,
	                         const std::string& text, int32_t seq, const Execution::OrderProfile& refusedProfile)
	{
		const Execution::OrderState acked = LastAcked(clientOrderId);
		const Execution::OrderProfile working = acked.OrderProfile;
		if (action == Execution::OrderTargetAction::Amend && acked.ExchangeOrderId != 0 && working.Quantity != 0)
		{
			QueueSent(clientOrderId, working);
			QueueLive(clientOrderId, acked.ExchangeOrderId);
		}
		OnOrderRejected(MakeHeader(clientOrderId, seq), action, Execution::OrderRejectedSource::Exchange, refusedProfile, {}, text);
	}

	// An order the exchange never saw (its send died with the connection): disarm the queue
	// tracking and reject the exact target so the strategy can decide again.
	void FailUnsent(uint64_t clientOrderId)
	{
		const Execution::OrderTarget target = ReadOrderTarget ? ReadOrderTarget(clientOrderId) : Execution::OrderTarget{};
		const bool valid = target.OrderHeader.OrderId == clientOrderId;
		QueueDone(clientOrderId);
		OnOrderRejected(valid ? target.OrderHeader : MakeHeader(clientOrderId, 0), Execution::OrderTargetAction::Create,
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
		profile.Ticks = static_cast<int32_t>(_tickDivision.ToTicks(priceMantissa));
		profile.Quantity = SignedQuantity(orderQty, side);
		return profile;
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
