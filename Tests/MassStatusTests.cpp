// Offline unit test of the working-order reconcile's wire layer: the OrderMassStatusRequest a
// reconnect sends, and the client order id round trip the answer is matched by. Both are checked
// because the reconcile's safety rests on them — a filter set where CME expects absence narrows the
// answer, and a narrowed answer reads as "not working" and condemns a live order.
//
//   MassStatusTests   (no arguments)

#include "Wire.hpp"
#include "ILink3Sbe.hpp"
#include "OrderIdAllocator.hpp"

#include <cstdint>
#include <iostream>
#include <string>

namespace
{
	int g_failures = 0;

	template <typename A, typename B>
	void Check(const char* what, const A& actual, const B& expected)
	{
		if (actual == static_cast<A>(expected))
			std::cout << "  ok:   " << what << " = " << +actual << "\n";
		else
		{
			std::cout << "  FAIL: " << what << " = " << +actual << " (expected " << +static_cast<A>(expected) << ")\n";
			++g_failures;
		}
	}

	void CheckTrue(const char* what, bool actual)
	{
		if (actual)
			std::cout << "  ok:   " << what << "\n";
		else
		{
			std::cout << "  FAIL: " << what << "\n";
			++g_failures;
		}
	}
}

int main()
{
	using namespace ILink3;

	// The schema's own "not present" values: Int32NULL and uInt8NULL from ilinkbinary.xml.
	constexpr int32_t Int32Null = 2147483647;
	constexpr uint8_t ByteNull = 255;

	// Step 1: The request as built. Every optional filter must be absent — CME reads an absent
	// time-in-force as day, good-till-cancel and good-till-date together, so setting Day here would
	// hide every resting good-till order from the answer and the reconcile would fail them.
	std::cout << "OrderMassStatusRequest as built:\n";
	const uint64_t massStatusReqId = 1234567890123456789ULL;
	const OrderMassStatusRequest request = NewOrderMassStatusRequest(massStatusReqId, /*marketSegmentId*/ 64, "EBIGAJ", "CHI");
	Check("MassStatusReqID",   request.MassStatusReqID, massStatusReqId);
	Check("MassStatusReqType", static_cast<uint8_t>(request.MassStatusReqType), static_cast<uint8_t>(MassStatusReqTyp::MarketSegment));   // the all-orders scope is CGW-only; an MSGW session sending it draws reject 115
	Check("OrdStatusReqType absent", static_cast<uint8_t>(request.OrdStatusReqType), ByteNull);
	Check("TimeInForce absent",      static_cast<uint8_t>(request.TimeInForce), ByteNull);
	Check("SecurityID absent",       request.SecurityID, Int32Null);
	Check("MarketSegmentID named",  request.MarketSegmentID, uint8_t{64});   // required with segment scope
	Check("ManualOrderIndicator automated", static_cast<uint8_t>(request.ManualOrderIndicator), static_cast<uint8_t>(ManualOrdIndReq::Automated));
	CheckTrue("SenderID stamped", request.SenderID.ToString() == "EBIGAJ");
	CheckTrue("Location stamped", request.Location.ToString() == "CHI");

	// Step 2: Framed and read back, the way the gateway sends it and CME parses it.
	std::cout << "Framed on the wire:\n";
	alignas(8) uint8_t buffer[256]{};
	const size_t length = FrameMessage(buffer, OrderMassStatusRequest::TemplateId, OrderMassStatusRequest::BlockLength, &request, sizeof(request), 0);
	Check("framed length", length, MessagePrefixLength + OrderMassStatusRequest::BlockLength);
	Check("block length is the schema's", static_cast<int>(sizeof(OrderMassStatusRequest)), static_cast<int>(OrderMassStatusRequest::BlockLength));

	FramedMessage framed{};
	CheckTrue("frames back", TryFrame(std::span<const uint8_t>(buffer, length), framed));
	Check("template id", framed.TemplateId, OrderMassStatusRequest::TemplateId);
	const OrderMassStatusRequest* decoded = framed.As<OrderMassStatusRequest>();
	Check("decoded MassStatusReqID", decoded->MassStatusReqID, massStatusReqId);
	Check("decoded request type",    static_cast<uint8_t>(decoded->MassStatusReqType), static_cast<uint8_t>(MassStatusReqTyp::MarketSegment));
	Check("decoded TimeInForce absent", static_cast<uint8_t>(decoded->TimeInForce), ByteNull);

	// Step 3: The cancel-everything request. Same trap as above and worse consequences — a filter set
	// where CME expects absence leaves the orders it excluded resting after a kill switch was pulled.
	std::cout << "OrderMassActionRequest as built:\n";
	const uint64_t orderRequestId = 987654321ULL;
	const OrderMassActionRequest cancelAll = NewOrderMassActionRequest(orderRequestId, /*marketSegmentId*/ 64, "EBIGAJ", "CHI");
	Check("OrderRequestID",   cancelAll.OrderRequestID, orderRequestId);
	Check("MassActionScope",  static_cast<uint8_t>(cancelAll.MassActionScope), static_cast<uint8_t>(MassActionScope::MarketSegmentID));   // same rule as the status request
	Check("SecurityID absent",            cancelAll.SecurityID, Int32Null);
	Check("MarketSegmentID named",       cancelAll.MarketSegmentID, uint8_t{64});
	Check("MassCancelRequestType absent", static_cast<uint8_t>(cancelAll.MassCancelRequestType), ByteNull);
	Check("Side absent (both sides)",     static_cast<uint8_t>(cancelAll.Side), ByteNull);
	Check("OrdType absent (all types)",   static_cast<uint8_t>(cancelAll.OrdType), static_cast<uint8_t>(0));   // charNULL is 0, not 255
	Check("TimeInForce absent (day and good-till)", static_cast<uint8_t>(cancelAll.TimeInForce), ByteNull);
	Check("MassActionType is the constant", static_cast<uint8_t>(OrderMassActionRequest::MassActionType), static_cast<uint8_t>('3'));

	alignas(8) uint8_t cancelBuffer[256]{};
	const size_t cancelLength = FrameMessage(cancelBuffer, OrderMassActionRequest::TemplateId, OrderMassActionRequest::BlockLength, &cancelAll, sizeof(cancelAll), 0);
	Check("framed length", cancelLength, MessagePrefixLength + OrderMassActionRequest::BlockLength);
	Check("block length is the schema's", static_cast<int>(sizeof(OrderMassActionRequest)), static_cast<int>(OrderMassActionRequest::BlockLength));
	FramedMessage cancelFramed{};
	CheckTrue("frames back", TryFrame(std::span<const uint8_t>(cancelBuffer, cancelLength), cancelFramed));
	Check("template id", cancelFramed.TemplateId, OrderMassActionRequest::TemplateId);
	Check("decoded scope", static_cast<uint8_t>(cancelFramed.As<OrderMassActionRequest>()->MassActionScope), static_cast<uint8_t>(MassActionScope::MarketSegmentID));

	// Step 4: Time-in-force reaching the wire. A wrong value here is not a rejected order — it is an
	// order that rests when the strategy meant it to kill, so every mapping is pinned.
	std::cout << "Time in force mapping:\n";
	TimeInForce wireTimeInForce{};
	CheckTrue("Day maps",               TryGetTimeInForce(Execution::TimeInForce::Day, wireTimeInForce));
	Check("  -> Day",                   static_cast<uint8_t>(wireTimeInForce), static_cast<uint8_t>(TimeInForce::Day));
	CheckTrue("GoodTillCancel maps",    TryGetTimeInForce(Execution::TimeInForce::GoodTillCancel, wireTimeInForce));
	Check("  -> GoodTillCancel",        static_cast<uint8_t>(wireTimeInForce), static_cast<uint8_t>(TimeInForce::GoodTillCancel));
	CheckTrue("ImmediateOrCancel maps", TryGetTimeInForce(Execution::TimeInForce::ImmediateOrCancel, wireTimeInForce));
	Check("  -> FillAndKill (CME's name for it)", static_cast<uint8_t>(wireTimeInForce), static_cast<uint8_t>(TimeInForce::FillAndKill));
	CheckTrue("FillOrKill maps",        TryGetTimeInForce(Execution::TimeInForce::FillOrKill, wireTimeInForce));
	Check("  -> FillOrKill",            static_cast<uint8_t>(wireTimeInForce), static_cast<uint8_t>(TimeInForce::FillOrKill));
	// The auction qualifiers have no time-in-force on Globex; they must be refused, never defaulted to Day.
	CheckTrue("OpeningAuction refused", !TryGetTimeInForce(Execution::TimeInForce::OpeningAuction, wireTimeInForce));
	CheckTrue("ClosingAuction refused", !TryGetTimeInForce(Execution::TimeInForce::ClosingAuction, wireTimeInForce));

	// And it reaches the order it is built into, rather than a hardcoded default.
	const NewOrderSingle killOrder = NewLimitOrder(5000, SideReq::Buy, 1, 100, TimeInForce::FillAndKill, 42, "EBIGAJ", 0, 7, "CHI");
	Check("order carries the time in force", static_cast<uint8_t>(killOrder.TimeInForce), static_cast<uint8_t>(TimeInForce::FillAndKill));

	// Step 5: The client order id round trip. Each status report is matched to one of our orders by
	// parsing its ClOrdID back, so the pair must be exact for a realistically packed id.
	std::cout << "Client order id round trip:\n";
	Execution::OrderId orderId{};
	orderId.LocalIndex(5).ClientId(3).StrategyId(3).InstrumentId(1234).Generation(4000000000U);
	Tools::StringN<20> clOrdId{};
	SetClientOrderId(clOrdId, orderId.ClientOrderId);
	Execution::OrderId parsed{};
	CheckTrue("parses", TryParseClientOrderId(clOrdId, parsed));
	Check("round trips exactly", parsed.ClientOrderId, orderId.ClientOrderId);
	Check("instrument survives", parsed.InstrumentId(), 1234);
	Check("generation survives", parsed.Generation(), 4000000000U);

	// An empty ClOrdID must fail to parse, not read as order zero: a report naming no order (a
	// terminator, were CME to send one) has to leave the working list empty so the reconcile
	// settles on "nothing working" instead of sparing order zero.
	Tools::StringN<20> empty{};
	Execution::OrderId fromEmpty{12345};
	CheckTrue("empty ClOrdID does not parse", !TryParseClientOrderId(empty, fromEmpty));

	std::cout << (g_failures == 0 ? "\nPASS\n" : "\nFAIL\n");
	return g_failures == 0 ? 0 : 1;
}
