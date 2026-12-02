// Offline unit test of the audit trail's rendering: recorded wire-log lines, one per message kind
// the spec lists, taken verbatim from this week's certification sessions, through LoggedMessage and
// AuditTrailWriter::RowsOf, checked cell by cell against CME's column rules: message type codes,
// value codes, decimal prices, the timestamp form, the columns a kind does not carry, order flows
// across a request and its Business Reject, and the mass action report's one row per cancelled
// order. Last, when this box has the certification logs, a whole recorded day is written to prove
// the file path end to end.
//
//   AuditTrailTests   (no arguments)

#include "AuditTrail.hpp"

#include <filesystem>
#include <iostream>
#include <sstream>
#include <algorithm>
#include <set>
#include <string>
#include <string_view>

namespace
{
	int g_failures = 0;

	void CheckEqual(const char* what, const std::string& actual, const std::string& expected)
	{
		if (actual == expected)
			std::cout << "  ok:   " << what << " = '" << actual << "'\n";
		else
		{
			std::cout << "  FAIL: " << what << " = '" << actual << "' (expected '" << expected << "')\n";
			++g_failures;
		}
	}

	// The recorded lines, verbatim from /mnt/S/CME/Cert/Logs (MSGW_99, and MSGW_12 for the party registration).
	constexpr std::string_view NewOrderSingleLine = R"log({"ObjectType":"NewOrderSingle514","Direction":"User ==> CME","SoftwareTimestamp":"2026-09-16 01:12:16.534_558_067","NicTimestamp":null,"Price":{"Mantissa":36480000000000},"OrderQty":850,"SecurityID":10588,"Side":"Buy","SeqNum":1,"SenderID":"EBIGAJ","ClOrdID":"1000","PartyDetailsListReqID":1789521135507387,"OrderRequestID":1000,"SendingTimeEpoch":1789521136534549227,"StopPx":{"Mantissa":9223372036854775807},"Location":"US","MinQty":4294967295,"DisplayQty":4294967295,"ExpireDate":65535,"OrdType":"Limit","TimeInForce":"Day","ManualOrderIndicator":"Automated","ExecInst":{"Value":0},"ExecutionMode":"","LiquidityFlag":255,"ManagedOrder":255,"ShortSaleType":255,"DiscretionPrice":{"Mantissa":9223372036854775807},"ReservationPrice":{"Mantissa":9223372036854775807}})log";
	constexpr std::string_view ExecutionReportNewLine = R"log({"ObjectType":"ExecutionReportNew522","Direction":"User <== CME","SoftwareTimestamp":"2026-09-16 01:12:16.538_949_731","NicTimestamp":null,"SeqNum":1,"UUID":1789521135522685,"ExecID":"99962:50701","SenderID":"EBIGAJ","ClOrdID":"1000","PartyDetailsListReqID":1789521135507387,"OrderID":99142729196,"Price":{"Mantissa":36480000000000},"StopPx":{"Mantissa":9223372036854775807},"TransactTime":1789521136535223377,"SendingTimeEpoch":1789521136538457933,"OrderRequestID":1000,"CrossID":18446744073709551615,"HostCrossID":18446744073709551615,"Location":"US","SecurityID":10588,"OrderQty":850,"MinQty":4294967295,"DisplayQty":4294967295,"ExpireDate":20712,"DelayDuration":65535,"OrdType":"Limit","Side":"Buy","TimeInForce":"Day","ManualOrderIndicator":"Automated","PossRetransFlag":"False","SplitMsg":255,"CrossType":255,"ExecInst":{"Value":0},"ExecutionMode":"","LiquidityFlag":255,"ManagedOrder":255,"ShortSaleType":255,"DelayToTime":18446744073709551615,"DiscretionPrice":{"Mantissa":9223372036854775807},"ReservationPrice":{"Mantissa":9223372036854775807},"PriorityIndicator":255})log";
	constexpr std::string_view TradeOutrightFilledLine = R"log({"ObjectType":"ExecutionReportTradeOutright525","Direction":"User <== CME","SoftwareTimestamp":"2026-09-16 01:13:28.041_445_570","NicTimestamp":null,"SeqNum":852,"UUID":1789521135522685,"ExecID":"99962:M:43771TN0001526","SenderID":"EBIGAJ","ClOrdID":"1000","PartyDetailsListReqID":1789521135507387,"LastPx":{"Mantissa":36480000000000},"OrderID":99142729196,"Price":{"Mantissa":36480000000000},"StopPx":{"Mantissa":9223372036854775807},"TransactTime":1789521142616230867,"SendingTimeEpoch":1789521207461636313,"OrderRequestID":1000,"SecExecID":202609161526,"CrossID":18446744073709551615,"HostCrossID":18446744073709551615,"Location":"US","SecurityID":10588,"OrderQty":850,"LastQty":1,"CumQty":850,"MDTradeEntryID":121780,"SideTradeID":1526,"TradeLinkID":4294967295,"LeavesQty":0,"TradeDate":20712,"ExpireDate":20712,"OrdStatus":"Filled","OrdType":"Limit","Side":"Buy","TimeInForce":"Day","ManualOrderIndicator":"Automated","PossRetransFlag":"True","AggressorIndicator":"False","CrossType":255,"ExecInst":{"Value":0},"ExecutionMode":"","LiquidityFlag":255,"ManagedOrder":255,"ShortSaleType":255,"Ownership":9,"DiscretionPrice":{"Mantissa":9223372036854775807},"TrdType":65535,"ExecRestatementReason":255,"SettlDate":65535,"MaturityDate":65535,"CalculatedCcyLastQty":{"Mantissa":9223372036854775807,"Exponent":127},"GrossTradeAmt":{"Mantissa":9223372036854775807,"Exponent":127},"BenchmarkPrice":{"Mantissa":9223372036854775807},"ReservationPrice":{"Mantissa":9223372036854775807},"PriorityIndicator":255,"DisplayLimitPrice":{"Mantissa":9223372036854775807},"NoFills":[{"FillPx":{"Mantissa":36480000000000},"FillQty":1,"FillExecID":"Y1","FillYieldType":4}],"NoOrderEvents":[]})log";
	constexpr std::string_view TradeOutrightPartialLine = R"log({"ObjectType":"ExecutionReportTradeOutright525","Direction":"User <== CME","SoftwareTimestamp":"2026-09-16 04:12:49.055_173_300","NicTimestamp":null,"SeqNum":2,"UUID":1789531956414766,"ExecID":"99962:M:55571TN0007426","SenderID":"EBIGAJ","ClOrdID":"1000","PartyDetailsListReqID":1789531956408052,"LastPx":{"Mantissa":36480000000000},"OrderID":99142735973,"Price":{"Mantissa":36480000000000},"StopPx":{"Mantissa":9223372036854775807},"TransactTime":1789531958477206597,"SendingTimeEpoch":1789531969054142905,"OrderRequestID":1000,"SecExecID":202609167426,"CrossID":18446744073709551615,"HostCrossID":18446744073709551615,"Location":"US","SecurityID":10588,"OrderQty":850,"LastQty":1,"CumQty":1,"MDTradeEntryID":127680,"SideTradeID":7426,"TradeLinkID":4294967295,"LeavesQty":849,"TradeDate":20712,"ExpireDate":20712,"OrdStatus":"PartiallyFilled","OrdType":"Limit","Side":"Buy","TimeInForce":"Day","ManualOrderIndicator":"Automated","PossRetransFlag":"True","AggressorIndicator":"False","CrossType":255,"ExecInst":{"Value":0},"ExecutionMode":"","LiquidityFlag":255,"ManagedOrder":255,"ShortSaleType":255,"Ownership":9,"DiscretionPrice":{"Mantissa":9223372036854775807},"TrdType":65535,"ExecRestatementReason":255,"SettlDate":65535,"MaturityDate":65535,"CalculatedCcyLastQty":{"Mantissa":9223372036854775807,"Exponent":127},"GrossTradeAmt":{"Mantissa":9223372036854775807,"Exponent":127},"BenchmarkPrice":{"Mantissa":9223372036854775807},"ReservationPrice":{"Mantissa":9223372036854775807},"PriorityIndicator":255,"DisplayLimitPrice":{"Mantissa":9223372036854775807},"NoFills":[{"FillPx":{"Mantissa":36480000000000},"FillQty":1,"FillExecID":"Y1","FillYieldType":4}],"NoOrderEvents":[]})log";
	constexpr std::string_view RequestBeforeBusinessRejectLine = R"log({"ObjectType":"NewOrderSingle514","Direction":"User ==> CME","SoftwareTimestamp":"2026-09-14 11:54:05.088_322_767","NicTimestamp":null,"Price":{"Mantissa":36480000000000},"OrderQty":1,"SecurityID":10588,"Side":"Buy","SeqNum":1,"SenderID":"EBIGAJ","ClOrdID":"1000","PartyDetailsListReqID":1789386844074262,"OrderRequestID":1000,"SendingTimeEpoch":1789386845088321347,"StopPx":{"Mantissa":9223372036854775807},"Location":"US","MinQty":4294967295,"DisplayQty":4294967295,"ExpireDate":65535,"OrdType":"Limit","TimeInForce":"Day","ManualOrderIndicator":"Automated","ExecInst":{"Value":0},"ExecutionMode":"","LiquidityFlag":255,"ManagedOrder":255,"ShortSaleType":255,"DiscretionPrice":{"Mantissa":9223372036854775807},"ReservationPrice":{"Mantissa":9223372036854775807}})log";
	constexpr std::string_view BusinessRejectLine = R"log({"ObjectType":"BusinessReject521","Direction":"User <== CME","SoftwareTimestamp":"2026-09-14 11:54:05.097_804_747","NicTimestamp":null,"SeqNum":1,"UUID":1789386844077449,"Text":"Business Reject :  ' Duplicate ClOrdID: 1000 not allowed.'","SenderID":"EBIGAJ","PartyDetailsListReqID":1789386844074262,"SendingTimeEpoch":1789386845096963652,"BusinessRejectRefID":1000,"Location":"US","RefSeqNum":1,"RefTagID":65535,"BusinessRejectReason":133,"RefMsgType":"D","PossRetransFlag":"False","ManualOrderIndicator":"Automated","SplitMsg":255})log";
	constexpr std::string_view OrderCancelReplaceRequestLine = R"log({"ObjectType":"OrderCancelReplaceRequest515","Direction":"User ==> CME","SoftwareTimestamp":"2026-09-14 03:08:14.167_149_476","NicTimestamp":null,"Price":{"Mantissa":18482000000000},"OrderQty":3,"SecurityID":10588,"Side":"Buy","SeqNum":2,"SenderID":"EBIGAJ","ClOrdID":"13001","PartyDetailsListReqID":1789355283104343,"OrderID":18446744073709551615,"StopPx":{"Mantissa":9223372036854775807},"OrderRequestID":13002,"SendingTimeEpoch":1789355294167142876,"Location":"US","MinQty":4294967295,"DisplayQty":4294967295,"ExpireDate":65535,"OrdType":"Limit","TimeInForce":"Day","ManualOrderIndicator":"Automated","OFMOverride":"Enabled","ExecInst":{"Value":0},"ExecutionMode":"","LiquidityFlag":255,"ManagedOrder":255,"ShortSaleType":255,"DiscretionPrice":{"Mantissa":9223372036854775807}})log";
	constexpr std::string_view OrderCancelReplaceRejectLine = R"log({"ObjectType":"OrderCancelReplaceReject536","Direction":"User <== CME","SoftwareTimestamp":"2026-09-14 03:08:14.188_064_842","NicTimestamp":null,"SeqNum":2,"UUID":1789355283110266,"Text":"Orders may not be entered while the market is closed","ExecID":"99962:4727","SenderID":"EBIGAJ","ClOrdID":"13001","PartyDetailsListReqID":1789355283104343,"OrderID":0,"TransactTime":1789355294168549134,"SendingTimeEpoch":1789355294186398813,"OrderRequestID":13002,"Location":"US","CxlRejReason":1003,"DelayDuration":65535,"ManualOrderIndicator":"Automated","PossRetransFlag":"False","SplitMsg":255,"LiquidityFlag":255,"DelayToTime":18446744073709551615})log";
	constexpr std::string_view ExecutionReportModifyLine = R"log({"ObjectType":"ExecutionReportModify531","Direction":"User <== CME","SoftwareTimestamp":"2026-09-14 06:49:29.853_583_830","NicTimestamp":null,"SeqNum":2,"UUID":1789368558832677,"ExecID":"99962:5238","SenderID":"EBIGAJ","ClOrdID":"13001","PartyDetailsListReqID":1789368558825603,"OrderID":99142698885,"Price":{"Mantissa":18482000000000},"StopPx":{"Mantissa":9223372036854775807},"TransactTime":1789368569844153002,"SendingTimeEpoch":1789368569852831850,"OrderRequestID":13002,"CrossID":18446744073709551615,"HostCrossID":18446744073709551615,"Location":"US","SecurityID":10588,"OrderQty":3,"CumQty":0,"LeavesQty":3,"MinQty":4294967295,"DisplayQty":4294967295,"ExpireDate":20710,"DelayDuration":65535,"OrdType":"Limit","Side":"Buy","TimeInForce":"Day","ManualOrderIndicator":"Automated","PossRetransFlag":"False","SplitMsg":255,"CrossType":255,"ExecInst":{"Value":0},"ExecutionMode":"","LiquidityFlag":255,"ManagedOrder":255,"ShortSaleType":255,"DelayToTime":18446744073709551615,"DiscretionPrice":{"Mantissa":9223372036854775807},"PriorityIndicator":255})log";
	constexpr std::string_view ExecutionReportRejectLine = R"log({"ObjectType":"ExecutionReportReject523","Direction":"User <== CME","SoftwareTimestamp":"2026-09-14 03:08:07.098_958_896","NicTimestamp":null,"SeqNum":1,"UUID":1789355283110266,"Text":"Orders may not be entered while the market is closed","ExecID":"99962:4726","SenderID":"EBIGAJ","ClOrdID":"13001","PartyDetailsListReqID":1789355283104343,"OrderID":99142698774,"Price":{"Mantissa":18482000000000},"StopPx":{"Mantissa":9223372036854775807},"TransactTime":1789355284169846178,"SendingTimeEpoch":1789355284486656322,"OrderRequestID":13001,"CrossID":18446744073709551615,"HostCrossID":18446744073709551615,"Location":"US","SecurityID":10588,"OrderQty":2,"MinQty":4294967295,"DisplayQty":4294967295,"OrdRejReason":1003,"ExpireDate":20707,"DelayDuration":65535,"OrdType":"Limit","Side":"Buy","TimeInForce":"Day","ManualOrderIndicator":"Automated","PossRetransFlag":"False","SplitMsg":255,"CrossType":255,"ExecInst":{"Value":0},"ExecutionMode":"","LiquidityFlag":255,"ManagedOrder":255,"ShortSaleType":255,"DelayToTime":18446744073709551615,"DiscretionPrice":{"Mantissa":9223372036854775807},"ReservationPrice":{"Mantissa":9223372036854775807}})log";
	constexpr std::string_view OrderCancelRequestLine = R"log({"ObjectType":"OrderCancelRequest516","Direction":"User ==> CME","SoftwareTimestamp":"2026-09-15 22:55:30.992_385_939","NicTimestamp":null,"OrderID":18446744073709551615,"PartyDetailsListReqID":1789512928976672,"ManualOrderIndicator":"Automated","SeqNum":4,"SenderID":"EBIGAJ","ClOrdID":"1000","OrderRequestID":2000,"SendingTimeEpoch":1789512930992383649,"Location":"US","SecurityID":42216902,"Side":"Buy","LiquidityFlag":255,"OrigOrderUser":""})log";
	constexpr std::string_view ExecutionReportCancelLine = R"log({"ObjectType":"ExecutionReportCancel534","Direction":"User <== CME","SoftwareTimestamp":"2026-09-14 06:51:46.253_681_259","NicTimestamp":null,"SeqNum":2,"UUID":1789368695233686,"ExecID":"99962:5244","SenderID":"EBIGAJ","ClOrdID":"14001","PartyDetailsListReqID":1789368695230678,"OrderID":99142698886,"Price":{"Mantissa":18482000000000},"StopPx":{"Mantissa":9223372036854775807},"TransactTime":1789368706244403938,"SendingTimeEpoch":1789368706252912051,"OrderRequestID":14002,"CrossID":18446744073709551615,"HostCrossID":18446744073709551615,"Location":"US","SecurityID":10588,"OrderQty":1,"CumQty":0,"MinQty":4294967295,"DisplayQty":4294967295,"ExpireDate":20710,"DelayDuration":65535,"OrdType":"Limit","Side":"Buy","TimeInForce":"Day","ManualOrderIndicator":"Automated","PossRetransFlag":"False","SplitMsg":255,"ExecRestatementReason":255,"CrossType":255,"ExecInst":{"Value":0},"ExecutionMode":"","LiquidityFlag":255,"ManagedOrder":255,"ShortSaleType":255,"DelayToTime":18446744073709551615,"DiscretionPrice":{"Mantissa":9223372036854775807},"ReservationPrice":{"Mantissa":9223372036854775807},"PriorityIndicator":255,"OrigOrderUser":"","CancelText":""})log";
	constexpr std::string_view OrderCancelRejectLine = R"log({"ObjectType":"OrderCancelReject535","Direction":"User <== CME","SoftwareTimestamp":"2026-09-11 04:04:39.582_158_064","NicTimestamp":null,"SeqNum":5,"UUID":1789099436564277,"Text":"This order is not in the book 'Order: 99142598532 SenderCompID: MCDBRO'","ExecID":"99961:22942","SenderID":"EBIGAJ","ClOrdID":"9004","PartyDetailsListReqID":1789099436561610,"OrderID":99142598532,"TransactTime":1789099479577142978,"SendingTimeEpoch":1789099479581327103,"OrderRequestID":9005,"Location":"US","CxlRejReason":2045,"DelayDuration":65535,"ManualOrderIndicator":"Automated","PossRetransFlag":"False","SplitMsg":255,"LiquidityFlag":255,"DelayToTime":18446744073709551615})log";
	constexpr std::string_view ExecutionReportEliminationLine = R"log({"ObjectType":"ExecutionReportElimination524","Direction":"User <== CME","SoftwareTimestamp":"2026-09-11 03:37:03.300_217_743","NicTimestamp":null,"SeqNum":6,"UUID":1789097775832892,"ExecID":"99961:22650","SenderID":"EBIGAJ","ClOrdID":"3001","PartyDetailsListReqID":1789097775823416,"OrderID":99142598399,"Price":{"Mantissa":36480000000000},"StopPx":{"Mantissa":9223372036854775807},"TransactTime":1789097823296105500,"SendingTimeEpoch":1789097823299085040,"OrderRequestID":3001,"CrossID":18446744073709551615,"HostCrossID":18446744073709551615,"Location":"US","SecurityID":10588,"CumQty":0,"OrderQty":2,"MinQty":4294967295,"DisplayQty":4294967295,"ExpireDate":20707,"OrdType":"Limit","Side":"Buy","TimeInForce":"Day","ManualOrderIndicator":"Automated","PossRetransFlag":"False","CrossType":255,"ExecInst":{"Value":0},"ExecutionMode":"","LiquidityFlag":255,"ManagedOrder":255,"ShortSaleType":255,"DiscretionPrice":{"Mantissa":9223372036854775807},"ReservationPrice":{"Mantissa":9223372036854775807},"PriorityIndicator":255})log";
	constexpr std::string_view TradeAddendumOutrightLine = R"log({"ObjectType":"ExecutionReportTradeAddendumOutright548","Direction":"User <== CME","SoftwareTimestamp":"2026-09-11 03:36:23.220_514_972","NicTimestamp":null,"SeqNum":3,"UUID":1789097775832892,"ExecID":"99961:M:5984TN0002341","SenderID":"EBIGAJ","ClOrdID":"3001","PartyDetailsListReqID":1789097775823416,"LastPx":{"Mantissa":36482500000000},"OrderID":99142598399,"TransactTime":1789097783014623435,"SendingTimeEpoch":1789097783219071579,"SecExecID":202609112341,"OrigSecondaryExecutionID":202609112340,"Location":"US","SecurityID":10588,"LastQty":1,"SideTradeID":2341,"OrigSideTradeID":2340,"TradeDate":20707,"OrdStatus":"TradeCorrection","ExecType":"TradeCorrection","Side":"Buy","ManualOrderIndicator":"Automated","PossRetransFlag":"False","ExecInst":{"Value":0},"ExecutionMode":"","LiquidityFlag":255,"ManagedOrder":255,"ShortSaleType":255,"DiscretionPrice":{"Mantissa":9223372036854775807},"TrdType":65535,"ExecRestatementReason":255,"SettlDate":65535,"MaturityDate":65535,"CalculatedCcyLastQty":{"Mantissa":9223372036854775807,"Exponent":127},"GrossTradeAmt":{"Mantissa":9223372036854775807,"Exponent":127},"BenchmarkPrice":{"Mantissa":9223372036854775807},"MDTradeEntryID":147904,"ExecRefID":"99961:M:5982TN0002340","NoFills":[{"FillPx":{"Mantissa":36482500000000},"FillQty":1,"FillExecID":"Y1","FillYieldType":11}],"NoOrderEvents":[]})log";
	constexpr std::string_view TradeSpreadLine = R"log({"ObjectType":"ExecutionReportTradeSpread526","Direction":"User <== CME","SoftwareTimestamp":"2026-09-11 03:43:12.374_363_940","NicTimestamp":null,"SeqNum":4,"UUID":1789098170340494,"ExecID":"99961:M:5998TN0000001","SenderID":"EBIGAJ","ClOrdID":"4002","PartyDetailsListReqID":1789098170336857,"LastPx":{"Mantissa":101000000000},"OrderID":99142598406,"Price":{"Mantissa":101000000000},"StopPx":{"Mantissa":9223372036854775807},"TransactTime":1789098192352904350,"SendingTimeEpoch":1789098192373756231,"OrderRequestID":4002,"SecExecID":202609111,"CrossID":18446744073709551615,"HostCrossID":18446744073709551615,"Location":"US","SecurityID":26531,"OrderQty":1,"LastQty":1,"CumQty":1,"MDTradeEntryID":147906,"SideTradeID":1,"LeavesQty":0,"TradeDate":20707,"ExpireDate":20707,"OrdStatus":"Filled","OrdType":"Limit","Side":"Buy","TimeInForce":"Day","ManualOrderIndicator":"Automated","PossRetransFlag":"False","AggressorIndicator":"True","CrossType":255,"TotalNumSecurities":2,"ExecInst":{"Value":0},"ExecutionMode":"","LiquidityFlag":255,"ShortSaleType":255,"NoFills":[{"FillPx":{"Mantissa":101000000000},"FillQty":1,"FillExecID":"Y1","FillYieldType":11}],"NoLegs":[],"NoOrderEvents":[]})log";
	constexpr std::string_view TradeSpreadLegLine = R"log({"ObjectType":"ExecutionReportTradeSpreadLeg527","Direction":"User <== CME","SoftwareTimestamp":"2026-09-11 03:43:12.375_241_614","NicTimestamp":null,"SeqNum":5,"UUID":1789098170340494,"ExecID":"99961:M:5999TN0002344","SenderID":"EBIGAJ","ClOrdID":"4002","Volatility":{"Mantissa":9223372036854775807,"Exponent":127},"PartyDetailsListReqID":1789098170336857,"LastPx":{"Mantissa":36480000000000},"OrderID":99142598406,"UnderlyingPx":{"Mantissa":9223372036854775807},"TransactTime":1789098192352904350,"SendingTimeEpoch":1789098192373856550,"SecExecID":202609111,"Location":"US","OptionDelta":{"Mantissa":2147483647,"Exponent":127},"TimeToExpiration":{"Mantissa":2147483647,"Exponent":127},"RiskFreeRate":{"Mantissa":2147483647,"Exponent":127},"SecurityID":10588,"LastQty":1,"CumQty":1,"SideTradeID":2344,"TradeDate":20707,"OrdStatus":"Filled","OrdType":"Limit","Side":"Buy","PossRetransFlag":"False","SettlDate":65535,"CalculatedCcyLastQty":{"Mantissa":9223372036854775807,"Exponent":127},"GrossTradeAmt":{"Mantissa":9223372036854775807,"Exponent":127},"NoFills":[{"FillPx":{"Mantissa":36480000000000},"FillQty":1,"FillExecID":"Y1","FillYieldType":14}],"NoOrderEvents":[]})log";
	constexpr std::string_view OrderMassActionRequestLine = R"log({"ObjectType":"OrderMassActionRequest529","Direction":"User ==> CME","SoftwareTimestamp":"2026-09-11 04:06:33.790_563_300","NicTimestamp":null,"PartyDetailsListReqID":1789099583778471,"OrderRequestID":1642491470135705599,"ManualOrderIndicator":"Automated","SeqNum":4,"SenderID":"EBIGAJ","SendingTimeEpoch":1789099593790548100,"SecurityGroup":"","Location":"US","SecurityID":2147483647,"MassActionScope":"MarketSegmentID","MarketSegmentID":99,"MassCancelRequestType":255,"Side":255,"OrdType":"","TimeInForce":255,"LiquidityFlag":255,"OrigOrderUser":""})log";
	constexpr std::string_view OrderMassActionReportLine = R"log({"ObjectType":"OrderMassActionReport562","Direction":"User <== CME","SoftwareTimestamp":"2026-09-11 04:06:33.796_949_280","NicTimestamp":null,"SeqNum":4,"UUID":1789099583782960,"SenderID":"EBIGAJ","PartyDetailsListReqID":1789099583778471,"TransactTime":1789099593790000000,"SendingTimeEpoch":1789099593796124310,"OrderRequestID":1642491470135705599,"MassActionReportID":999614,"SecurityGroup":"","Location":"US","SecurityID":2147483647,"DelayDuration":65535,"MassActionResponse":"Accepted","ManualOrderIndicator":"Automated","MassActionScope":"MarketSegmentID","TotalAffectedOrders":3,"LastFragment":"True","MassActionRejectReason":255,"MarketSegmentID":99,"MassCancelRequestType":255,"Side":255,"OrdType":"","TimeInForce":255,"SplitMsg":255,"LiquidityFlag":255,"PossRetransFlag":"False","DelayToTime":18446744073709551615,"OrigOrderUser":"","CancelText":"","NoAffectedOrders":[{"OrigCIOrdID":"10001","AffectedOrderID":99142598541,"CxlQuantity":1},{"OrigCIOrdID":"10002","AffectedOrderID":99142598542,"CxlQuantity":1},{"OrigCIOrdID":"10003","AffectedOrderID":99142598543,"CxlQuantity":1}]})log";
	constexpr std::string_view PartyDetailsDefinitionRequestLine = R"log({"ObjectType":"PartyDetailsDefinitionRequest518","Direction":"User ==> CME","SoftwareTimestamp":"2026-09-16 01:12:15.507_390_049","NicTimestamp":null,"PartyDetailsListReqID":1789521135507387,"SendingTimeEpoch":1789521135507387549,"ListUpdateAction":"Add","SeqNum":1,"Memo":"","AvgPxGroupID":"","SelfMatchPreventionID":18446744073709551615,"CmtaGiveupCD":"","CustOrderCapacity":"Memberfirmtradingforitsproprietaryaccount","ClearingAccountType":"Customer","SelfMatchPreventionInstruction":"","AvgPxIndicator":"NoAveragePricing","ClearingTradePriceType":"TradeClearingatExecutionPrice","CustOrderHandlingInst":"ClientElectronic","Executor":18446744073709551615,"IDMShortCode":18446744073709551615,"NoPartyDetails":[{"PartyDetailID":"BRO","PartyDetailRole":"ExecutingFirm"},{"PartyDetailID":"EBIGAJ","PartyDetailRole":"Operator"},{"PartyDetailID":"EBIGAJSIM","PartyDetailRole":"CustomerAccount"}],"NoTrdRegPublications":[]})log";
	constexpr std::string_view SequenceLine = R"log({"ObjectType":"Sequence506","Direction":"User ==> CME","SoftwareTimestamp":"2026-09-16 01:12:41.534_585_260","NicTimestamp":null,"UUID":1789521135522685,"NextSeqNo":4,"FaultToleranceIndicator":"Primary","KeepAliveIntervalLapsed":"NotLapsed"})log";

	// The one row a line renders to; a line that renders to none or several fails here.
	AuditTrail::Row RowOf(AuditTrail::AuditTrailWriter& writer, std::string_view line, int32_t marketSegmentId = 99)
	{
		static const AuditTrail::Symbols symbols{{10588, "0DEH5"}, {26531, "0DEH5-0DEM5"}};
		const std::vector<AuditTrail::Row> rows = writer.RowsOf(AuditTrail::LoggedMessage::Parse(line, marketSegmentId, symbols));
		CheckEqual("rows rendered", std::to_string(rows.size()), "1");
		return rows.empty() ? AuditTrail::Row{} : rows.front();
	}
}

int main()
{
	using namespace AuditTrail;

	// Step 0: The text forms on their own.
	std::cout << "Text forms:\n";
	CheckEqual("timestamp", ToCmeTimestamp(1789521136534549227), "20260916-01:12:16.534");
	CheckEqual("whole price", ToDecimal(36480000000000), "36480");
	CheckEqual("fractional price", ToDecimal(36482500000000), "36482.5");
	CheckEqual("negative price", ToDecimal(-1500000000), "-1.5");
	CheckEqual("cell with a comma", ToCsvCell("a,b"), "\"a,b\"");
	CheckEqual("cell with quotes", ToCsvCell("say \"hi\""), "\"say \"\"hi\"\"\"");
	const std::string header = JoinCsv(ColumnNames);
	CheckEqual("header first columns", header.substr(0, 59), "Sending Timestamps,Message Direction,Operator ID,Session ID");
	CheckEqual("header column count", std::to_string(std::count(header.begin(), header.end(), ',') + 1), "54");

	// Step 0b: A trade date's window: 17:00 Chicago the day before to 17:00 Chicago on the day, in UTC (Chicago is UTC-5 in September).
	{
		const auto [open, close] = Server::CmeTradeDateWindow(Tools::Timestamp::FromString("2026-09-22", "%Y-%m-%d"));
		CheckEqual("trade date opens", open.ToString().substr(0, 19), "2026-09-21 22:00:00");
		CheckEqual("trade date closes", close.ToString().substr(0, 19), "2026-09-22 22:00:00");
	}

	// A writer for the certification session; the session id is the config's.
	ILink3::ILink3Config config;
	config.Environment = ILink3::Environment::Cert;
	config.SessionID = std::string("ABC");
	AuditTrailWriter writer(config, Symbols{{10588, "0DEH5"}, {26531, "0DEH5-0DEM5"}});

	// Step 1: The order's own request: D, our direction, CME's codes for side, type and qualifier, the price as decimal, blanks for nulls.
	std::cout << "NewOrderSingle (D):\n";
	Row row = RowOf(writer, NewOrderSingleLine);
	CheckEqual("Sending Timestamps", row[Column::SendingTimestamps], "20260916-01:12:16.534");
	CheckEqual("Message Direction", row[Column::MessageDirection], "TO CME");
	CheckEqual("Operator ID", row[Column::OperatorId], "EBIGAJ");
	CheckEqual("Session ID", row[Column::SessionId], "ABC");
	CheckEqual("Manual Order Indicator", row[Column::ManualOrderIndicator], "0");
	CheckEqual("Message Type", row[Column::MessageType], "D");
	CheckEqual("Instrument (by symbol)", row[Column::Instrument], "0DEH5");
	CheckEqual("Order Flow ID", row[Column::OrderFlowId], "1000-1");
	CheckEqual("CME Globex Order ID (none yet)", row[Column::GlobexOrderId], "");
	CheckEqual("Client Order ID", row[Column::ClientOrderId], "1000");
	CheckEqual("Order Request ID", row[Column::OrderRequestId], "1000");
	CheckEqual("Buy/Sell Indicator", row[Column::BuySellIndicator], "1");
	CheckEqual("Quantity", row[Column::Quantity], "850");
	CheckEqual("Limit Price", row[Column::LimitPrice], "36480");
	CheckEqual("Stop Price (null)", row[Column::StopPrice], "");
	CheckEqual("Order Type", row[Column::OrderType], "2");
	CheckEqual("Order Qualifier", row[Column::OrderQualifier], "0");
	CheckEqual("Display Quantity (null)", row[Column::DisplayQuantity], "");
	CheckEqual("Country of Origin", row[Column::CountryOfOrigin], "US");
	CheckEqual("Party Details List Request ID", row[Column::PartyDetailsListRequestId], "1789521135507387");
	CheckEqual("Fill Price (not a column of D)", row[Column::FillPrice], "");

	// Step 2: The acknowledgment joins the flow the request opened and carries CME's order id.
	std::cout << "ExecutionReportNew (8--0):\n";
	row = RowOf(writer, ExecutionReportNewLine);
	CheckEqual("Message Type", row[Column::MessageType], "8--0");
	CheckEqual("Message Direction", row[Column::MessageDirection], "FROM CME");
	CheckEqual("Order Flow ID", row[Column::OrderFlowId], "1000-1");
	CheckEqual("CME Globex Order ID", row[Column::GlobexOrderId], "99142729196");
	CheckEqual("Quantity", row[Column::Quantity], "850");

	// Step 3: Fills: 8--2 full and 8--1 partial, the fill columns filled, the order's terms not (they are not fill columns).
	std::cout << "ExecutionReportTradeOutright (8--2, 8--1):\n";
	row = RowOf(writer, TradeOutrightFilledLine);
	CheckEqual("Message Type (full)", row[Column::MessageType], "8--2");
	CheckEqual("Order Flow ID", row[Column::OrderFlowId], "1000-1");
	CheckEqual("Fill Price", row[Column::FillPrice], "36480");
	CheckEqual("Fill Quantity", row[Column::FillQuantity], "1");
	CheckEqual("Cumulative Quantity", row[Column::CumulativeQuantity], "850");
	CheckEqual("Remaining Quantity", row[Column::RemainingQuantity], "0");
	CheckEqual("Aggressor Flag", row[Column::AggressorFlag], "0");
	CheckEqual("CME Globex Message ID", row[Column::GlobexMessageId], "1526");
	CheckEqual("Quantity (not a fill column)", row[Column::Quantity], "");
	CheckEqual("Limit Price (not a fill column)", row[Column::LimitPrice], "");
	row = RowOf(writer, TradeOutrightPartialLine);
	CheckEqual("Message Type (partial)", row[Column::MessageType], "8--1");
	CheckEqual("Remaining Quantity", row[Column::RemainingQuantity], "849");

	// Step 4: A NewOrderSingle reusing a client id opens a second flow, and the Business Reject that names only the request id lands in it.
	std::cout << "BusinessReject (j) after a request reusing ClOrdID 1000:\n";
	row = RowOf(writer, RequestBeforeBusinessRejectLine);
	CheckEqual("Order Flow ID (second flow)", row[Column::OrderFlowId], "1000-2");
	row = RowOf(writer, BusinessRejectLine);
	CheckEqual("Message Type", row[Column::MessageType], "j");
	CheckEqual("Order Flow ID (by the request id)", row[Column::OrderFlowId], "1000-2");
	CheckEqual("Reject Reason", row[Column::RejectReason], "133--1000");
	CheckEqual("Country of Origin", row[Column::CountryOfOrigin], "US");
	CheckEqual("Client Order ID (none on a business reject)", row[Column::ClientOrderId], "");

	// Step 5: A cancel/replace with in-flight mitigation, its reject, the modify acknowledgment, and an order reject with its text.
	std::cout << "OrderCancelReplaceRequest (G), OrderCancelReplaceReject (9--2), ExecutionReportModify (8--5), ExecutionReportReject (8--8):\n";
	row = RowOf(writer, OrderCancelReplaceRequestLine);
	CheckEqual("Message Type", row[Column::MessageType], "G");
	CheckEqual("IFM Flag", row[Column::IfmFlag], "1");
	CheckEqual("Order Flow ID (opened on first sight)", row[Column::OrderFlowId], "13001-1");
	CheckEqual("Quantity", row[Column::Quantity], "3");
	CheckEqual("Limit Price", row[Column::LimitPrice], "18482");
	CheckEqual("CME Globex Order ID (null on a replace without it)", row[Column::GlobexOrderId], "");
	row = RowOf(writer, OrderCancelReplaceRejectLine);
	CheckEqual("Message Type", row[Column::MessageType], "9--2");
	CheckEqual("Reject Reason", row[Column::RejectReason], "1003--Orders may not be entered while the market is closed");
	CheckEqual("Order Flow ID", row[Column::OrderFlowId], "13001-1");
	row = RowOf(writer, ExecutionReportModifyLine);
	CheckEqual("Message Type", row[Column::MessageType], "8--5");
	CheckEqual("CME Globex Order ID", row[Column::GlobexOrderId], "99142698885");
	row = RowOf(writer, ExecutionReportRejectLine);
	CheckEqual("Message Type", row[Column::MessageType], "8--8");
	CheckEqual("Reject Reason", row[Column::RejectReason], "1003--Orders may not be entered while the market is closed");
	CheckEqual("Instrument (not a reject column)", row[Column::Instrument], "");

	// Step 6: A cancel request without the order id, the cancel acknowledgment, and a cancel reject.
	std::cout << "OrderCancelRequest (F), ExecutionReportCancel (8--4), OrderCancelReject (9--1):\n";
	row = RowOf(writer, OrderCancelRequestLine);
	CheckEqual("Message Type", row[Column::MessageType], "F");
	CheckEqual("CME Globex Order ID (null)", row[Column::GlobexOrderId], "");
	CheckEqual("Instrument", row[Column::Instrument], "42216902");
	CheckEqual("Buy/Sell Indicator", row[Column::BuySellIndicator], "1");
	CheckEqual("Quantity (not a cancel column)", row[Column::Quantity], "");
	row = RowOf(writer, ExecutionReportCancelLine);
	CheckEqual("Message Type", row[Column::MessageType], "8--4");
	CheckEqual("Source of Cancellation (null)", row[Column::SourceOfCancellation], "");
	CheckEqual("Cross ID (null)", row[Column::CrossId], "");
	row = RowOf(writer, OrderCancelRejectLine);
	CheckEqual("Message Type", row[Column::MessageType], "9--1");
	CheckEqual("Reject Reason", row[Column::RejectReason], "2045--This order is not in the book 'Order: 99142598532 SenderCompID: MCDBRO'");

	// Step 7: An elimination and a trade correction addendum.
	std::cout << "ExecutionReportElimination (8--C), TradeAddendumOutright (8--G):\n";
	row = RowOf(writer, ExecutionReportEliminationLine);
	CheckEqual("Message Type", row[Column::MessageType], "8--C");
	CheckEqual("Cumulative Quantity", row[Column::CumulativeQuantity], "0");
	row = RowOf(writer, TradeAddendumOutrightLine);
	CheckEqual("Message Type", row[Column::MessageType], "8--G");
	CheckEqual("Fill Price", row[Column::FillPrice], "36482.5");
	CheckEqual("Fill Quantity", row[Column::FillQuantity], "1");
	CheckEqual("CME Globex Message ID", row[Column::GlobexMessageId], "2341");
	CheckEqual("Order Request ID (not an addendum column)", row[Column::OrderRequestId], "");

	// Step 8: A spread fill and one of its legs: both full fills, each on its own instrument, in one flow.
	std::cout << "ExecutionReportTradeSpread and Leg (8--2):\n";
	row = RowOf(writer, TradeSpreadLine);
	CheckEqual("Message Type", row[Column::MessageType], "8--2");
	CheckEqual("Instrument (the spread, by symbol)", row[Column::Instrument], "0DEH5-0DEM5");
	CheckEqual("Fill Price", row[Column::FillPrice], "101");
	CheckEqual("Aggressor Flag", row[Column::AggressorFlag], "1");
	CheckEqual("Order Flow ID", row[Column::OrderFlowId], "4002-1");
	row = RowOf(writer, TradeSpreadLegLine);
	CheckEqual("Message Type", row[Column::MessageType], "8--2");
	CheckEqual("Instrument (the leg, by symbol)", row[Column::Instrument], "0DEH5");
	CheckEqual("Fill Price", row[Column::FillPrice], "36480");
	CheckEqual("Order Flow ID", row[Column::OrderFlowId], "4002-1");

	// Step 9: A mass cancel scoped to the market segment: CA--9 naming the segment, and BZ--9 once per cancelled order with an exact 64-bit request id.
	std::cout << "OrderMassActionRequest (CA--9), OrderMassActionReport (BZ--9):\n";
	row = RowOf(writer, OrderMassActionRequestLine);
	CheckEqual("Message Type", row[Column::MessageType], "CA--9");
	CheckEqual("Instrument (the market segment)", row[Column::Instrument], "99");
	CheckEqual("Order Request ID (64-bit, exact)", row[Column::OrderRequestId], "1642491470135705599");
	CheckEqual("Buy/Sell Indicator (null)", row[Column::BuySellIndicator], "");
	CheckEqual("Order Flow ID (not a mass action column)", row[Column::OrderFlowId], "");
	const std::vector<Row> cancelled = writer.RowsOf(LoggedMessage::Parse(OrderMassActionReportLine, 99, Symbols{}));
	CheckEqual("rows, one per cancelled order", std::to_string(cancelled.size()), "3");
	CheckEqual("Message Type", cancelled.front()[Column::MessageType], "BZ--9");
	CheckEqual("Processed Entries", cancelled.front()[Column::ProcessedEntries], "3");
	CheckEqual("CME Globex Order ID (first cancelled)", cancelled.front()[Column::GlobexOrderId], "99142598541");
	CheckEqual("cancelled orders distinct", std::to_string(cancelled.front()[Column::GlobexOrderId] != cancelled.back()[Column::GlobexOrderId]), "1");

	// Step 10: The party registration on the Service Gateway: CX with the roles in their columns and the compliance codes.
	std::cout << "PartyDetailsDefinitionRequest (CX):\n";
	row = RowOf(writer, PartyDetailsDefinitionRequestLine, 12);
	CheckEqual("Message Type", row[Column::MessageType], "CX");
	CheckEqual("Operator ID (the Operator role)", row[Column::OperatorId], "EBIGAJ");
	CheckEqual("Executing Firm ID", row[Column::ExecutingFirmId], "BRO");
	CheckEqual("Account Number", row[Column::AccountNumber], "EBIGAJSIM");
	CheckEqual("Take Up Firm (none)", row[Column::TakeUpFirm], "");
	CheckEqual("ListUpdateAction", row[Column::ListUpdateAction], "A");
	CheckEqual("Customer Type Indicator", row[Column::CustomerTypeIndicator], "2");
	CheckEqual("Origin", row[Column::Origin], "0");
	CheckEqual("Clearing Trade Price Type", row[Column::ClearingTradePriceType], "0");
	CheckEqual("Customer Handling Instr", row[Column::CustomerHandlingInstruction], "Y");
	CheckEqual("Average Px Ind", row[Column::AveragePxIndicator], "0");
	CheckEqual("Self-Match Prevention Instr (null)", row[Column::SelfMatchPreventionInstruction], "");
	CheckEqual("Self-Matching Prevention ID (null)", row[Column::SelfMatchPreventionId], "");
	CheckEqual("Manual Order Indicator (none on the message)", row[Column::ManualOrderIndicator], "");
	CheckEqual("Party Details List Request ID", row[Column::PartyDetailsListRequestId], "1789521135507387");

	// Step 11: The session layer has no rows.
	std::cout << "Sequence (session layer):\n";
	CheckEqual("rows", std::to_string(writer.RowsOf(LoggedMessage::Parse(SequenceLine, 99, Symbols{})).size()), "0");

	// Step 12: A whole recorded day, when this box has the certification logs: the file path end to end.
	const std::filesystem::path certConfig = "/mnt/S/CME/Cert/Config/ILink3.json";
	if (std::filesystem::exists(certConfig))
	{
		std::cout << "Recorded day 2026-09-16 from the certification logs:\n";
		AuditTrailWriter dayWriter(ILink3::ILink3Config::Load(certConfig), Symbols{});
		std::ostringstream csv;
		dayWriter.Write(Tools::Timestamp::FromString("2026-09-16", "%Y-%m-%d"), csv);
		const std::string text = csv.str();
		const auto lineCount = std::count(text.begin(), text.end(), '\n');
		CheckEqual("more rows than the day's 2550 fills", std::to_string(lineCount > 2550), "1");
		std::cout << text.substr(0, text.find('\n', text.find('\n') + 1) + 1);

		// Step 13: The production sample on the recorded logs. Trade date 2026-09-16 opens 2026-09-15 22:00 UTC, so the Service Gateway's sample spans two UTC log files (9 registrations, in one time order, none doubled by the registration search); the order session's sample carries one CX row for every registration id its rows reference, and so do both gateways sampled together.
		std::cout << "Production sample, trade date 2026-09-16, Service Gateway session (segment 12):\n";
		const auto sample = [&](std::vector<int32_t> marketSegmentIds)
		{
			std::ostringstream out;
			dayWriter.WriteProductionSample(Tools::Timestamp::FromString("2026-09-16", "%Y-%m-%d"), marketSegmentIds, out);
			std::vector<std::vector<std::string>> rows;
			std::istringstream lines(out.str());
			for (std::string line; std::getline(lines, line);)
			{
				std::vector<std::string> cells;
				std::istringstream fields(line);
				for (std::string cell; std::getline(fields, cell, ',');)
					cells.push_back(cell);
				rows.push_back(cells);
			}
			rows.erase(rows.begin());
			return rows;
		};
		const auto cell = [](const std::vector<std::string>& cells, Column column) { return cells[magic_enum::enum_integer(column)]; };
		const auto sequential = [&](const std::vector<std::vector<std::string>>& rows) { return std::is_sorted(rows.begin(), rows.end(), [&](const auto& a, const auto& b) { return cell(a, Column::SendingTimestamps) < cell(b, Column::SendingTimestamps); }); };
		const std::vector<std::vector<std::string>> serviceRows = sample({12});
		CheckEqual("rows (the window's registrations, from both files, once each)", std::to_string(serviceRows.size()), "9");
		CheckEqual("first row is from the earlier UTC file", cell(serviceRows.front(), Column::SendingTimestamps).substr(0, 11), "20260915-22");
		CheckEqual("last row is from the trade date's UTC file", cell(serviceRows.back(), Column::SendingTimestamps).substr(0, 9), "20260916-");
		CheckEqual("timestamps sequential", std::to_string(sequential(serviceRows)), "1");

		std::cout << "Production sample, trade date 2026-09-16, order session (segment 99):\n";
		const std::vector<std::vector<std::string>> orderRows = sample({99});
		std::set<std::string> referenced, registered;
		for (const std::vector<std::string>& cells : orderRows)
			if (const std::string id = cell(cells, Column::PartyDetailsListRequestId); !id.empty())
				(cell(cells, Column::MessageType) == "CX" ? registered : referenced).insert(id);
		CheckEqual("every referenced registration id has its CX row", std::to_string(referenced == registered), "1");
		CheckEqual("one CX row per registration", std::to_string(std::count_if(orderRows.begin(), orderRows.end(), [&](const auto& cells) { return cell(cells, Column::MessageType) == "CX"; })), std::to_string(registered.size()));
		CheckEqual("timestamps sequential", std::to_string(sequential(orderRows)), "1");
		CheckEqual("the day's business rows are all there (2550 fills and more)", std::to_string(orderRows.size() > 2550), "1");

		std::cout << "Production sample, trade date 2026-09-16, both gateways together (as \"all\" samples them):\n";
		const std::vector<std::vector<std::string>> bothRows = sample({12, 99});
		std::set<std::string> bothRegistered;
		for (const std::vector<std::string>& cells : bothRows)
			if (cell(cells, Column::MessageType) == "CX")
				bothRegistered.insert(cell(cells, Column::PartyDetailsListRequestId));
		CheckEqual("one CX row per registration, the Service Gateway's window not doubled by the search", std::to_string(std::count_if(bothRows.begin(), bothRows.end(), [&](const auto& cells) { return cell(cells, Column::MessageType) == "CX"; })), std::to_string(bothRegistered.size()));

		// Step 14: A day with orders sent while a CME message was in flight (2026-09-14): the file shows CME's send clock, and is ordered by it, so it still runs sequentially.
		std::cout << "Production sample, trade date 2026-09-14, order session (segment 99), sends inside CME transit:\n";
		std::ostringstream inflight;
		dayWriter.WriteProductionSample(Tools::Timestamp::FromString("2026-09-14", "%Y-%m-%d"), {99}, inflight);
		std::vector<std::string> stamps;
		std::istringstream inflightLines(inflight.str());
		for (std::string line; std::getline(inflightLines, line);)
			stamps.push_back(line.substr(0, line.find(',')));
		stamps.erase(stamps.begin());
		CheckEqual("rows", std::to_string(stamps.size() > 100), "1");
		CheckEqual("timestamps sequential", std::to_string(std::is_sorted(stamps.begin(), stamps.end())), "1");
	}

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
