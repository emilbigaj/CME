// The matching of triggered orders to the adapter's transmit reports, offline: an order's tick to
// trade is the stamp of the segment that carried its last byte, less its trigger's stamp.
//   1. one order in one segment
//   2. a keep-alive's segment between orders matches nothing
//   3. two orders coalesced into one segment both match it
//   4. an order split across two segments matches the second
//   5. an order whose report was lost leaves unmeasured when the stream passes it
//   6. stream positions wrapping at 32 bits
//   7. a full ring drops the newest order
//
//   TransmitStampTests

#include "TransmitStampMatcher.hpp"

#include <cstdint>
#include <iostream>
#include <string>
#include <vector>

namespace
{

int g_failures = 0;

// Report one condition; a false one fails the run.
void Check(const std::string& what, bool held)
{
	std::cout << (held ? "  ok:   " : "  FAIL: ") << what << "\n";
	if (!held)
		++g_failures;
}

// Feed one transmitted segment and return the tick-to-trade values it produced, in nanoseconds.
std::vector<int64_t> Transmit(ILink3::TransmitStampMatcher& transmitStampMatcher, uint32_t start, uint32_t bytes, int64_t transmitNanos)
{
	std::vector<int64_t> produced;
	transmitStampMatcher.OnTransmitted(start, bytes, Tools::Timestamp(transmitNanos), [&produced](Tools::Duration tickToTrade) { produced.push_back(tickToTrade.TotalNanoseconds); });
	return produced;
}

} // namespace

int main()
{
	ILink3::TransmitStampMatcher transmitStampMatcher;

	std::cout << "1. one order in one segment\n";
	transmitStampMatcher.Push(/*sentBytes*/ 100, Tools::Timestamp(1'000));
	Check("the segment carrying bytes 0-99 gives 4000 ns", Transmit(transmitStampMatcher, 0, 100, 5'000) == std::vector<int64_t>{4'000});
	Check("nothing waits", transmitStampMatcher.Count() == 0);

	std::cout << "2. a keep-alive between orders matches nothing\n";
	transmitStampMatcher.Push(/*sentBytes*/ 250, Tools::Timestamp(10'000));   // the order is bytes 150-249; 100-149 was a keep-alive
	Check("the keep-alive's segment gives nothing", Transmit(transmitStampMatcher, 100, 50, 11'000).empty() && transmitStampMatcher.Count() == 1);
	Check("the order's segment gives 3000 ns", Transmit(transmitStampMatcher, 150, 100, 13'000) == std::vector<int64_t>{3'000});

	std::cout << "3. two orders coalesced into one segment\n";
	transmitStampMatcher.Push(350, Tools::Timestamp(20'000));
	transmitStampMatcher.Push(450, Tools::Timestamp(21'000));
	Check("both match the one segment", Transmit(transmitStampMatcher, 250, 200, 25'000) == std::vector<int64_t>{5'000, 4'000});

	std::cout << "4. an order split across two segments\n";
	transmitStampMatcher.Push(550, Tools::Timestamp(30'000));
	Check("the first half gives nothing", Transmit(transmitStampMatcher, 450, 60, 31'000).empty());
	Check("the half with its last byte gives 2000 ns", Transmit(transmitStampMatcher, 510, 40, 32'000) == std::vector<int64_t>{2'000});

	std::cout << "5. a lost report\n";
	transmitStampMatcher.Push(650, Tools::Timestamp(40'000));
	transmitStampMatcher.Push(750, Tools::Timestamp(41'000));
	Check("the later order's segment measures it alone, and the passed one leaves", Transmit(transmitStampMatcher, 650, 100, 43'000) == std::vector<int64_t>{2'000} && transmitStampMatcher.Count() == 0);

	std::cout << "6. positions wrapping at 32 bits\n";
	transmitStampMatcher.Push(/*sentBytes*/ 40, Tools::Timestamp(50'000));   // the order began 60 bytes before the wrap and ends at byte 39 after it
	Check("the segment before the wrap gives nothing", Transmit(transmitStampMatcher, UINT32_MAX - 159, 100, 51'000).empty() && transmitStampMatcher.Count() == 1);
	Check("the segment across the wrap gives 6000 ns", Transmit(transmitStampMatcher, UINT32_MAX - 59, 100, 56'000) == std::vector<int64_t>{6'000});

	std::cout << "7. a full ring drops the newest\n";
	for (uint32_t order = 0; order < 300; ++order)
		transmitStampMatcher.Push(1'000 + (order + 1) * 10, Tools::Timestamp(60'000));
	Check("256 wait", transmitStampMatcher.Count() == 256);
	Check("one segment over all of them measures 256", Transmit(transmitStampMatcher, 1'000, 3'000, 61'000).size() == 256 && transmitStampMatcher.Count() == 0);
	transmitStampMatcher.Push(10, Tools::Timestamp(1));
	transmitStampMatcher.Clear();
	Check("a cleared ring holds nothing", transmitStampMatcher.Count() == 0);

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
