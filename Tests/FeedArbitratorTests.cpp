// The A/B feed arbitrator offline, on scripted packets: the first copy of each packet is delivered
// and its twin dropped, and when the channel numbers from 1 again (CME's weekly and Saturday
// restarts) the new numbering is delivered rather than thrown away as old — on a quiet channel whose
// numbers never reached a million as surely as on a busy one. A copy of a packet from before the
// restart, arriving after it, is still a copy.
//
//   FeedArbitratorTests

#include "FeedArbitrator.hpp"

#include <cstdint>
#include <cstring>
#include <deque>
#include <iostream>
#include <string>
#include <sys/types.h>

static int g_failures = 0;

static void CheckEqual(const std::string& what, int64_t actual, int64_t expected)
{
	std::cout << (actual == expected ? "  ok:   " : "  FAIL: ") << what << " = " << actual << (actual == expected ? "" : ", expected " + std::to_string(expected)) << "\n";
	if (actual != expected)
		++g_failures;
}

// One side of the pair: hands out the packets queued on it, each a bare packet header.
struct ScriptedReceiver
{
	std::deque<Mdp3::PacketHeader> Queued;
	Tools::Timestamp LastNicTimestamp;

	ssize_t Recv(std::span<uint8_t> buffer)
	{
		if (Queued.empty())
			return -1;
		const Mdp3::PacketHeader header = Queued.front();
		Queued.pop_front();
		std::memcpy(buffer.data(), &header, sizeof(header));
		return static_cast<ssize_t>(sizeof(header));
	}

	void Close() {}
};

// Everything the arbitrator delivers until both sides run dry, as packet numbers.
static std::deque<uint32_t> Drain(Mdp3::FeedArbitrator<ScriptedReceiver>& arbitrator)
{
	std::deque<uint32_t> delivered;
	uint8_t buffer[64];
	for (;;)
	{
		const ssize_t n = arbitrator.Recv(std::span<uint8_t>(buffer, sizeof(buffer)));
		if (n <= 0)
			return delivered;
		uint32_t sequenceNumber;
		std::memcpy(&sequenceNumber, buffer, sizeof(sequenceNumber));
		delivered.push_back(sequenceNumber);
	}
}

int main()
{
	// Step 1: Both sides carry the same packets; each is delivered once.
	std::cout << "Twin feeds:\n";
	Mdp3::FeedArbitrator<ScriptedReceiver> arbitrator;
	arbitrator.HasB = true;
	for (uint32_t number = 500; number <= 502; ++number)
	{
		arbitrator.A.Queued.push_back({number, 1000 + number});
		arbitrator.B.Queued.push_back({number, 1000 + number});
	}
	std::deque<uint32_t> delivered = Drain(arbitrator);
	CheckEqual("delivered", static_cast<int64_t>(delivered.size()), 3);
	CheckEqual("last delivered", delivered.back(), 502);
	CheckEqual("twins dropped", static_cast<int64_t>(arbitrator.Duplicates), 3);

	// Step 2: The channel numbers from 1 again, sent later — a quiet channel, far below a million: delivered, not dropped as old.
	std::cout << "Numbering restarts:\n";
	arbitrator.A.Queued.push_back({1, 900'000});
	arbitrator.A.Queued.push_back({2, 900'001});
	arbitrator.B.Queued.push_back({1, 900'000});
	delivered = Drain(arbitrator);
	CheckEqual("delivered after the restart", static_cast<int64_t>(delivered.size()), 2);
	CheckEqual("first of the new numbering", delivered.front(), 1);
	CheckEqual("its twin dropped", static_cast<int64_t>(arbitrator.Duplicates), 4);

	// Step 3: A straggler from before the restart (lower send time) and a twin of the new numbering are copies.
	std::cout << "Copies after the restart:\n";
	arbitrator.B.Queued.push_back({2, 900'001});   // twin of the new 2
	delivered = Drain(arbitrator);
	CheckEqual("twin of the new numbering dropped", static_cast<int64_t>(delivered.size()), 0);
	arbitrator.A.Queued.push_back({3, 900'002});
	delivered = Drain(arbitrator);
	CheckEqual("the stream continues", delivered.back(), 3);

	// Step 4: A busy channel restarting from a high number: same rule.
	std::cout << "Busy channel restarts:\n";
	Mdp3::FeedArbitrator<ScriptedReceiver> busy;
	busy.A.Queued.push_back({183'686'387, 5'000});
	busy.A.Queued.push_back({1, 6'000});
	delivered = Drain(busy);
	CheckEqual("both delivered", static_cast<int64_t>(delivered.size()), 2);

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
