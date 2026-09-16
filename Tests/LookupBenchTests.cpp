// Microbenchmark for BookBuilder's SecurityID -> subscription-slot gate, the check every entry of
// every packet passes through. Five shapes are timed against the real workload: the ids of one
// CME channel (from the secdef) queried at random, with the handful a strategy subscribes drawn
// from them, so the hit rate and the branch behaviour match the live feed rather than a tight
// loop that trains the predictor. Reports nanoseconds per lookup, best of several rounds.
//
//   LookupBench <secdef.dat> [channel=318] [subscribed=6]

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

// Shape A: today's BookBuilder — a sorted vector of slot numbers, each comparison chasing into the instrument record.
struct BinaryIndirect
{
	struct Instrument { int32_t SecurityID; int32_t InstrumentId; uint8_t Rest[24]; };
	std::vector<Instrument> Instruments;
	std::vector<int32_t> BySecurityId;
	void Add(int32_t id) { Instruments.push_back({id, static_cast<int32_t>(Instruments.size()), {}}); BySecurityId.push_back(static_cast<int32_t>(Instruments.size()) - 1); std::sort(BySecurityId.begin(), BySecurityId.end(), [this](int32_t a, int32_t b) { return Instruments[a].SecurityID < Instruments[b].SecurityID; }); }
	int32_t Get(int32_t id) const
	{
		int32_t low = 0, high = static_cast<int32_t>(BySecurityId.size()) - 1;
		while (low <= high)
		{
			const int32_t middle = (low + high) / 2;
			const int32_t slot = BySecurityId[static_cast<size_t>(middle)];
			const int32_t at = Instruments[static_cast<size_t>(slot)].SecurityID;
			if (at == id) return slot;
			if (at < id) low = middle + 1; else high = middle - 1;
		}
		return -1;
	}
};

// Shape B: the same bisection over a contiguous array of the ids themselves (one cache line for up to 16), no chase.
struct BinaryContiguous
{
	std::vector<int32_t> Ids, Slots;
	void Add(int32_t id) { const auto at = std::lower_bound(Ids.begin(), Ids.end(), id) - Ids.begin(); Ids.insert(Ids.begin() + at, id); Slots.insert(Slots.begin() + at, static_cast<int32_t>(Slots.size())); }
	int32_t Get(int32_t id) const
	{
		int32_t low = 0, high = static_cast<int32_t>(Ids.size()) - 1;
		while (low <= high)
		{
			const int32_t middle = (low + high) / 2;
			const int32_t at = Ids[static_cast<size_t>(middle)];
			if (at == id) return Slots[static_cast<size_t>(middle)];
			if (at < id) low = middle + 1; else high = middle - 1;
		}
		return -1;
	}
};

// Shape C: branchless linear compare over a fixed 32-wide array; every lane is tested, the result is selected, nothing to mispredict.
struct LinearBranchless
{
	static constexpr int32_t Capacity = 32;
	alignas(64) int32_t Ids[Capacity];
	int32_t Slots[Capacity];
	int32_t Count = 0;
	LinearBranchless() { std::fill(Ids, Ids + Capacity, INT32_MIN); std::fill(Slots, Slots + Capacity, -1); }
	void Add(int32_t id) { if (Count == Capacity) throw std::runtime_error("LinearBranchless: full"); Ids[Count] = id; Slots[Count] = Count; ++Count; }
	int32_t Get(int32_t id) const
	{
		int32_t result = -1;
		for (int32_t i = 0; i < Capacity; ++i)
			result = (Ids[i] == id) ? Slots[i] : result;
		return result;
	}
};

// Shape D: open-addressed hash, power-of-two table, multiplicative hash, linear probe; one load on the common miss.
struct OpenHash
{
	static constexpr uint32_t Bits = 6, Size = 1u << Bits;   // 64 buckets for up to ~32 subscriptions
	alignas(64) int32_t Keys[Size];
	int32_t Slots[Size];
	int32_t Count = 0;
	OpenHash() { std::fill(Keys, Keys + Size, INT32_MIN); }
	static uint32_t Hash(int32_t id) { return (static_cast<uint32_t>(id) * 0x9E3779B1u) >> (32 - Bits); }
	void Add(int32_t id) { uint32_t b = Hash(id); while (Keys[b] != INT32_MIN) b = (b + 1) & (Size - 1); Keys[b] = id; Slots[b] = Count++; }
	int32_t Get(int32_t id) const
	{
		uint32_t b = Hash(id);
		while (true)
		{
			const int32_t key = Keys[b];
			if (key == id) return Slots[b];
			if (key == INT32_MIN) return -1;
			b = (b + 1) & (Size - 1);
		}
	}
};

// Shape E: a 1024-bit prefilter on the id's low bits rejects almost every miss with one load and one test; survivors take the branchless linear.
struct BitmapPrefilter
{
	alignas(64) uint64_t Bits[16] = {};
	LinearBranchless Exact;
	void Add(int32_t id) { Bits[(static_cast<uint32_t>(id) >> 6) & 15] |= 1ull << (id & 63); Exact.Add(id); }
	int32_t Get(int32_t id) const
	{
		if (!(Bits[(static_cast<uint32_t>(id) >> 6) & 15] & (1ull << (id & 63))))
			return -1;
		return Exact.Get(id);
	}
};

// Every SecurityID (tag 48) the secdef lists on one channel (tag 1180).
static std::vector<int32_t> ChannelIds(const std::string& path, int channel)
{
	std::vector<int32_t> ids;
	std::ifstream in(path);
	const std::string channelTag = "\x01" "1180=" + std::to_string(channel) + "\x01";
	for (std::string line; std::getline(in, line);)
	{
		if (line.find(channelTag) == std::string::npos) continue;
		const size_t at = line.find("\x01" "48=");
		if (at != std::string::npos) ids.push_back(std::atoi(line.c_str() + at + 4));
	}
	return ids;
}

template <typename Lookup>
static double Measure(const Lookup& lookup, const std::vector<int32_t>& queries, int64_t& sink)
{
	double best = 1e9;
	for (int round = 0; round < 7; ++round)
	{
		int64_t hits = 0;
		const auto start = std::chrono::steady_clock::now();
		for (const int32_t id : queries)
			hits += lookup.Get(id) >= 0;
		const auto end = std::chrono::steady_clock::now();
		sink += hits;
		best = std::min(best, std::chrono::duration<double, std::nano>(end - start).count() / static_cast<double>(queries.size()));
	}
	return best;
}

int main(int argc, char** argv)
{
	if (argc < 2) { std::fprintf(stderr, "usage: LookupBench <secdef.dat> [channel=318] [subscribed=6]\n"); return 2; }
	const int channel = argc > 2 ? std::atoi(argv[2]) : 318;
	const int subscribed = argc > 3 ? std::atoi(argv[3]) : 6;
	const std::vector<int32_t> ids = ChannelIds(argv[1], channel);
	if (static_cast<int>(ids.size()) < subscribed) { std::fprintf(stderr, "channel %d has only %zu instruments\n", channel, ids.size()); return 1; }

	// Step 1: The subscription set is a random draw from the channel; the query stream is the channel's entries at random, so hits arrive at the live ratio.
	std::mt19937 rng(42);
	std::vector<int32_t> pool = ids;
	std::shuffle(pool.begin(), pool.end(), rng);
	std::vector<int32_t> queries(4'000'000);
	std::uniform_int_distribution<size_t> pick(0, ids.size() - 1);
	for (int32_t& q : queries) q = ids[pick(rng)];

	BinaryIndirect a; BinaryContiguous b; LinearBranchless c; OpenHash d; BitmapPrefilter e;
	for (int i = 0; i < subscribed; ++i) { a.Add(pool[i]); b.Add(pool[i]); c.Add(pool[i]); d.Add(pool[i]); e.Add(pool[i]); }

	// Step 2: Every shape sees the identical stream; a baseline pass prices the loop itself.
	int64_t sink = 0;
	double baseline = 1e9;
	for (int round = 0; round < 7; ++round)
	{
		int64_t acc = 0;
		const auto start = std::chrono::steady_clock::now();
		for (const int32_t id : queries) acc += id & 1;
		const auto end = std::chrono::steady_clock::now();
		sink += acc;
		baseline = std::min(baseline, std::chrono::duration<double, std::nano>(end - start).count() / static_cast<double>(queries.size()));
	}
	std::printf("channel %d: %zu instruments, %d subscribed (hit rate %.2f%%), %zu random lookups per round, best of 7\n\n", channel, ids.size(), subscribed, 100.0 * subscribed / static_cast<double>(ids.size()), queries.size());
	std::printf("  %-34s %8.2f ns  (stream read + loop, subtract from the rest)\n", "baseline (no lookup)", baseline);
	std::printf("  %-34s %8.2f ns\n", "A  binary search, indirect (today)", Measure(a, queries, sink));
	std::printf("  %-34s %8.2f ns\n", "B  binary search, contiguous ids", Measure(b, queries, sink));
	std::printf("  %-34s %8.2f ns\n", "C  branchless linear, 32-wide", Measure(c, queries, sink));
	std::printf("  %-34s %8.2f ns\n", "D  open-addressed hash, 64 buckets", Measure(d, queries, sink));
	std::printf("  %-34s %8.2f ns\n", "E  bitmap prefilter + branchless", Measure(e, queries, sink));
	std::printf("\n(sink %lld)\n", static_cast<long long>(sink));
	return 0;
}
