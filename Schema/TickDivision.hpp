#pragma once

// Exact division of a tick-aligned price mantissa by a fixed tick step, without a hardware
// integer divide. Every book, order, and trade price CME publishes is a whole number of
// ticks, so the mantissa is always an exact multiple of the step — and exact division by an
// invariant divisor is a shift plus a single multiply (Granlund & Montgomery, "Division by
// Invariant Integers using Multiplication"): factor the step into 2^k times an odd part, then
//   ticks = (mantissa >> k) * oddInverse   (mod 2^64),
// where oddInverse is the modular inverse of the odd part. This is bit-exact across the whole
// signed 64-bit range (negative spread prices included), several times faster than a divide,
// and — unlike multiplying by a floating reciprocal — never loses precision on a large
// mantissa (a double cannot hold an integer above 2^53). It assumes the price is tick-aligned;
// a price that is not would give a meaningless result, so it is used only where CME guarantees
// alignment (book levels, order/report prices, trades — never off-tick statistics entries).

#include <cmath>
#include <cstdint>

namespace Schema
{

class TickDivision
{
	int32_t _shift = 0;         // the step's power-of-two factor (its trailing zero bits)
	uint64_t _oddInverse = 1;   // modular inverse (mod 2^64) of the step's odd part
	int64_t _step = 0;          // the tick step itself; 0 until set

	// The inverse of an odd number modulo 2^64, by the Newton–Hensel iteration: the seed is
	// correct to five bits and each step doubles the correct bits, so five steps cover all 64.
	static constexpr uint64_t ModularInverse(uint64_t odd)
	{
		uint64_t x = (3ULL * odd) ^ 2ULL;
		x *= 2 - odd * x;
		x *= 2 - odd * x;
		x *= 2 - odd * x;
		x *= 2 - odd * x;
		x *= 2 - odd * x;
		return x;
	}

public:
	TickDivision() = default;
	explicit TickDivision(int64_t step) { Set(step); }

	// Build the division for one instrument from its display tick and factor: one server tick is
	// tickSize display units = tickSize/displayFactor raw Globex units, times a billion for the
	// nine-decimal mantissa the wire carries.
	static TickDivision FromDisplayTick(double tickSize, double displayFactor)
	{
		return TickDivision(static_cast<int64_t>(std::llround(tickSize / displayFactor)) * 1'000'000'000LL);
	}

	// Set the tick step (a nonzero PRICE9 mantissa per one tick) and precompute the divide.
	void Set(int64_t step)
	{
		_step = step;
		if (step == 0)
			return;
		_shift = __builtin_ctzll(static_cast<uint64_t>(step));
		_oddInverse = ModularInverse(static_cast<uint64_t>(step) >> _shift);
	}

	// The tick count of a tick-aligned price mantissa — exact, no divide. Zero when the step
	// is unset, matching a divide-by-zero guard.
	int64_t ToTicks(int64_t priceMantissa) const
	{
		if (_step == 0)
			return 0;
		return static_cast<int64_t>(static_cast<uint64_t>(priceMantissa >> _shift) * _oddInverse);
	}

	// The tick-aligned price mantissa of a tick count — the exact reverse of ToTicks, a single
	// multiply. Zero when the step is unset.
	int64_t ToPriceMantissa(int32_t ticks) const { return static_cast<int64_t>(ticks) * _step; }
};

} // namespace Schema
