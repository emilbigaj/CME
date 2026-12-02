#pragma once

// Exact division of a tick-aligned price mantissa by a fixed tick step, without a hardware
// integer divide. Every book, order, and trade price CME publishes is a whole number of ticks,
// so the mantissa is an exact multiple of the step, and exact division by an invariant divisor
// is a shift plus one multiply (Granlund & Montgomery, "Division by Invariant Integers using
// Multiplication"): factor the step into 2^k times an odd part, then
//   ticks = (mantissa >> k) * oddInverse   (mod 2^64),
// where oddInverse is the modular inverse of the odd part.
//
// Bit-exact across the signed 64-bit range (negative spread prices included) and — unlike a
// floating reciprocal — never loses precision on a large mantissa. Valid only on tick-aligned
// prices, so used only where CME guarantees alignment (never off-tick statistics entries).

#include <cmath>
#include <cstdint>

namespace Schema
{

class TickDivision
{
	int32_t _shift = 0;         // the step's power-of-two factor (its trailing zero bits)
	uint64_t _oddInverse = 1;   // modular inverse (mod 2^64) of the step's odd part
	int64_t _step = 0;          // the tick step itself; 0 until set

	// The inverse of an odd number modulo 2^64 by Newton–Hensel: the seed is good to five bits and each of the five steps doubles the correct bits.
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

	// Build the division from an instrument's display tick and factor: one tick is tickSize/displayFactor Globex units, scaled to the nine-decimal wire mantissa before rounding — the unit can be fractional (FX futures tick in half units: 6E is 0.5 x 0.0001).
	static TickDivision FromDisplayTick(double tickSize, double displayFactor)
	{
		return TickDivision(std::llround(tickSize / displayFactor * 1'000'000'000.0));
	}

	// Set the tick step (a nonzero nine-decimal mantissa per tick) and precompute the divide.
	void Set(int64_t step)
	{
		_step = step;
		if (step == 0)
			return;
		_shift = __builtin_ctzll(static_cast<uint64_t>(step));
		_oddInverse = ModularInverse(static_cast<uint64_t>(step) >> _shift);
	}

	// The tick count of a tick-aligned price mantissa — exact, no divide; zero when the step is unset.
	int64_t ToTicks(int64_t priceMantissa) const
	{
		if (_step == 0)
			return 0;
		return static_cast<int64_t>(static_cast<uint64_t>(priceMantissa >> _shift) * _oddInverse);
	}

	// The tick-aligned price mantissa of a tick count — the exact reverse of ToTicks, a single multiply.
	int64_t ToPriceMantissa(int32_t ticks) const { return static_cast<int64_t>(ticks) * _step; }
};

} // namespace Schema
