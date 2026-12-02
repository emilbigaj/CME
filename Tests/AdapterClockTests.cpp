// The startup clock check the trading server makes before kernel bypass, run by hand: for each
// port named, the hardware clock's offset from the system clock, and whether the server would
// accept it. A port whose clock cannot be read fails the same way the server would.
//
//   AdapterClock <interface> [interface...]

#include "AdapterClock.hpp"

#include <exception>
#include <iostream>

int main(int argc, char** argv)
{
	if (argc < 2)
	{
		std::cerr << "usage: AdapterClock <interface> [interface...]\n";
		return 2;
	}
	int failures = 0;
	for (int i = 1; i < argc; ++i)
	{
		try
		{
			const int64_t skew = ILink3::AdapterClock::SkewNanos(argv[i]);
			const bool accepted = skew <= ILink3::AdapterClock::MaxSkewNanos && skew >= -ILink3::AdapterClock::MaxSkewNanos;
			std::cout << argv[i] << ": hardware clock " << skew << " ns from the system clock: " << (accepted ? "accepted" : "REFUSED") << "\n";
			if (!accepted)
				++failures;
		}
		catch (const std::exception& error)
		{
			std::cout << argv[i] << ": REFUSED: " << error.what() << "\n";
			++failures;
		}
	}
	return failures == 0 ? 0 : 1;
}
