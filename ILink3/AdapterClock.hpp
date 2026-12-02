#pragma once

// The hardware clock of a network port, held against the system clock, and the port lookups the
// kernel-bypass transports share. Under kernel bypass the adapter stamps every packet in and out
// with its own clock, and those stamps are published as arrival times, so a clock nobody disciplines
// to PTP would put hours-old times on live data. The server asks here before it starts: the port's
// clock must be readable and within the allowed skew, or the server refuses to start — loudly,
// naming the port and the skew.
//
// The clock is found through the port's timestamping information (the same query ethtool -T makes),
// which names the PTP hardware clock device shared by every port of the card. A port is named
// either by an address it holds (the market-data interfaces in the settings) or by the address it
// routes to (an order gateway: the port the kernel would send over, primary and secondary alike).

#include <linux/ethtool.h>
#include <linux/ptp_clock.h>
#include <linux/sockios.h>
#include <arpa/inet.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <netinet/in.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>

namespace ILink3
{

class AdapterClock
{
public:
	static constexpr int64_t MaxSkewNanos = 1'000'000;   // one millisecond: a disciplined adapter is within tens of nanoseconds

	// The port holding an address.
	static std::string InterfaceByAddress(const std::string& ip)
	{
		in_addr address{};
		if (::inet_pton(AF_INET, ip.c_str(), &address) != 1)
			throw std::runtime_error("AdapterClock: bad address " + ip);
		const std::string name = InterfaceHolding(address);
		if (name.empty())
			throw std::runtime_error("AdapterClock: no interface holds " + ip);
		return name;
	}

	// The port the kernel would send to an address over: a datagram socket connected to it (nothing is sent) names the source address, and the interface list names its port.
	static std::string InterfaceRouting(const std::string& ip, uint16_t port)
	{
		sockaddr_in destination{};
		destination.sin_family = AF_INET;
		destination.sin_port = htons(port);
		if (::inet_pton(AF_INET, ip.c_str(), &destination.sin_addr) != 1)
			throw std::runtime_error("AdapterClock: bad address " + ip);
		const int probe = ::socket(AF_INET, SOCK_DGRAM, 0);
		if (probe < 0)
			throw std::runtime_error(std::string("AdapterClock: socket failed: ") + std::strerror(errno));
		sockaddr_in source{};
		socklen_t sourceLength = sizeof(source);
		const bool routed = ::connect(probe, reinterpret_cast<const sockaddr*>(&destination), sizeof(destination)) == 0 && ::getsockname(probe, reinterpret_cast<sockaddr*>(&source), &sourceLength) == 0;
		const int error = errno;
		::close(probe);
		if (!routed)
			throw std::runtime_error("AdapterClock: no route to " + ip + ": " + std::strerror(error));
		const std::string name = InterfaceHolding(source.sin_addr);
		if (name.empty())
			throw std::runtime_error("AdapterClock: no interface holds the source address the route to " + ip + " gives");
		return name;
	}

	// The adapter clock's offset from the system clock, in nanoseconds (adapter minus system); throws when the port has no readable hardware clock.
	static int64_t SkewNanos(const std::string& interfaceName)
	{
		// Step 1: The port names its hardware clock.
		ethtool_ts_info info{};
		info.cmd = ETHTOOL_GET_TS_INFO;
		ifreq request{};
		std::strncpy(request.ifr_name, interfaceName.c_str(), IFNAMSIZ - 1);
		request.ifr_data = reinterpret_cast<char*>(&info);
		const int probe = ::socket(AF_INET, SOCK_DGRAM, 0);
		if (probe < 0)
			throw std::runtime_error(std::string("AdapterClock: socket failed: ") + std::strerror(errno));
		const bool queried = ::ioctl(probe, SIOCETHTOOL, &request) == 0;
		const int queryError = errno;
		::close(probe);
		if (!queried)
			throw std::runtime_error("AdapterClock: " + interfaceName + " gave no timestamping information: " + std::strerror(queryError));
		if (info.phc_index < 0)
			throw std::runtime_error("AdapterClock: " + interfaceName + " has no hardware clock");

		// Step 2: Read it beside the system clock, inside the kernel: system, adapter, system, ten times back to back with nothing scheduled between, and the tightest triple is the measurement. A read of the adapter goes through its firmware and can stall; a triple wider than the allowed skew cannot tell skew from stall, so only a tight one counts.
		const std::string device = "/dev/ptp" + std::to_string(info.phc_index);
		const int clock = ::open(device.c_str(), O_RDONLY);
		if (clock < 0)
			throw std::runtime_error("AdapterClock: cannot open " + device + " for " + interfaceName + ": " + std::strerror(errno) + (errno == EACCES ? "  (make it readable: a udev rule KERNEL==\"ptp*\", MODE=\"0444\")" : ""));
		ptp_sys_offset offsets{};
		offsets.n_samples = 10;
		const bool read = ::ioctl(clock, PTP_SYS_OFFSET, &offsets) == 0;
		const int readError = errno;
		::close(clock);
		if (!read)
			throw std::runtime_error("AdapterClock: cannot read " + device + " for " + interfaceName + ": " + std::strerror(readError));
		int64_t skew = 0;
		int64_t spread = INT64_MAX;
		for (unsigned sample = 0; sample < offsets.n_samples; ++sample)
		{
			const ptp_clock_time& before = offsets.ts[2 * sample];
			const ptp_clock_time& adapter = offsets.ts[2 * sample + 1];
			const ptp_clock_time& after = offsets.ts[2 * sample + 2];
			const int64_t beforeNanos = static_cast<int64_t>(before.sec) * 1'000'000'000LL + before.nsec, afterNanos = static_cast<int64_t>(after.sec) * 1'000'000'000LL + after.nsec;
			const int64_t adapterNanos = static_cast<int64_t>(adapter.sec) * 1'000'000'000LL + adapter.nsec;
			if (afterNanos - beforeNanos < spread)
			{
				spread = afterNanos - beforeNanos;
				skew = adapterNanos - (beforeNanos + afterNanos) / 2;
			}
		}
		if (spread > MaxSkewNanos)
			throw std::runtime_error("AdapterClock: " + interfaceName + "'s hardware clock could not be read steadily (every read took over " + std::to_string(spread / 1000) + " us); its skew cannot be judged");
		return skew;
	}

	// Refuse a port whose clock is not within the allowed skew of the system clock; the message names the port, the skew and what disciplines it.
	static void RequireSynchronized(const std::string& interfaceName)
	{
		const int64_t skew = SkewNanos(interfaceName);
		if (skew > MaxSkewNanos || skew < -MaxSkewNanos)
			throw std::runtime_error("AdapterClock: " + interfaceName + "'s hardware clock is " + std::to_string(skew / 1'000'000) + " ms off the system clock (allowed " + std::to_string(MaxSkewNanos / 1'000'000)
				+ " ms); kernel bypass would publish wrong arrival times. Is phc2sys disciplining the adapter clock?");
	}

private:
	// The name of the interface holding an address, or empty.
	static std::string InterfaceHolding(in_addr address)
	{
		ifaddrs* interfaces = nullptr;
		if (::getifaddrs(&interfaces) != 0)
			throw std::runtime_error(std::string("AdapterClock: getifaddrs failed: ") + std::strerror(errno));
		std::string name;
		for (const ifaddrs* entry = interfaces; entry != nullptr; entry = entry->ifa_next)
			if (entry->ifa_addr != nullptr && entry->ifa_addr->sa_family == AF_INET && reinterpret_cast<const sockaddr_in*>(entry->ifa_addr)->sin_addr.s_addr == address.s_addr)
				name = entry->ifa_name;
		::freeifaddrs(interfaces);
		return name;
	}
};

} // namespace ILink3
