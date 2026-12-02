#pragma once

// Minimal multicast receiver for one market-data feed. It joins a multicast group on a chosen
// network interface and hands back one datagram per read. Like the order-entry connection,
// this is the plain operating-system version used for bring-up and the certification
// environments; the production path (kernel-bypass receive on the Solarflare) comes later
// behind the same Recv surface.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <span>
#include <stdexcept>
#include <string>

#include "Timestamp.hpp"

namespace Mdp3
{

// Owns one joined multicast subscription and closes it automatically when destroyed. One
// receiver per feed: the A and B sides of a channel are two receivers.
class UdpReceiver
{
	int _fd = -1;   // operating-system handle; -1 means not joined

public:
	// A kernel socket carries no adapter stamp: stays zero, and the owner stamps arrivals with its own clock (the kernel-bypass receiver fills it).
	Tools::Timestamp LastNicTimestamp;

	UdpReceiver() = default;

	~UdpReceiver()
	{
		Close();
	}

	UdpReceiver(const UdpReceiver&) = delete;
	UdpReceiver& operator=(const UdpReceiver&) = delete;
	UdpReceiver(UdpReceiver&& other) noexcept : _fd(other._fd) { other._fd = -1; }

	bool IsOpen() const { return _fd >= 0; }

	// Join `groupIp:port` on the interface that owns `interfaceIp`; throws on any failure.
	void Join(const std::string& groupIp, uint16_t port, const std::string& interfaceIp)
	{
		// Step 1: Drop any subscription already held.
		Close();

		// Step 2: Create the datagram socket.
		_fd = ::socket(AF_INET, SOCK_DGRAM, 0);
		if (_fd < 0)
			throw std::runtime_error(std::string("UdpReceiver: socket() failed: ") + std::strerror(errno));

		// Step 3: Allow other consumers or a capture tool to share the same group and port.
		int one = 1;
		::setsockopt(_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

		// Ask for a deep receive buffer: a fast-market burst must queue in the kernel while the owner
		// thread works, and an overrun here is a feed gap — every book on the channel goes back to its
		// snapshot. The kernel grants at most net.core.rmem_max; say so when it gives less.
		int receiveBufferBytes = 16 * 1024 * 1024;
		::setsockopt(_fd, SOL_SOCKET, SO_RCVBUF, &receiveBufferBytes, sizeof(receiveBufferBytes));
		socklen_t granted = sizeof(receiveBufferBytes);
		if (::getsockopt(_fd, SOL_SOCKET, SO_RCVBUF, &receiveBufferBytes, &granted) == 0 && receiveBufferBytes < 16 * 1024 * 1024)
			std::cout << "UdpReceiver: kernel granted a " << receiveBufferBytes << "-byte receive buffer; raise net.core.rmem_max for burst headroom.\n";

		// Step 4: Never block. A receive returns whatever has already arrived and hands control straight
		// back, so the thread driving this feed stays free to serve the others it owns and to apply the
		// order-lifecycle commands queued for it. A blocking receive would hold all of that hostage to
		// one quiet feed for the length of its timeout.
		const int flags = ::fcntl(_fd, F_GETFL, 0);
		if (flags < 0 || ::fcntl(_fd, F_SETFL, flags | O_NONBLOCK) != 0)
		{
			Close();
			throw std::runtime_error(std::string("UdpReceiver: could not make the socket non-blocking: ") + std::strerror(errno));
		}

		// Step 5: Bind to the group address and port so this socket sees only this group's datagrams.
		sockaddr_in bindAddress{};
		bindAddress.sin_family = AF_INET;
		bindAddress.sin_port = htons(port);
		if (::inet_pton(AF_INET, groupIp.c_str(), &bindAddress.sin_addr) != 1)
		{
			Close();
			throw std::runtime_error("UdpReceiver: bad group address " + groupIp);
		}
		if (::bind(_fd, reinterpret_cast<sockaddr*>(&bindAddress), sizeof(bindAddress)) != 0)
		{
			std::string reason = std::strerror(errno);
			Close();
			throw std::runtime_error("UdpReceiver: bind(" + groupIp + ":" + std::to_string(port) + ") failed: " + reason);
		}

		// Step 6: Join the group on the requested interface, so the network forwards us the feed.
		ip_mreq membership{};
		membership.imr_multiaddr = bindAddress.sin_addr;
		if (::inet_pton(AF_INET, interfaceIp.c_str(), &membership.imr_interface) != 1)
		{
			Close();
			throw std::runtime_error("UdpReceiver: bad interface address " + interfaceIp);
		}
		if (::setsockopt(_fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &membership, sizeof(membership)) != 0)
		{
			std::string reason = std::strerror(errno);
			Close();
			throw std::runtime_error("UdpReceiver: join(" + groupIp + " on " + interfaceIp + ") failed: " + reason);
		}
	}

	// Read one datagram: its byte count, or -1 if the receive time limit passed; throws on a real error.
	ssize_t Recv(std::span<uint8_t> buffer)
	{
		// Step 1: One receive — a datagram arrives whole or not at all.
		ssize_t n = ::recv(_fd, buffer.data(), buffer.size(), 0);

		// Step 2: Nothing waiting becomes a soft -1 so the caller can poll on.
		if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
			return -1;

		// Step 3: Any other failure is real.
		if (n < 0)
			throw std::runtime_error(std::string("UdpReceiver: recv() failed: ") + std::strerror(errno));
		return n;
	}

	// Leave the group and close; safe to call more than once.
	void Close()
	{
		if (_fd >= 0)
		{
			::close(_fd);
			_fd = -1;
		}
	}
};

} // namespace Mdp3
