#pragma once

// Minimal blocking network client for one long-lived iLink 3 session. It uses ordinary
// operating-system socket calls: run under Solarflare's `onload` and the same code becomes
// kernel-bypass accelerated unchanged (the onload-first stage of the transport plan); the
// faster cut-through send path comes later, behind this same Send / Recv surface.

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <span>
#include <stdexcept>
#include <string>

#include "Timestamp.hpp"

namespace ILink3
{

// Owns a single open connection and closes it automatically when destroyed. Move-only (two
// owners of one connection would be a bug); a move hands the connection over and empties the
// source. Framing the byte stream into messages is the caller's job.
class TcpConnection
{
	int _fd = -1;   // operating-system handle; -1 means none

public:
	// A kernel socket carries no adapter stamp: stays zero, and the gateway stamps arrivals with its own clock (the kernel-bypass connection fills it).
	Tools::Timestamp LastNicTimestamp;

	// A kernel socket reports no adapter transmit stamps either: nothing waits for one, and the poll is empty.
	static constexpr bool StampsTransmits = false;
	uint32_t SentBytes() const { return 0; }
	template <typename OnStamp>
	void PollTransmitStamps(OnStamp&&) {}

	TcpConnection() = default;

	// Release the connection when this object goes away.
	~TcpConnection()
	{
		Close();
	}

	TcpConnection(const TcpConnection&) = delete;
	TcpConnection& operator=(const TcpConnection&) = delete;

	// Move: take over the other object's connection and leave it empty.
	TcpConnection(TcpConnection&& other) noexcept : _fd(other._fd) { other._fd = -1; }

	// True while a connection is open.
	bool IsOpen() const { return _fd >= 0; }

	// Open a blocking connection to the numeric address and port; throws on failure. The handshake is bounded by connectTimeoutMs so a dead gateway fails fast, not on the operating system's long default.
	void Connect(const std::string& ip, uint16_t port, int recvTimeoutSeconds = 10, int connectTimeoutMs = 2000)
	{
		// Step 1: Drop any connection already held so this object owns at most one.
		Close();

		// Step 2: Create a blocking stream socket.
		_fd = ::socket(AF_INET, SOCK_STREAM, 0);
		if (_fd < 0)
			throw std::runtime_error(std::string("TcpConnection: socket() failed: ") + std::strerror(errno));

		// Step 3: Turn off the delay that batches tiny sends, so a small order message goes out immediately.
		int one = 1;
		::setsockopt(_fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

		// Step 4: Time-limit blocking receives and sends so they give up instead of hanging forever (does not bound the connect below).
		timeval timeout{};
		timeout.tv_sec = recvTimeoutSeconds;
		::setsockopt(_fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
		::setsockopt(_fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

		// Step 5: Build the destination address from the numeric text (no name lookup).
		sockaddr_in address{};
		address.sin_family = AF_INET;
		address.sin_port = htons(port);
		if (::inet_pton(AF_INET, ip.c_str(), &address.sin_addr) != 1)
		{
			Close();
			throw std::runtime_error("TcpConnection: bad address " + ip);
		}

		// Step 6: Handshake within the time limit — start non-blocking, wait with a bounded poll, read the outcome, restore blocking mode.
		const int flags = ::fcntl(_fd, F_GETFL, 0);
		::fcntl(_fd, F_SETFL, flags | O_NONBLOCK);
		if (::connect(_fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0)
		{
			if (errno != EINPROGRESS)
			{
				std::string reason = std::strerror(errno);
				Close();
				throw std::runtime_error("TcpConnection: connect(" + ip + ":" + std::to_string(port) + ") failed: " + reason);
			}
			pollfd waiter{_fd, POLLOUT, 0};
			if (::poll(&waiter, 1, connectTimeoutMs) != 1)
			{
				Close();
				throw std::runtime_error("TcpConnection: connect(" + ip + ":" + std::to_string(port) + ") timed out");
			}
			int error = 0;
			socklen_t length = sizeof(error);
			::getsockopt(_fd, SOL_SOCKET, SO_ERROR, &error, &length);
			if (error != 0)
			{
				Close();
				throw std::runtime_error("TcpConnection: connect(" + ip + ":" + std::to_string(port) + ") failed: " + std::strerror(error));
			}
		}
		::fcntl(_fd, F_SETFL, flags);
	}

	// Hand the connection to a serving loop: from here Recv takes what has arrived and returns at once. The
	// generous time limit Connect set is for the logon reply, which is worth waiting for; once orders are
	// flowing the thread that polls this connection also drains order targets, and must never wait on either.
	void SetNonBlocking()
	{
		const int flags = ::fcntl(_fd, F_GETFL, 0);
		if (flags < 0 || ::fcntl(_fd, F_SETFL, flags | O_NONBLOCK) != 0)
			throw std::runtime_error(std::string("TcpConnection: cannot set non-blocking: ") + std::strerror(errno));
	}

	// Send the whole buffer, looping until every byte is accepted; throws on error or timeout.
	void SendAll(std::span<const uint8_t> data)
	{
		// Step 1: Keep sending until nothing is left.
		size_t sent = 0;
		while (sent < data.size())
		{
			// Step 2: Send the remaining slice; the no-signal flag makes a dead connection report an error instead of killing the process.
			ssize_t n = ::send(_fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);

			// Step 3: On failure retry if merely interrupted, or if the send queue is momentarily full — non-blocking means we spin the last few bytes out rather than sleep on them. Anything else throws: a half-written message means the caller must tear the session down.
			if (n <= 0)
			{
				if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
					continue;
				throw std::runtime_error(std::string("TcpConnection: send() failed: ") + std::strerror(errno));
			}

			// Step 4: Count the bytes accepted this time and continue.
			sent += static_cast<size_t>(n);
		}
	}

	// Read once: byte count, 0 if the peer closed, or -1 on timeout; throws on a real error. Reassembling bytes into whole messages is the caller's job.
	ssize_t Recv(std::span<uint8_t> buffer)
	{
		// Step 1: Read whatever is available, up to the buffer size.
		ssize_t n = ::recv(_fd, buffer.data(), buffer.size(), 0);

		// Step 2: A receive-timeout expiry becomes a soft -1 so the caller can poll again.
		if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
			return -1;

		// Step 3: Any other error is real — throw.
		if (n < 0)
			throw std::runtime_error(std::string("TcpConnection: recv() failed: ") + std::strerror(errno));

		// Step 4: n bytes read, or 0 meaning the peer closed the connection cleanly.
		return n;
	}

	// Close the connection if one is open; safe to call more than once.
	void Close()
	{
		// Step 1: Only act if something is open.
		if (_fd >= 0)
		{
			// Step 2: Close it and mark empty so a later Close() or the destructor is harmless.
			::close(_fd);
			_fd = -1;
		}
	}
};

} // namespace ILink3
