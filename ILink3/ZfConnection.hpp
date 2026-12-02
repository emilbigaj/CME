#pragma once

// Kernel-bypass network client for one long-lived iLink 3 session, on TCPDirect over a
// Solarflare port — the production transport for the tail-latency target. It presents the
// exact surface of TcpConnection, so the gateway template stamps out either one unchanged.
//
// One connection owns one TCPDirect stack, driven entirely by the single thread that owns the
// gateway (TCPDirect stacks are single-threaded by design). The Solarflare port is the one the
// kernel routes the gateway's address over — primary gateways over one port, secondary over the
// other — so this class needs no configuration of its own; the stack survives reconnects to the
// same port, only the connection is remade, and a failover to a gateway on the other port
// re-allocates it there. ZF_ATTR still sets any other attribute.

#include <zf/zf.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>   // the standard TCP_* state names zft_state() reports
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <span>
#include <stdexcept>
#include <string>

#include "AdapterClock.hpp"
#include "Timestamp.hpp"

namespace ILink3
{

class ZfConnection
{
	zf_attr* _attributes = nullptr;   // library attributes, read from ZF_ATTR at allocation
	zf_stack* _stack = nullptr;       // one stack per connection, kept across reconnects on the same port
	std::string _interface;           // the Solarflare port the stack is on
	zft* _zocket = nullptr;           // the live TCP connection; null means none
	int _recvTimeoutMs = 10'000;      // how long Recv drives the reactor before giving up
	uint32_t _sentBytes = 0;          // bytes accepted on this connection since it opened: the stream position the adapter's transmit reports count in, wrapping as they do
	static constexpr int64_t SendStallLimitMs = 2'000;   // how long a send may wait on backpressure before the connection is declared dead

	// A zero-copy receive: the message header with the packet vectors that must follow it in memory (the library's header declares them as a flexible array, so the room is laid out by hand).
	static constexpr int MaxPacketsPerRecv = 8;
	static constexpr int MaxTransmitReportsPerPoll = 8;   // transmit reports taken in one poll; the rest wait for the next
	struct Received
	{
		alignas(zft_msg) uint8_t Storage[sizeof(zft_msg) + static_cast<size_t>(MaxPacketsPerRecv) * sizeof(iovec)] = {};
		zft_msg& Message() { return *reinterpret_cast<zft_msg*>(Storage); }
		const iovec* Vectors() const { return reinterpret_cast<const iovec*>(Storage + offsetof(zft_msg, iov)); }
	};

public:
	// The adapter's arrival stamp of the last segment Recv returned (the one that completed whatever the caller frames from it); zero when the adapter did not stamp it.
	Tools::Timestamp LastNicTimestamp;

	// The adapter stamps every segment it transmits, reported back by stream position.
	static constexpr bool StampsTransmits = true;
	uint32_t SentBytes() const { return _sentBytes; }

	ZfConnection() = default;
	ZfConnection(const ZfConnection&) = delete;
	ZfConnection& operator=(const ZfConnection&) = delete;

	// Release the connection, then the stack and attributes, when this object goes away.
	~ZfConnection()
	{
		Close();
		if (_stack != nullptr)
			zf_stack_free(_stack);
		if (_attributes != nullptr)
			zf_attr_free(_attributes);
	}

	// True while a connection is open.
	bool IsOpen() const { return _zocket != nullptr; }

	// Open a connection to the numeric address and port; throws on any failure. The handshake is driven by hand, bounded by connectTimeoutMs.
	void Connect(const std::string& ip, uint16_t port, int recvTimeoutSeconds = 10, int connectTimeoutMs = 2000)
	{
		// Step 1: Drop any connection already held; the stack beneath it is kept, unless this gateway is reached over the other port.
		Close();
		_sentBytes = 0;
		_recvTimeoutMs = recvTimeoutSeconds * 1000;
		EnsureStack(ResolveInterface(ip, port));

		// Step 2: Build the destination address from the numeric text (no name lookup).
		sockaddr_in address{};
		address.sin_family = AF_INET;
		address.sin_port = htons(port);
		if (::inet_pton(AF_INET, ip.c_str(), &address.sin_addr) != 1)
			throw std::runtime_error("ZfConnection: bad address " + ip);

		// Step 3: Start the handshake — connect resolves the route and returns without waiting; the handle becomes the connection on success.
		zft_handle* handle = nullptr;
		int rc = zft_alloc(_stack, _attributes, &handle);
		if (rc != 0)
			throw std::runtime_error(std::string("ZfConnection: zft_alloc failed: ") + std::strerror(-rc));
		rc = zft_connect(handle, reinterpret_cast<sockaddr*>(&address), sizeof(address), &_zocket);
		if (rc != 0)
		{
			zft_handle_free(handle);
			throw std::runtime_error("ZfConnection: connect(" + ip + ":" + std::to_string(port) + ") failed: " + std::strerror(-rc));
		}

		// Step 4: Drive the stack until the handshake concludes, within the time limit.
		const Tools::Timestamp deadline = Tools::Timestamp::UtcNow() + Tools::Duration::FromMilliseconds(static_cast<int64_t>(connectTimeoutMs));
		while (zft_state(_zocket) == TCP_SYN_SENT)
		{
			zf_reactor_perform(_stack);
			if (Tools::Timestamp::UtcNow() >= deadline)
			{
				Close();
				throw std::runtime_error("ZfConnection: connect(" + ip + ":" + std::to_string(port) + ") timed out");
			}
		}
		if (zft_state(_zocket) != TCP_ESTABLISHED)
		{
			const int error = zft_error(_zocket);
			Close();
			throw std::runtime_error("ZfConnection: connect(" + ip + ":" + std::to_string(port) + ") failed: " + std::strerror(error));
		}
	}

	// Hand the connection to a serving loop: from here Recv drives the reactor once and returns what that pass yielded, never waiting.
	void SetNonBlocking() { _recvTimeoutMs = 0; }

	// Send the whole buffer; throws on error. A full send queue is drained by servicing the stack and retrying until the bytes are accepted.
	void SendAll(std::span<const uint8_t> data)
	{
		// Step 1: Keep sending until nothing is left.
		size_t sent = 0;
		Tools::Timestamp stalledSince;
		while (sent < data.size())
		{
			// Step 2: Queue the remaining slice on the wire (cut-through when available).
			const ssize_t n = zft_send_single(_zocket, data.data() + sent, data.size() - sent, 0);

			// Step 3: A full send queue, or no free packet buffer in a burst, is backpressure, not an error — service the stack (the exchange's acknowledgments free both) and try again. A stall that outlasts the limit means the exchange has stopped acknowledging: raised, so the connection is treated as dead rather than spinning forever.
			if (n < 0)
			{
				if (n == -EAGAIN || n == -ENOMEM)
				{
					if (stalledSince.NanosSinceEpoch == 0)
						stalledSince = Tools::Timestamp::UtcNow();
					else if (Tools::Timestamp::UtcNow() - stalledSince > Tools::Duration::FromMilliseconds(SendStallLimitMs))
						throw std::runtime_error("ZfConnection: send stalled for " + std::to_string(SendStallLimitMs) + " ms (" + std::strerror(static_cast<int>(-n)) + "); the exchange has stopped acknowledging");
					zf_reactor_perform(_stack);
					continue;
				}
				throw std::runtime_error(std::string("ZfConnection: send failed: ") + std::strerror(static_cast<int>(-n)));
			}
			stalledSince = Tools::Timestamp{};

			// Step 4: Count the bytes accepted this time and continue.
			sent += static_cast<size_t>(n);
			_sentBytes += static_cast<uint32_t>(n);
		}
	}

	// Hand on the adapter's stamp of every data segment it has transmitted for the first time since the last call: where the segment starts in the stream, its length, and when it left. Retransmissions and the opening and closing packets are passed over; the stamps come in as Recv drives the stack.
	template <typename OnStamp>
	void PollTransmitStamps(OnStamp&& onStamp)
	{
		if (_zocket == nullptr)
			return;
		zf_pkt_report reports[MaxTransmitReportsPerPoll];
		int count = MaxTransmitReportsPerPoll;
		if (zft_get_tx_timestamps(_zocket, reports, &count) != 0)
			return;
		for (int index = 0; index < count; ++index)
		{
			const zf_pkt_report& report = reports[index];
			if (report.bytes == 0 || (report.flags & (ZF_PKT_REPORT_NO_TIMESTAMP | ZF_PKT_REPORT_TCP_RETRANS | ZF_PKT_REPORT_TCP_SYN | ZF_PKT_REPORT_TCP_FIN)) != 0)
				continue;
			onStamp(report.start, static_cast<uint32_t>(report.bytes), Tools::Timestamp(report.timestamp.tv_sec * 1'000'000'000LL + report.timestamp.tv_nsec));
		}
	}

	// Read once: byte count, 0 if the peer closed, or -1 on a receive timeout; throws on a real error. The wait spins driving the stack, which only this thread owns.
	ssize_t Recv(std::span<uint8_t> buffer)
	{
		if (_zocket == nullptr)
			throw std::runtime_error("ZfConnection: recv on a closed connection");

		// Step 1: Service the stack and take whatever is there, straight out of the adapter's buffers; repeat until the limit.
		const Tools::Timestamp deadline = Tools::Timestamp::UtcNow() + Tools::Duration::FromMilliseconds(static_cast<int64_t>(_recvTimeoutMs));
		for (;;)
		{
			zf_reactor_perform(_stack);
			Received received{};
			zft_msg& message = received.Message();
			message.iovcnt = MaxPacketsPerRecv;
			zft_zc_recv(_zocket, &message, 0);
			if (message.iovcnt > 0)
			{
				// Step 2: Copy the segments out in order, bounded by the caller's buffer; the last one's adapter stamp is the arrival of everything handed back.
				size_t copied = 0;
				int taken = 0;
				bool closed = false;
				for (; taken < message.iovcnt; ++taken)
				{
					const iovec& vector = received.Vectors()[taken];
					if (vector.iov_len == 0)
					{
						closed = true;   // the peer's end of stream is a zero-length segment
						++taken;
						break;
					}
					if (copied + vector.iov_len > buffer.size())
						break;
					std::memcpy(buffer.data() + copied, vector.iov_base, vector.iov_len);
					copied += vector.iov_len;
				}
				LastNicTimestamp = Tools::Timestamp{};
				if (taken > 0)
				{
					timespec stamp{};
					unsigned flags = 0;
					if (zft_pkt_get_timestamp(_zocket, &message, &stamp, taken - 1, &flags) == 0)
						LastNicTimestamp = Tools::Timestamp(stamp.tv_sec * 1'000'000'000LL + stamp.tv_nsec);
				}
				const int rc = taken == message.iovcnt ? zft_zc_recv_done(_zocket, &message) : zft_zc_recv_done_some(_zocket, &message, copied);
				if (rc < 0 && !closed)
					throw std::runtime_error(std::string("ZfConnection: recv failed: ") + std::strerror(-rc));
				if (copied > 0)
					return static_cast<ssize_t>(copied);
				if (closed)
					return 0;   // peer closed
			}
			if (Tools::Timestamp::UtcNow() >= deadline)
				return -1;
		}
	}

	// Close the connection if one is open; the stack stays for the next Connect.
	void Close()
	{
		if (_zocket != nullptr)
		{
			zft_free(_zocket);   // shuts the connection down if still up
			_zocket = nullptr;
		}
	}

	// The port the kernel would send to this address over, primary and secondary gateways alike.
	static std::string ResolveInterface(const std::string& ip, uint16_t port) { return AdapterClock::InterfaceRouting(ip, port); }

private:
	// Allocate this connection's stack on the port, first time through or after a failover to a gateway on the other port; stack allocation is what needs the Solarflare port and an active license, so its failure message names them.
	void EnsureStack(const std::string& interface)
	{
		if (_stack != nullptr && _interface == interface)
			return;
		int rc = 0;
		if (_attributes == nullptr)
		{
			rc = zf_init();
			if (rc != 0)
				throw std::runtime_error(std::string("ZfConnection: zf_init failed: ") + std::strerror(-rc));
			rc = zf_attr_alloc(&_attributes);
			if (rc != 0)
				throw std::runtime_error(std::string("ZfConnection: zf_attr_alloc failed: ") + std::strerror(-rc));
		}
		if (_stack != nullptr)
		{
			zf_stack_free(_stack);
			_stack = nullptr;
		}
		rc = zf_attr_set_str(_attributes, "interface", interface.c_str());
		if (rc != 0)
			throw std::runtime_error("ZfConnection: zf_attr_set_str(interface=" + interface + ") failed: " + std::strerror(-rc));
		rc = zf_attr_set_int(_attributes, "rx_timestamping", 1);   // the adapter stamps every segment it receives: the wire arrival the log and the order headers carry
		if (rc != 0)
			throw std::runtime_error(std::string("ZfConnection: zf_attr_set_int(rx_timestamping=1) failed: ") + std::strerror(-rc));
		rc = zf_attr_set_int(_attributes, "tx_timestamping", 1);   // and every segment it transmits: the wire departure an order's tick to trade ends on
		if (rc != 0)
			throw std::runtime_error(std::string("ZfConnection: zf_attr_set_int(tx_timestamping=1) failed: ") + std::strerror(-rc));
		rc = zf_stack_alloc(_attributes, &_stack);
		if (rc != 0)
			throw std::runtime_error("ZfConnection: zf_stack_alloc on " + interface + " failed: " + std::strerror(-rc) + "  (is it a Solarflare port, and the license active?)");
		_interface = interface;
	}
};

} // namespace ILink3
