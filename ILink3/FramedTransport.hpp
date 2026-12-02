#pragma once

// The bytes of one connection to a CME gateway, framed into messages and logged: a send buffer the
// layers above encode into, a receive buffer read in chunks and framed message by message, and the
// logger that records every message in both directions with its stamps. A template on the connection
// (kernel-socket TcpConnection for bring-up and certification, kernel-bypass ZfConnection in
// production), identical above it. It knows nothing of the session: a dead connection is reported,
// not acted on, and the buffers are reused every message so no byte is allocated on the send path.

#include "CmeLogger.hpp"
#include "LatencyName.hpp"
#include "TransmitStampMatcher.hpp"
#include "Wire.hpp"
#include "Timestamp.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <iostream>
#include <span>
#include <string>
#include <vector>

namespace ILink3
{

template <typename Connection>
class FramedTransport
{
	Connection _connection;
	CmeLogger* _cmeLogger;
	std::array<uint8_t, 512> _sendBuffer{};
	std::vector<uint8_t> _recvBuffer;
	size_t _recvBufferConsumed = 0;           // bytes of _recvBuffer already framed and handed out
	std::array<uint8_t, 8192> _recvChunk{};   // one socket read, appended to _recvBuffer
	TransmitStampMatcher _transmitStampMatcher;   // triggered orders waiting for the adapter's transmit stamp

public:
	// What one bounded read came to.
	enum class ReadOutcome : uint8_t
	{
		Dead = 0,      // the peer closed, or the read failed: the connection is gone
		Nothing = 1,   // the read timed out with nothing new
		Data = 2,      // bytes landed in the buffer
	};

	// What a bounded wait for one message came to.
	enum class Receipt : uint8_t
	{
		Message = 0,   // a whole message, framed and logged
		Silence = 1,   // nothing whole arrived within the wait; the connection is still up
		Dead = 2,      // the connection is gone
	};

	explicit FramedTransport(CmeLogger* cmeLogger) : _cmeLogger(cmeLogger) { _recvBuffer.reserve(64 * 1024); }

	// The buffer every outbound message is encoded into before Send.
	std::span<uint8_t> SendBuffer() { return _sendBuffer; }

	// Open the connection to one gateway address; the short receive timeout lets a poll return promptly to service the keep-alive clock even when idle.
	void Connect(const std::string& ip, uint16_t port)
	{
		_connection.Connect(ip, port, /*recvTimeoutSeconds*/ 1);
		_transmitStampMatcher.Clear();   // the new connection counts its stream from zero
	}

	// Shorten the receive time limit once logged on, so a quiet connection never stalls a loop serving this gateway alongside other work.
	void SetNonBlocking() { _connection.SetNonBlocking(); }

	// Close the connection and drop any half-received bytes, so a partial from a dead connection never frames against the next one. The owning thread's.
	void Close()
	{
		_connection.Close();
		_recvBuffer.clear();
		_recvBufferConsumed = 0;
	}

	// Close the connection alone, as a network failure would: safe from another thread, which must not touch the owning thread's buffers.
	void Sever() { _connection.Close(); }

	// Send the framed message in the send buffer and log it strictly after the send returns. The moment the transport accepted its final byte, or zero when the connection is dead (the caller marks the session down; counters were persisted ahead of this write, so an unsent message resolves as a benign gap).
	Tools::Timestamp Send(size_t length)
	{
		// Step 1: Hand the bytes to the connection; a dead one surfaces here.
		try
		{
			_connection.SendAll(std::span<const uint8_t>(_sendBuffer.data(), length));
		}
		catch (const std::exception& error)
		{
			std::cout << "Connection lost on send: " << error.what() << "\n";
			return Tools::Timestamp{};
		}

		// Step 2: Stamp and log after the transport is done.
		const Tools::Timestamp sentAt = Tools::Timestamp::UtcNow();
		if (_cmeLogger != nullptr)
			_cmeLogger->Log(Direction::Send, sentAt.NanosSinceEpoch, 0, std::span<const uint8_t>(_sendBuffer.data(), length));
		return sentAt;
	}

	// The order just sent was triggered by a packet the adapter stamped: it waits for the adapter's stamp of the packet carrying it out. Nothing waits on a connection that stamps no transmits.
	void NoteOrderTrigger(Tools::Timestamp triggerTimestamp)
	{
		if (Connection::StampsTransmits)
			_transmitStampMatcher.Push(_connection.SentBytes(), triggerTimestamp);
	}

	// Take the adapter's transmit stamps that have come in and record the tick to trade of every waiting order they carried.
	void PollTransmitStamps()
	{
		_connection.PollTransmitStamps([this](uint32_t start, uint32_t bytes, Tools::Timestamp transmitTimestamp)
		{
			_transmitStampMatcher.OnTransmitted(start, bytes, transmitTimestamp, [](Tools::Duration tickToTrade) { RecordLatency(LatencyName::TickToTrade, tickToTrade); });
		});
	}

	// One read, bounded by the connection's receive timeout; `stamp` is when it returned, the software arrival of whatever it brought.
	ReadOutcome Read(Tools::Timestamp& stamp)
	{
		ssize_t n;
		try
		{
			n = _connection.Recv(_recvChunk);
		}
		catch (const std::exception& error)
		{
			std::cout << "Connection lost on receive: " << error.what() << "\n";
			return ReadOutcome::Dead;
		}
		if (n == 0)
			return ReadOutcome::Dead;   // peer closed
		stamp = Tools::Timestamp::UtcNow();
		if (n < 0)
			return ReadOutcome::Nothing;
		_recvBuffer.insert(_recvBuffer.end(), _recvChunk.begin(), _recvChunk.begin() + n);
		return ReadOutcome::Data;
	}

	// Frame the next whole message in the buffer, consume it and log it; false when none is whole, when the buffer is reclaimed once everything in it has been consumed. Called until false after every read — a timed-out one too, since the logon's last read can leave whole messages behind the ack.
	bool TakeMessage(int64_t stamp, FramedMessage& message)
	{
		if (TryFrame(std::span<const uint8_t>(_recvBuffer).subspan(_recvBufferConsumed), message))
		{
			_recvBufferConsumed += message.TotalLength;
			LogRecv(stamp, message);
			return true;
		}
		if (_recvBufferConsumed == _recvBuffer.size())
		{
			_recvBuffer.clear();
			_recvBufferConsumed = 0;
		}
		return false;
	}

	// Wait for the next single message: up to `reads` bounded reads (each the connection's receive timeout, one second while logging on), then give up.
	Receipt WaitForMessage(FramedMessage& message, int reads)
	{
		Tools::Timestamp stamp = Tools::Timestamp::UtcNow();   // whatever is already buffered arrived before now
		for (int attempt = 0; attempt < reads; ++attempt)
		{
			if (TakeMessage(stamp.NanosSinceEpoch, message))
				return Receipt::Message;
			if (Read(stamp) == ReadOutcome::Dead)
				return Receipt::Dead;
		}
		return Receipt::Silence;
	}

private:
	// Stamp and log a received message, strictly after it has been framed. Its arrival is the adapter's wire stamp of the segment that completed it (kernel bypass), or the software receive stamp on a kernel socket — the one time every header made from it carries; the log keeps the two apart, a wire stamp only where there is one. The frame is located from the message itself, so it is the same bytes whether or not the buffer has consumed it yet.
	void LogRecv(int64_t stamp, FramedMessage& message)
	{
		const Tools::Timestamp wire = _connection.LastNicTimestamp;
		message.NicTimestamp = wire.NanosSinceEpoch != 0 ? wire : Tools::Timestamp{stamp};
		if (_cmeLogger != nullptr)
			_cmeLogger->Log(Direction::Recv, stamp, wire.NanosSinceEpoch, std::span<const uint8_t>(message.Body - MessagePrefixLength, message.TotalLength));
	}
};

} // namespace ILink3
