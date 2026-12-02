#pragma once

// The orders waiting for the adapter's stamp of the packet that carried them out. An order is
// remembered by the stream position of its last byte, with the adapter stamp of the packet that
// triggered it; when the adapter reports a transmitted segment covering that byte, the segment's
// stamp less the trigger's is the order's tick to trade, adapter to adapter. A fixed ring owned by
// the one thread that sends and polls the connection; stream positions wrap at 32 bits as the
// adapter's reports do.

#include "Timestamp.hpp"

#include <array>
#include <cstdint>

namespace ILink3
{

class TransmitStampMatcher
{
	struct WaitingOrder
	{
		uint32_t LastByte = 0;                 // the stream position of the order's final byte
		Tools::Timestamp TriggerTimestamp;     // the adapter stamp of the packet that triggered it
	};

	static constexpr uint32_t Capacity = 256;   // a power of two: positions are masked
	std::array<WaitingOrder, Capacity> _waitingOrders{};
	uint32_t _first = 0;   // the oldest waiting order
	uint32_t _count = 0;

public:
	// Forget every waiting order: a new connection counts its stream from zero.
	void Clear() { _first = _count = 0; }

	uint32_t Count() const { return _count; }

	// Remember an order just sent: the connection's byte count now is one past its last byte. A full ring drops the order, which then goes unmeasured.
	void Push(uint32_t sentBytes, Tools::Timestamp triggerTimestamp)
	{
		if (_count == Capacity)
			return;
		_waitingOrders[(_first + _count++) & (Capacity - 1)] = WaitingOrder{sentBytes - 1, triggerTimestamp};
	}

	// The adapter transmitted the segment [start, start + bytes) at transmitTimestamp: every waiting order whose last byte it carried is handed on with its trigger and leaves; one the stream has already passed leaves unmeasured.
	template <typename OnTickToTrade>
	void OnTransmitted(uint32_t start, uint32_t bytes, Tools::Timestamp transmitTimestamp, OnTickToTrade&& onTickToTrade)
	{
		while (_count > 0)
		{
			const WaitingOrder& waitingOrder = _waitingOrders[_first & (Capacity - 1)];
			const uint32_t offset = waitingOrder.LastByte - start;
			if (offset < bytes)
				onTickToTrade(transmitTimestamp - waitingOrder.TriggerTimestamp);
			else if (static_cast<int32_t>(offset) >= 0)
				return;   // still ahead of this segment
			++_first;
			--_count;
		}
	}
};

} // namespace ILink3
