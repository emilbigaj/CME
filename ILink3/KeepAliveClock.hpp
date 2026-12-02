#pragma once

// The keep-alive contract as a clock with no I/O. A Sequence "must be sent after the lapse of each
// KeepAliveInterval if no other messages are being sent", and when an interval passes with nothing
// from CME it goes out flagged lapsed — the ping "to inform the other side that no message has been
// received from it". A peer silent for two intervals has committed a protocol violation: the binding
// ends with error 20. The session stamps every send and receive here and asks what is due.

#include "Timestamp.hpp"

#include <cstdint>

namespace ILink3
{

class KeepAliveClock
{
	Tools::Timestamp _lastSend;      // when we last sent anything: the KeepAliveInterval runs from here
	Tools::Timestamp _lastReceive;   // when we last heard anything from CME: the KeepAliveInterval runs from here too

public:
	// What the contract requires now.
	enum class Due : uint8_t
	{
		Nothing = 0,
		Sequence = 1,         // an interval has passed since we last sent: the heartbeat
		SequenceLapsed = 2,   // and since we last heard from CME: the heartbeat flagged lapsed, the ping
		Terminate = 3,        // two intervals without a message from CME: end the binding with error 20
	};

	void OnSent(Tools::Timestamp at) { _lastSend = at; }
	void OnReceived(Tools::Timestamp at) { _lastReceive = at; }
	Tools::Timestamp LastSend() const { return _lastSend; }
	Tools::Timestamp LastReceive() const { return _lastReceive; }

	// What is due at `now`. The ping goes once per lapse, not on every poll: sent once, the next is due an interval later.
	Due Check(Tools::Timestamp now, Tools::Duration interval) const
	{
		if (now - _lastReceive >= interval + interval)
			return Due::Terminate;
		if (now - _lastSend < interval)
			return Due::Nothing;
		return now - _lastReceive >= interval ? Due::SequenceLapsed : Due::Sequence;
	}
};

} // namespace ILink3
