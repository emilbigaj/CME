#pragma once

// The inbound half of the sequenced session as numbers and held frames, with no I/O. Business
// messages reach the owner strictly in sequence order. The client's next number is the one owed
// next — everything below it has been delivered: a message carrying it is due, and whatever was held
// behind it follows; a later one is held for its turn, live or replayed alike; an earlier one is a
// duplicate. The exchange's next number is one past the highest CME has said it published (a
// message's own number, a heartbeat's NextSeqNo, the establish ack). A gap is simply the client's
// number standing short of CME's, and recovery asks for exactly the missing range — one request at
// a time, at most 2500 numbers, never a number already held — as the Session Layer page prescribes:
// CME answers with a Retransmission naming what it will replay, then the replays with their original
// numbers, and, if it replays nothing, a Sequence confirming its next number; the customer judges
// whether the batch filled the gap and asks for the remainder until nothing is owed. The session
// sends and delivers; this keeps the numbers.

#include "Timestamp.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <vector>

namespace ILink3
{

// A frame that arrived ahead of its turn, with the arrival it keeps until it is delivered.
struct HeldBusinessMessage
{
	std::vector<uint8_t> Frame;
	Tools::Timestamp NicTimestamp;
};

class InboundStream
{
	uint32_t _clientNextSeqNo = 1;                  // the client's side of the stream: the next number the owner is owed
	uint32_t _exchangeNextSeqNo = 1;                // CME's side of the stream: the next number CME will stamp
	uint32_t _retransmitRequestEndNextSeqNum = 0;   // the number just past the last one the retransmit request out asked for, trimmed to what CME granted; 0 = no request out
	std::map<uint32_t, HeldBusinessMessage> _held;  // frames waiting for their turn, by number (only ever touched while recovering)

public:
	static constexpr uint32_t RetransmitBatchLimit = 2500;   // CME serves at most this many per request

	// Where a business message's number stands against the number owed next.
	enum class Standing : uint8_t
	{
		Due = 0,      // the number owed next: delivered now
		Ahead = 1,    // runs ahead of it: held for its turn
		Behind = 2,   // repeats one already delivered: dropped
	};

	// A logon: both sides start from the client's stored (or fresh) number, nothing held, no request out.
	void Reset(uint32_t clientNextSeqNo)
	{
		_clientNextSeqNo = clientNextSeqNo;
		_exchangeNextSeqNo = clientNextSeqNo;
		_retransmitRequestEndNextSeqNum = 0;
		_held.clear();
	}

	uint32_t ClientNextSeqNo() const { return _clientNextSeqNo; }
	uint32_t ExchangeNextSeqNo() const { return _exchangeNextSeqNo; }
	uint32_t RetransmitRequestEndNextSeqNum() const { return _retransmitRequestEndNextSeqNum; }
	bool IsClientBehindExchange() const { return _clientNextSeqNo < _exchangeNextSeqNo; }
	bool HasRetransmitRequestOut() const { return _retransmitRequestEndNextSeqNum != 0; }

	// CME has said it will stamp this number next (one past a message's own, a heartbeat's NextSeqNo, the establish ack's).
	void OnExchangeNextSeqNo(uint32_t exchangeNextSeqNo) { _exchangeNextSeqNo = std::max(_exchangeNextSeqNo, exchangeNextSeqNo); }

	// The owner has been given the number owed next.
	void Advance() { ++_clientNextSeqNo; }

	Standing StandingOf(uint32_t sequenceNumber) const
	{
		if (sequenceNumber == _clientNextSeqNo)
			return Standing::Due;
		return sequenceNumber > _clientNextSeqNo ? Standing::Ahead : Standing::Behind;
	}

	// Keep a frame that ran ahead until its turn; a number already held keeps its first copy.
	void Hold(uint32_t sequenceNumber, const uint8_t* frame, size_t length, Tools::Timestamp nicTimestamp) { _held.emplace(sequenceNumber, HeldBusinessMessage{std::vector<uint8_t>(frame, frame + length), nicTimestamp}); }

	// Take the held frame whose turn has come, if any.
	bool TakeHeld(HeldBusinessMessage& held)
	{
		auto node = _held.extract(_clientNextSeqNo);
		if (node.empty())
			return false;
		held = std::move(node.mapped());
		return true;
	}

	// A number landing — delivered or held — that is the last the request out was granted concludes the batch and frees the next request.
	void OnNumberLanded(uint32_t sequenceNumber)
	{
		if (sequenceNumber + 1 == _retransmitRequestEndNextSeqNum)
			_retransmitRequestEndNextSeqNum = 0;
	}

	// CME's grant of the request out: a grant short of the request shrinks it. False for a grant of nothing, which the session treats as a reject. True, untouched, when no request is out.
	bool OnRetransmission(uint32_t fromSeqNo, uint16_t msgCount)
	{
		if (!HasRetransmitRequestOut())
			return true;
		if (msgCount == 0)
			return false;
		_retransmitRequestEndNextSeqNum = std::min(_retransmitRequestEndNextSeqNum, fromSeqNo + msgCount);
		return true;
	}

	// Open the next request: from the client's number up to the lowest number already held or the exchange's next number, at most the batch limit. The number just past the last asked for.
	uint32_t OpenRetransmitRequest()
	{
		_retransmitRequestEndNextSeqNum = std::min(_held.empty() ? _exchangeNextSeqNo : _held.begin()->first, _clientNextSeqNo + RetransmitBatchLimit);
		return _retransmitRequestEndNextSeqNum;
	}
};

} // namespace ILink3
