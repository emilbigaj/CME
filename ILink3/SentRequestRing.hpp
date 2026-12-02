#pragma once

// What rode each outbound sequence number (0 = a message carrying no order request). A NotApplied
// names numbers CME never received; this turns them back into the requests to fail. A slot whose
// number no longer matches is older than CME could still be reporting, so it is simply not
// attributed. A fixed ring, so the send path never allocates.

#include <array>
#include <cstdint>

namespace ILink3
{

class SentRequestRing
{
	struct SentRequest
	{
		uint32_t SequenceNumber = 0;
		uint64_t OrderRequestId = 0;
	};
	static constexpr uint32_t Size = 4096;
	std::array<SentRequest, Size> _slots{};

public:
	// Record what request (0 = none) rides this outbound number.
	void Record(uint32_t sequenceNumber, uint64_t orderRequestId) { _slots[sequenceNumber & (Size - 1)] = SentRequest{sequenceNumber, orderRequestId}; }

	// The request that rode this number: 0 when it carried none, or when the slot has since been reused.
	uint64_t RequestOn(uint32_t sequenceNumber) const
	{
		const SentRequest& sentRequest = _slots[sequenceNumber & (Size - 1)];
		return sentRequest.SequenceNumber == sequenceNumber ? sentRequest.OrderRequestId : 0;
	}
};

} // namespace ILink3
