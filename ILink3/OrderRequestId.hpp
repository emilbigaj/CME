#pragma once

// The iLink3 order-request id (CME tag 2422) as a typed 64-bit value, packing the instrument it
// belongs to and a monotonic generation — the same way Execution::OrderId packs its fields. This is
// what lets a BusinessReject, which echoes only this id (no ClOrdID), route straight to its
// instrument's router. The instrument width comes from OrderIdAllocator (one source of truth), so
// instrument ids line up with the order id's; implicit uint64_t conversions keep it a drop-in for
// the raw wire field.

#include "OrderIdAllocator.hpp"   // Execution::OrderIdAllocator::InstrumentBits
#include "Json.hpp"
#include "Tools.hpp"

#include <cstdint>
#include <string>

namespace ILink3
{

#pragma pack(push, 1)
struct OrderRequestId
{
	uint64_t OrderRequestID = 0;   // the raw wire value (tag 2422)

private:
	// Layout (low -> high): instrumentId | generation, and the top bit stays clear: CME refuses an
	// OrderRequestID at or above 2^63 as out of range for the tag (BusinessReject 100, RefTagID 2422,
	// seen live on NewRelease), so generation gets 63 - InstrumentBits bits, not the rest of the word.
	// The clock-seeded generation (epoch microseconds) crossed into that top bit in 2023; masking here
	// keeps any seed legal rather than trusting every caller to know the venue's limit.
	static constexpr int32_t s_instrumentShift = 0;
	static constexpr int32_t s_generationShift = Execution::OrderIdAllocator::InstrumentBits;
	static constexpr uint64_t s_instrumentMask = (1ULL << Execution::OrderIdAllocator::InstrumentBits) - 1ULL;
	static constexpr uint64_t s_generationMask = (1ULL << (63 - Execution::OrderIdAllocator::InstrumentBits)) - 1ULL;

public:
	OrderRequestId() = default;
	constexpr OrderRequestId(uint64_t value) : OrderRequestID(value) {}
	constexpr operator uint64_t() const { return OrderRequestID; }

	int32_t InstrumentId() const { return static_cast<int32_t>((OrderRequestID >> s_instrumentShift) & s_instrumentMask); }
	uint64_t Generation() const { return OrderRequestID >> s_generationShift; }

	OrderRequestId& InstrumentId(int32_t instrumentId) { OrderRequestID = (OrderRequestID & ~(s_instrumentMask << s_instrumentShift)) | ((static_cast<uint64_t>(static_cast<uint32_t>(instrumentId)) & s_instrumentMask) << s_instrumentShift); return *this; }
	OrderRequestId& Generation(uint64_t generation) { OrderRequestID = (OrderRequestID & ~(s_generationMask << s_generationShift)) | ((generation & s_generationMask) << s_generationShift); return *this; }

	std::string ToString() const { return Tools::Json::Serialize(*this); }

	struct glaze
	{
		using T = OrderRequestId;
		static constexpr auto value = glz::object(
			"OrderRequestID", &T::OrderRequestID,
			"InstrumentId", glz::custom<[](T&, int32_t) {}, [](const auto& o) { return o.InstrumentId(); }>,
			"Generation",   glz::custom<[](T&, uint64_t) {}, [](const auto& o) { return o.Generation(); }>);
	};
};
#pragma pack(pop)

static_assert(sizeof(OrderRequestId) == 8, "OrderRequestId must be 8 bytes");
static_assert(Tools::PlainOldData<OrderRequestId>, "OrderRequestId must be POD");

} // namespace ILink3
