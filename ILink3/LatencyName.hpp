#pragma once

// The latency points this server measures, each recorded through the library's Tools::Latency on
// the thread that measured it and landing in that thread's own series, named after its core group
// ("Latency <name> <core group>"; market data adds its channel, since a core group may run two
// market-data threads). The value is the record's call id and its place in a thread's series set.

#include "Latency.hpp"

#include <cstdint>

namespace ILink3
{

enum class LatencyName : int32_t
{
	ParseMarketData,    // a market-data packet from its wire arrival to parsed into the books, one in a thousand and every slow one
	SendOrder,          // an order request from the decision to the transport having taken it
	TickToTrade,        // an order from the adapter's stamp of the packet that triggered it to the adapter's stamp of the packet that carried it out
	OrderRequestWire,   // an order request from leaving us to the match engine's clock on its answer
	OrderReplyWire,     // an acknowledgment or reject from the match engine's clock to its wire arrival here
	FillWire,           // a fill from the match engine's clock to its wire arrival here
};

// Record one measurement on the calling thread's series.
inline void RecordLatency(LatencyName latencyName, Tools::Duration duration)
{
	Tools::Latency::Record(static_cast<int32_t>(latencyName), duration);
}

} // namespace ILink3
