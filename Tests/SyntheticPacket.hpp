#pragma once

// A market-data datagram built by hand for the offline book tests: the packet header, then
// size-prefixed messages whose bodies the test assembles field by field.

#include "Mdp3Sbe.hpp"

#include <cstdint>
#include <vector>

namespace Capture
{

// One datagram under construction: the packet header, then size-prefixed messages.
struct Packet
{
	std::vector<uint8_t> Bytes;

	Packet(uint32_t sequenceNumber, uint64_t sendingTime)
	{
		const Mdp3::PacketHeader header{sequenceNumber, sendingTime};
		Append(&header, sizeof(header));
	}

	void Append(const void* data, size_t length)
	{
		const uint8_t* bytes = static_cast<const uint8_t*>(data);
		Bytes.insert(Bytes.end(), bytes, bytes + length);
	}

	// Frame one message: its size prefix and header, then the body bytes the caller assembled.
	void Message(uint16_t templateId, uint16_t blockLength, const std::vector<uint8_t>& body)
	{
		const Mdp3::MessageSize size{static_cast<uint16_t>(sizeof(Mdp3::MessageSize) + sizeof(Mdp3::MessageHeader) + body.size())};
		const Mdp3::MessageHeader header{blockLength, templateId, Mdp3::SchemaId, Mdp3::SchemaVersion};
		Append(&size, sizeof(size));
		Append(&header, sizeof(header));
		Append(body.data(), body.size());
	}
};

// Append one plain value's bytes to a message body.
template <typename T>
void AppendTo(std::vector<uint8_t>& body, const T& value)
{
	const uint8_t* bytes = reinterpret_cast<const uint8_t*>(&value);
	body.insert(body.end(), bytes, bytes + sizeof(T));
}

} // namespace Capture
