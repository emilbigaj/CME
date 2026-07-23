// Offline: encode a PartyDetailsDefinitionRequest with the given config and hexdump the exact
// wire bytes, annotating the SOFH, headers, root block, and each repeating group so the group
// framing can be checked by eye against the schema. No network.

#include "ILink3Config.hpp"
#include "ILink3Sbe.hpp"
#include "Wire.hpp"

#include <cstdint>
#include <cstdio>
#include <iostream>
#include <span>
#include <vector>

static void HexRange(const uint8_t* p, size_t n, const char* label)
{
	std::printf("%-28s [%3zu bytes]  ", label, n);
	for (size_t i = 0; i < n; ++i)
		std::printf("%02x ", p[i]);
	std::printf("\n");
}

int main(int argc, char** argv)
{
	if (argc < 2)
	{
		std::cerr << "usage: DumpPartyDetails <settings.json>\n";
		return 2;
	}
	ILink3::ILink3Config config = ILink3::ILink3Config::Load(argv[1]);

	std::array<uint8_t, 512> buf{};
	size_t len = ILink3::EncodePartyDetailsDefinitionRequest(config.Parties, /*reqId*/ 1808566498ULL,
		/*seqNum*/ 1, /*sendingTime*/ 1784209733809641728ULL, buf);

	std::printf("Total framed length: %zu bytes\n\n", len);

	// SOFH(4) + MessageHeader(8) + root(147) + groups...
	const uint8_t* p = buf.data();
	HexRange(p + 0, 4, "SOFH");
	HexRange(p + 4, 8, "MessageHeader");
	const size_t rootOff = 12;
	HexRange(p + rootOff, ILink3::PartyDetailsDefinitionRequest::BlockLength, "root block (147)");

	size_t g = rootOff + ILink3::PartyDetailsDefinitionRequest::BlockLength;
	// Each repeating group opens with a dimension header {blockLength:u16, numInGroup:u8},
	// then that many fixed-size entries.
	auto dumpGroup = [&](const char* name)
	{
		uint16_t blockLength = static_cast<uint16_t>(p[g] | (p[g + 1] << 8));
		uint8_t count = p[g + 2];
		std::printf("\n%s header: blockLength=%u numInGroup=%u\n", name, blockLength, count);
		HexRange(p + g, 3, "  dim header");
		g += 3;
		for (uint8_t i = 0; i < count; ++i)
		{
			HexRange(p + g, blockLength, "  entry");
			g += blockLength;
		}
	};
	dumpGroup("NoPartyDetails");
	dumpGroup("NoTrdRegPublications");

	std::printf("\nParsed end at %zu (framed len %zu)\n", g, len);
	return 0;
}
