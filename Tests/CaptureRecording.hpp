#pragma once

// A recording of the feed as Tests/capture.py writes it, read whole: per datagram
// [uint64 utc ns][uint8 kind: 0 incremental, 1 book snapshot, 2 order-book snapshot][uint16 length][datagram].

#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <vector>

namespace Capture
{

struct Record
{
	uint64_t UtcNanos = 0;
	uint8_t Kind = 0;
	std::vector<uint8_t> Bytes;
};

// An unaligned little-endian value off the wire bytes.
template <typename T>
T ReadAt(const uint8_t* at)
{
	T value;
	std::memcpy(&value, at, sizeof(T));
	return value;
}

// Every record of the file in order; empty, with the reason on the error stream, when the file cannot be opened.
inline std::vector<Record> Load(const std::filesystem::path& path)
{
	std::vector<Record> records;
	std::ifstream file(path, std::ios::binary);
	if (!file)
	{
		std::cerr << "cannot open " << path.string() << "\n";
		return records;
	}
	uint8_t header[11];
	while (file.read(reinterpret_cast<char*>(header), sizeof(header)))
	{
		Record record;
		record.UtcNanos = ReadAt<uint64_t>(header);
		record.Kind = header[8];
		record.Bytes.resize(ReadAt<uint16_t>(header + 9));
		if (!file.read(reinterpret_cast<char*>(record.Bytes.data()), static_cast<std::streamsize>(record.Bytes.size())))
			break;
		records.push_back(std::move(record));
	}
	return records;
}

} // namespace Capture
