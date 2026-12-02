// The status of the gateways a server would connect to, from here: one connection attempt to each
// served segment's primary and secondary address and to the service gateway, reported as open,
// refused, or no answer. The served segments are the allocation file's beside the settings, or the
// ids given; every segment CME lists, when neither. Only the TCP handshake is made and closed again — no session message
// goes out — so it is safe at any hour and against any gateway, including production's. The
// answer is the one that matters to us: whether this box can reach that gateway now, which no
// published status can tell.
//
//   MsgwStatus <settings.json> [timeoutMs=1500] [marketSegmentId...]

#include "ILink3Config.hpp"
#include "MarketSegmentAllocation.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <algorithm>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <string>
#include <vector>

// One TCP handshake to the address, bounded by the timeout: "open", "refused", or "no answer" (filtered or down).
static std::string Probe(const std::string& ip, uint16_t port, int timeoutMs)
{
	sockaddr_in address{};
	address.sin_family = AF_INET;
	address.sin_port = htons(port);
	if (::inet_pton(AF_INET, ip.c_str(), &address.sin_addr) != 1)
		return "bad address";
	const int socket = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
	if (socket < 0)
		return std::string("socket failed: ") + std::strerror(errno);
	std::string outcome;
	if (::connect(socket, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == 0)
		outcome = "open";
	else if (errno != EINPROGRESS)
		outcome = std::strerror(errno);
	else
	{
		pollfd waiting{socket, POLLOUT, 0};
		const int ready = ::poll(&waiting, 1, timeoutMs);
		int error = 0;
		socklen_t length = sizeof(error);
		if (ready <= 0)
			outcome = "no answer";
		else if (::getsockopt(socket, SOL_SOCKET, SO_ERROR, &error, &length) != 0 || error != 0)
			outcome = error == ECONNREFUSED ? "refused" : std::strerror(error);
		else
			outcome = "open";
	}
	::close(socket);
	return outcome;
}

int main(int argc, char** argv)
{
	if (argc < 2)
	{
		std::cerr << "usage: MsgwStatus <settings.json> [timeoutMs=1500] [marketSegmentId...]\n";
		return 2;
	}
	const ILink3::ILink3Config config = ILink3::ILink3Config::Load(argv[1]);
	const int timeoutMs = argc > 2 ? std::stoi(argv[2]) : 1500;

	// Step 1: Which gateways: the ids given, else the served segments from the allocation file beside the settings, plus the service gateway; every CME segment when there is neither.
	std::vector<int32_t> marketSegmentIds;
	for (int i = 3; i < argc; ++i)
		marketSegmentIds.push_back(std::stoi(argv[i]));
	const std::filesystem::path allocationsPath = std::filesystem::path(argv[1]).parent_path() / "MarketSegmentAllocations.json";
	if (marketSegmentIds.empty() && std::filesystem::exists(allocationsPath))
		for (const Server::MarketSegmentAllocation& allocation : Server::MarketSegmentAllocations::Load(allocationsPath).Segments)
			marketSegmentIds.push_back(allocation.MarketSegmentId);
	if (!marketSegmentIds.empty() && config.ServiceGatewayMarketSegmentID != 0 && std::find(marketSegmentIds.begin(), marketSegmentIds.end(), config.ServiceGatewayMarketSegmentID) == marketSegmentIds.end())
		marketSegmentIds.push_back(config.ServiceGatewayMarketSegmentID);
	std::vector<ILink3::MarketSegment> segments;
	for (const ILink3::MarketSegment& segment : config.MarketSegments)
		if (marketSegmentIds.empty() || std::find(marketSegmentIds.begin(), marketSegmentIds.end(), segment.MarketSegmentID) != marketSegmentIds.end())
			segments.push_back(segment);

	// Step 2: One handshake per address.
	int down = 0;
	for (const auto& segment : segments)
	{
		const std::string primary = Probe(segment.PrimaryIPAddress, config.Port, timeoutMs);
		const std::string secondary = segment.SecondaryIPAddress.empty() ? "-" : Probe(segment.SecondaryIPAddress, config.Port, timeoutMs);
		const bool isService = segment.MarketSegmentID == config.ServiceGatewayMarketSegmentID;
		std::cout << "segment " << segment.MarketSegmentID << (isService ? " (service gateway)" : "") << ": primary " << segment.PrimaryIPAddress << " " << primary << ", secondary " << segment.SecondaryIPAddress << " " << secondary << "\n";
		if (primary != "open" && secondary != "open")
			++down;
	}
	std::cout << down << " of " << segments.size() << " segments unreachable on both addresses\n";
	return 0;
}
