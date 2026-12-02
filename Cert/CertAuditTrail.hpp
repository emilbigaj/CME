#pragma once

// The shared shell of the audit trail certification programs. Each drives its scripted order flow
// through the production gateway exactly as the order-entry programs do; what the portal judges
// is not the session but the file, so once the scenario is over and the wire logger has flushed,
// the day's audit trail CSV is rendered from the logs and its path printed — ready to upload.
// The programs share the certification shell's arguments and the order helpers.
//
//   <program> [settings.json] [marketSegmentId=99] [waitSeconds=15] [test-specific args...]

#include "AuditTrail.hpp"
#include "CertOrders.hpp"
#include "CmeServerConfig.hpp"   // the market-data interface and the week's channel map
#include "MDP3Config.hpp"
#include "PacketWalker.hpp"
#include "UdpReceiver.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>

namespace Cert
{

// One side of the live book's top: its two best levels with their sizes, and the side an order
// takes them from (buying the asks, selling to the bids). Prices are Globex wire mantissas, the
// scale iLink takes; a missing level is null, the type's maximum.
struct BookSide
{
	static constexpr int64_t Null = std::numeric_limits<int64_t>::max();
	ILink3::SideReq Taker = ILink3::SideReq::Buy;
	int64_t Level1 = Null;
	int32_t Level1Size = 0;
	int64_t Level2 = Null;
	int32_t Level2Size = 0;
};

// The live top of the instrument's book from its next snapshot, both sides. A partial fill on
// New Release comes from real resting liquidity — crossing our own order is prevented by the
// exchange, which cancels the resting side — so an order for more than a level's size, at its
// price, fills what is there and leaves a remainder, and one through two levels fills partially
// at the first and completely at the second. Throws when no snapshot arrives in time.
struct LiveBook
{
	BookSide Asks{ILink3::SideReq::Buy};
	BookSide Bids{ILink3::SideReq::Sell};
};
inline LiveBook ReadLiveBook(ILink3::Environment environment, const RestingInstrument& instrument, int seconds)
{
	// Step 1: Join the snapshot feed of the instrument's channel.
	const Server::CmeServerConfig serverConfig = Server::CmeServerConfig::Load(environment);
	const Mdp3::MDP3Configs channels = Mdp3::MDP3Configs::Load(serverConfig.GetMDP3ConfigFilePath());
	const Mdp3::MDP3ChannelConfig* channel = channels.GetChannel(instrument.Channel);
	if (channel == nullptr)
		throw std::runtime_error("CertAuditTrail: channel " + std::to_string(instrument.Channel) + " is not in " + serverConfig.GetMDP3ConfigFilePath().string());
	const Mdp3::MDP3Config* snapshotFeed = channel->Get("S", "A");
	Mdp3::UdpReceiver receiver;
	receiver.Join(snapshotFeed->Ip, snapshotFeed->Port, serverConfig.MarketDataInterfaceIp);

	// Step 2: Wait for the instrument's snapshot and read its top of book.
	LiveBook book;
	bool seen = false;
	std::array<uint8_t, 65536> buffer{};
	const int64_t deadline = Tools::Timestamp::UtcNow().NanosSinceEpoch + static_cast<int64_t>(seconds) * 1'000'000'000LL;
	while (!seen && Tools::Timestamp::UtcNow().NanosSinceEpoch < deadline)
	{
		const ssize_t length = receiver.Recv(buffer);
		if (length <= 0)
			continue;
		Mdp3::PacketWalker walker(std::span<const uint8_t>(buffer.data(), static_cast<size_t>(length)));
		Mdp3::MessageView message;
		while (walker.Valid() && walker.TryNext(message))
		{
			if (message.TemplateId != Mdp3::SnapshotFullRefresh::TemplateId || message.As<Mdp3::SnapshotFullRefresh>()->SecurityID != instrument.SecurityId)
				continue;
			for (const Mdp3::SnapshotFullRefresh_NoMDEntries& entry : Mdp3::SnapshotFullRefreshGroups::Of(*message.As<Mdp3::SnapshotFullRefresh>()).NoMDEntries())
			{
				if (entry.MDEntryType != Mdp3::MDEntryType::Bid && entry.MDEntryType != Mdp3::MDEntryType::Offer)
					continue;
				BookSide& side = entry.MDEntryType == Mdp3::MDEntryType::Bid ? book.Bids : book.Asks;
				if (entry.MDPriceLevel == 1)
				{
					side.Level1 = entry.MDEntryPx.Mantissa;
					side.Level1Size = entry.MDEntrySize;
				}
				else if (entry.MDPriceLevel == 2)
				{
					side.Level2 = entry.MDEntryPx.Mantissa;
					side.Level2Size = entry.MDEntrySize;
				}
			}
			seen = true;
		}
	}
	if (!seen)
		throw std::runtime_error("CertAuditTrail: no snapshot for SecurityID " + std::to_string(instrument.SecurityId) + " within " + std::to_string(seconds) + "s");
	const auto display = [&instrument](int64_t mantissa) { return mantissa == BookSide::Null ? std::string("none") : std::to_string(static_cast<double>(mantissa) * 1e-9 * instrument.DisplayFactor); };
	std::cout << "Live book for " << instrument.SecurityId << ": bids " << display(book.Bids.Level1) << " x " << book.Bids.Level1Size << " / " << display(book.Bids.Level2) << " x " << book.Bids.Level2Size
	          << ", asks " << display(book.Asks.Level1) << " x " << book.Asks.Level1Size << " / " << display(book.Asks.Level2) << " x " << book.Asks.Level2Size << "\n";
	return book;
}

// The side of the book with liquidity to take, needing this many levels: the asks first, else the bids; throws when neither has them.
inline const BookSide& LiquidityToTake(const LiveBook& book, int levels)
{
	for (const BookSide* side : {&book.Asks, &book.Bids})
		if (side->Level1 != BookSide::Null && (levels < 2 || side->Level2 != BookSide::Null))
			return *side;
	throw std::runtime_error("CertAuditTrail: neither side of the book has " + std::to_string(levels) + " level(s) to trade against; pick a liquid contract");
}

// How many more than a level's size a partial-fill order asks for: a margin against the level growing between the snapshot and the order, so a remainder is still left to rest or kill.
constexpr uint32_t PartialFillMargin = 5;

// The order that draws a partial fill (and, through two levels, the fill that completes it): more
// than the best level's size at its price, or one more priced through the second level.
struct Take
{
	ILink3::SideReq Side;
	uint32_t Quantity;
	int64_t PriceMantissa;
};
inline Take PartialFillOrder(const LiveBook& book, int levels)
{
	const BookSide& liquidity = LiquidityToTake(book, levels);
	if (levels < 2)
		return {liquidity.Taker, static_cast<uint32_t>(liquidity.Level1Size) + PartialFillMargin, liquidity.Level1};
	return {liquidity.Taker, static_cast<uint32_t>(liquidity.Level1Size) + 1, liquidity.Level2};
}

// A resting order one tick off the top of the book on the side that has one: a buy below the best bid, else a sell above the best ask. Throws when there is nothing to rest beside.
struct RestingOrder
{
	ILink3::SideReq Side;
	int64_t PriceMantissa;
};
inline RestingOrder RestingOffTheTop(const LiveBook& book, const RestingInstrument& instrument)
{
	if (book.Bids.Level1 != BookSide::Null)
		return {ILink3::SideReq::Buy, book.Bids.Level1 - instrument.TickMantissa};
	if (book.Asks.Level1 != BookSide::Null)
		return {ILink3::SideReq::Sell, book.Asks.Level1 + instrument.TickMantissa};
	throw std::runtime_error("CertAuditTrail: the book is empty; nothing to rest beside");
}

// The tick that moves a resting order one step toward the market: up for a buy below the bid, down for a sell above the ask.
inline int64_t TickTowardMarket(const RestingOrder& resting, const RestingInstrument& instrument)
{
	return resting.Side == ILink3::SideReq::Buy ? instrument.TickMantissa : -instrument.TickMantissa;
}

// A party card registered on the Service Gateway reaches the market segment gateways a moment later, and an order sent before it does is refused on tag 1505. The segment cannot be asked (it rejects a Party Details List Request as unsupported), so the scenario lets it settle: observed within a second on New Release.
constexpr int PartyCardSettleSeconds = 3;

// The liquidity a scenario on Cert takes: the certification segment has no book of its own, and its engine scripts fills only for its own order-entry tests, so two sells of 1 are rested first, one tick apart at the band-anchored resting price, and the book handed back names them as the two ask levels. False when they did not both rest unfilled.
inline bool RestOwnLiquidity(ILink3::MarketSegmentGateway& gateway, ReportPrinter& printer, const ILink3::ILink3Config& config, const RestingInstrument& instrument, LiveBook& book)
{
	if (!SubmitLimitAt(gateway, config, instrument, ILink3::SideReq::Sell, 1, instrument.PriceMantissa, ILink3::TimeInForce::Day, /*clientOrderId*/ 19001, /*pollSeconds*/ 1)
	 || !SubmitLimitAt(gateway, config, instrument, ILink3::SideReq::Sell, 1, instrument.PriceMantissa + instrument.TickMantissa, ILink3::TimeInForce::Day, /*clientOrderId*/ 19002, /*pollSeconds*/ 1))
		return false;
	if (!PollUntil(gateway, 30, [&printer] { return printer.Received(ILink3::ExecutionReportNew::TemplateId) >= 2; }) || printer.FillCount != 0)
	{
		std::cout << "Our own liquidity did not rest unfilled.\n";
		return false;
	}
	book.Asks = {ILink3::SideReq::Buy, instrument.PriceMantissa, 1, instrument.PriceMantissa + instrument.TickMantissa, 1};
	return true;
}

// The close of every audit trail scenario: pull whatever this session left resting (its own liquidity, a remainder), so the next run meets a clean book, then close the binding. The mass action is session-scoped, so it touches nothing but this run's orders.
inline int CloseAuditTrailScenario(ILink3::MarketSegmentGateway& gateway, ReportPrinter& printer)
{
	if (gateway.CancelAllOrders() != 0)
		PollUntil(gateway, 15, [&printer, before = printer.Received(ILink3::OrderMassActionReport::TemplateId)] { return printer.Received(ILink3::OrderMassActionReport::TemplateId) > before; });
	std::cout << "\n(scripted steps done; leftovers pulled; closing the binding cleanly)\n";
	gateway.Disconnect("certification");
	std::cout << "\nALL STEPS COMPLETE — upload the audit trail file.\n";
	return 0;
}

// What a venue needs before the first order of an audit trail scenario: the party card settled on the segment, and the book to price against — New Release's live top of book, or on Cert the liquidity we rest ourselves. False when either could not be had.
inline bool PrepareToTradeLive(ILink3::MarketSegmentGateway& gateway, ReportPrinter& printer, const ILink3::ILink3Config& config, const RestingInstrument& instrument, LiveBook& book)
{
	if (!PollFor(gateway, PartyCardSettleSeconds))
		return false;
	if (config.Environment == ILink3::Environment::Cert)
		return RestOwnLiquidity(gateway, printer, config, instrument, book);
	book = ReadLiveBook(config.Environment, instrument, 60);
	return true;
}

// Render today's audit trail for the environment the settings name, beside its logs: <environment>/AuditTrail/<date>.csv. Returns the path written.
inline std::filesystem::path WriteTodaysAuditTrail(const ILink3::ILink3Config& config)
{
	const Tools::Timestamp today = Tools::Timestamp::UtcNow().Date();
	const std::filesystem::path directory = ILink3::GetEnvironmentDirectoryPath(config.Environment) / "AuditTrail";
	std::filesystem::create_directories(directory);
	const std::filesystem::path path = directory / (today.ToDateString() + ".csv");
	std::ofstream out(path);
	AuditTrail::AuditTrailWriter(config, AuditTrail::LoadSymbols(ILink3::FindNewestSecDefPath(config.Environment))).Write(today, out);
	return path;
}

// Run one audit trail scenario as a certification program, then write the day's CSV once the wire logger has flushed.
inline int RunAuditTrailProgram(int argc, char** argv, Scenario scenario)
{
	// Step 1: The scenario, inside the certification shell (its logger is stopped and flushed before this returns).
	const int result = RunCertProgram(argc, argv, scenario);
	if (result != 0)
		return result;

	// Step 2: The file the portal wants, from the same settings the scenario ran on.
	const ILink3::ILink3Config config = ILink3::ILink3Config::Load(argc > 1 ? argv[1] : DefaultSettingsPath);
	std::cout << "\nAudit trail for today written to " << WriteTodaysAuditTrail(config).string() << " — upload it to the portal's test case.\n";
	return 0;
}

} // namespace Cert
