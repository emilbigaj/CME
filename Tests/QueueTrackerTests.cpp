// The queue tracker against the feed as CME actually sends it, offline. A replace to a new price is
// one order update at the new price with a new priority (not a delete and a new), and an order
// leaving our price the same way shows at our price only as a smaller level total. Production broke
// on both: our own arrival was never recognised, and orders joining behind were counted ahead. The
// checks: our arrival from a new or an update, behind exact through joins, resizes, re-queues and
// moves away, ahead = level − ours − behind through invisible moves at the front, the
// acknowledgment arriving before or after our arrival on the feed, a refused replace changing
// nothing, a replace the feed shows before the send was even noted, a packet gap, a withheld book,
// a replace sent before the create's acknowledgment (refused, and accepted with the feed first),
// an order never pre-armed, exhausted slots, our own delete ahead of the done state, and stale
// acknowledgments or stale feed events that must not move the slot.
// The recording-driven battery is QueueReplay (Tests/QueueReplayTests.cpp).
//
//   QueueTrackerTests

#include "QueueTracker.hpp"

#include <cstdint>
#include <cstring>
#include <iostream>
#include <span>
#include <string>

static int g_failures = 0;

// One named check; prints the values and counts a mismatch.
static void CheckEqual(const std::string& what, int64_t actual, int64_t expected)
{
	std::cout << (actual == expected ? "  ok:   " : "  FAIL: ") << what << " = " << actual << (actual == expected ? "" : ", expected " + std::to_string(expected)) << "\n";
	if (actual != expected)
		++g_failures;
}

// A tracker wired to a one-instrument book whose level total and visibility the test sets directly.
struct Harness
{
	static constexpr int32_t SecurityId = 42001154;   // METV6
	static constexpr int32_t Price = 4806;
	static constexpr int32_t OtherPrice = 4807;
	static constexpr uint64_t ClientOrderId = 77;
	static constexpr uint64_t ExchangeOrderId = 7428372078338;

	Mdp3::QueueTracker Tracker;
	int32_t Level = 0;             // the level total the book shows at our price (ours included once we rest there)
	bool Visible = true;
	int32_t Published = -100;      // the last quantities the tracker published
	int32_t PublishedBehind = -100;
	uint64_t Now = 1000;           // the match-engine clock: each feed event advances it; an acknowledgment carries the time of the event it answers
	int32_t CommandQuantity = 1;   // the size a command carries (our remaining quantity on an acknowledgment)

	Harness()
	{
		Tracker.ReadLevelQuantity = [this](int32_t, bool, int32_t ticks) { return ticks == Price ? Level : 0; };
		Tracker.IsPriceVisible = [this](int32_t, bool, int32_t) { return Visible; };
		Tracker.OnQuantityAhead = [this](uint64_t, int32_t quantityAhead, int32_t quantityBehind) { Published = quantityAhead; PublishedBehind = quantityBehind; };
	}

	// A lifecycle command; an acknowledgment answers the latest feed event unless given an older time.
	void Command(Mdp3::QueueTracker::CommandKind kind, int32_t ticks = Price, uint64_t exchangeTime = 0)
	{
		Mdp3::QueueTracker::Command command;
		command.Kind = kind;
		command.IsBid = 1;   // a buy, as in production
		command.SecurityID = SecurityId;
		command.Ticks = ticks;
		command.Quantity = CommandQuantity;
		command.ClientOrderId = ClientOrderId;
		command.ExchangeOrderID = ExchangeOrderId;
		command.ExchangeTime = exchangeTime == 0 ? Now : exchangeTime;
		Tracker.Apply(command);
	}

	// One order event, then the batch end that settles it.
	void Event(uint64_t orderId, uint64_t priority, int32_t quantity, Mdp3::OrderUpdateAction action, int32_t level, int32_t ticks = Price)
	{
		Tracker.OnOrderEvent(SecurityId, /*isBid*/ true, ticks, orderId, priority, quantity, action, ++Now);
		Level = level;
		Tracker.OnEndOfEvent();
	}

	// The level moved with no order event at our price (an order there changed price: CME names it only at its new price).
	void LevelOnly(int32_t level)
	{
		Level = level;
		Tracker.OnEndOfEvent();
	}

	void CheckAddsUp(const std::string& what)
	{
		CheckEqual(what + ": ahead + ours + behind = the level", Published + 1 + PublishedBehind, Level);
	}
};

int main()
{
	using Kind = Mdp3::QueueTracker::CommandKind;
	using Action = Mdp3::OrderUpdateAction;

	// Step 0: The wire reader of the order-id group. CME frames it with the eight-byte groupSize8Byte header (the count in the last byte); read
	// with the three-byte header the count is a pad byte, zero, and no order event ever reaches the tracker — the production blind spot.
	std::cout << "Template 46 order-id group under its eight-byte header:\n";
	{
		uint8_t message[11 + 3 + 32 + 8 + 24] = {};                    // root block, level group (3-byte header), order group (8-byte header)
		message[11] = 32; message[13] = 1;                               // one 32-byte level entry
		const uint8_t level[32] = {0x00, 0x28, 0xed, 0xe6, 0x18, 0xdb, 0x00, 0x00, 84, 0, 0, 0, 0x02, 0xe3, 0x80, 0x02, 0, 0, 0, 0, 5, 0, 0, 0, 1, 1, '0'};   // 240900000000000, size 84, 42001154, 5 orders, level 1, Change, Bid
		std::memcpy(message + 14, level, sizeof(level));
		const uint8_t orderGroup[8 + 24] = {0x18, 0, 0, 0, 0, 0, 0, 0x01,                                    // captured: blockLength 24, numInGroup 1 at byte 7
		                                    0x30, 0x46, 0x99, 0x8d, 0xc1, 0x06, 0, 0, 0x32, 0x97, 0x90, 0x4a, 0xb5, 0x01, 0, 0, 1, 0, 0, 0, 1, 1, 0, 0};
		std::memcpy(message + 46, orderGroup, sizeof(orderGroup));
		const Mdp3::MDIncrementalRefreshBook& book = *reinterpret_cast<const Mdp3::MDIncrementalRefreshBook*>(message);
		Mdp3::MDIncrementalRefreshBookGroups groups = Mdp3::MDIncrementalRefreshBookGroups::Of(book);
		CheckEqual("level entries", groups.NoMDEntries().Count(), 1);
		CheckEqual("level price", groups.NoMDEntries()[0].MDEntryPx.Mantissa, 240900000000000LL);
		CheckEqual("level security", groups.NoMDEntries()[0].SecurityID, 42001154);
		CheckEqual("level is a bid", static_cast<int64_t>(groups.NoMDEntries()[0].MDEntryType), static_cast<int64_t>(Mdp3::MDEntryTypeBook::Bid));
		CheckEqual("order entries", groups.NoOrderIDEntries().Count(), 1);
		CheckEqual("order id", static_cast<int64_t>(groups.NoOrderIDEntries()[0].OrderID), 7428374087216);
		CheckEqual("priority", static_cast<int64_t>(groups.NoOrderIDEntries()[0].MDOrderPriority), 1878151698226);
		CheckEqual("reference", groups.NoOrderIDEntries()[0].ReferenceID, 1);
		CheckEqual("action is Update", static_cast<int64_t>(groups.NoOrderIDEntries()[0].OrderUpdateAction), static_cast<int64_t>(Action::Update));
	}

	// Step 1: The production sequence. The order rests one tick away, then is replaced to our price: on the feed that is an update at the new
	// price with a new priority. An order that got there between the send and our arrival is ahead; everything that joins later is behind.
	std::cout << "Replace to a new price (an update on the feed), then the queue moving around us:\n";
	{
		Harness harness;
		harness.Command(Kind::PreArm, Harness::OtherPrice);
		harness.Tracker.OnOrderEvent(Harness::SecurityId, true, Harness::OtherPrice, Harness::ExchangeOrderId, 1000, 1, Action::New, ++harness.Now);
		harness.Command(Kind::Arm, Harness::OtherPrice);

		harness.Level = 99;
		harness.Command(Kind::PreArm);                                            // the replace to our price
		harness.Event(9001, 4000, 5, Action::New, 104);                           // joins before our replace lands: ahead
		harness.Event(Harness::ExchangeOrderId, 5000, 1, Action::Update, 105);   // our arrival
		harness.Command(Kind::Arm);
		CheckEqual("armed: all 104 others ahead", harness.Published, 104);
		CheckEqual("nobody behind", harness.PublishedBehind, 0);

		harness.Event(9002, 6000, 40, Action::New, 145);
		CheckEqual("40 joining leave ahead alone", harness.Published, 104);
		CheckEqual("and are behind", harness.PublishedBehind, 40);

		harness.Event(9002, 6100, 40, Action::Update, 105, Harness::OtherPrice);   // the 40 move one tick away (named only at the new price)
		CheckEqual("the 40 moved away: behind empties", harness.PublishedBehind, 0);
		CheckEqual("ahead unchanged", harness.Published, 104);

		harness.Event(8000, 6200, 10, Action::Update, 105, Harness::OtherPrice);   // an order ahead moves away: its event is at the other price...
		harness.LevelOnly(95);                                                       // ...ours just shrinks
		CheckEqual("an order ahead moved away unseen: ahead follows the level", harness.Published, 94);

		harness.Event(9003, 7000, 10, Action::New, 105);
		harness.Event(9003, 7000, 4, Action::Update, 99);                         // an order behind reduces (keeps its priority)
		CheckEqual("behind follows a resize", harness.PublishedBehind, 4);
		harness.Event(9003, 8000, 12, Action::Update, 107);                       // it grows (re-queues, new priority): still behind
		CheckEqual("behind follows a re-queue", harness.PublishedBehind, 12);
		CheckEqual("ahead untouched by either", harness.Published, 94);
		harness.Event(9003, 8000, 12, Action::Delete, 95);
		CheckEqual("behind follows a delete", harness.PublishedBehind, 0);

		harness.LevelOnly(85);                                                       // 10 trade at the front
		CheckEqual("trades at the front", harness.Published, 84);
		harness.CheckAddsUp("after it all");
	}

	// Step 2: A new order whose arrival reaches the feed before the acknowledgment names it: found among the arrivals collected since the send.
	std::cout << "Create, feed before the acknowledgment:\n";
	{
		Harness harness;
		harness.Level = 30;
		harness.Command(Kind::PreArm);
		harness.Event(7001, 100, 3, Action::New, 33);
		harness.Event(Harness::ExchangeOrderId, 200, 1, Action::New, 34);   // ours, id not yet known
		harness.Event(7002, 300, 6, Action::New, 40);
		harness.Command(Kind::Arm);
		CheckEqual("ahead: the 30 plus the 3 that beat us", harness.Published, 33);
		CheckEqual("behind: the 6 after us", harness.PublishedBehind, 6);
		harness.CheckAddsUp("create");
	}

	// Step 3: The acknowledgment before our arrival on the feed: everyone at the level is ahead until we appear.
	std::cout << "Create, acknowledgment before the feed:\n";
	{
		Harness harness;
		harness.Level = 30;
		harness.Command(Kind::PreArm);
		harness.Command(Kind::Arm);
		CheckEqual("acknowledged, feed still on its way: counted inside the level, so 29 others", harness.Published, 29);
		harness.Event(Harness::ExchangeOrderId, 500, 1, Action::New, 31);
		CheckEqual("arrived: still 30 ahead", harness.Published, 30);
		harness.Event(7003, 600, 2, Action::New, 33);
		CheckEqual("2 join behind", harness.PublishedBehind, 2);
		harness.CheckAddsUp("ack first");
	}

	// Step 4: Our own re-queue seen on the feed (a new priority at the same price): we are at the back again.
	std::cout << "Own re-queue on the feed:\n";
	{
		Harness harness;
		harness.Level = 10;
		harness.Command(Kind::PreArm);
		harness.Event(Harness::ExchangeOrderId, 100, 1, Action::New, 11);
		harness.Command(Kind::Arm);
		harness.Event(7004, 200, 20, Action::New, 31);
		CheckEqual("20 behind", harness.PublishedBehind, 20);
		harness.Event(Harness::ExchangeOrderId, 300, 1, Action::Update, 31);
		CheckEqual("re-queued: nobody behind", harness.PublishedBehind, 0);
		CheckEqual("all 30 others ahead", harness.Published, 30);
	}

	// Step 5: Below the visible window there is no level total: ahead is unknown, behind still exact; the level appearing fixes ahead.
	std::cout << "Below the visible window:\n";
	{
		Harness harness;
		harness.Visible = false;
		harness.Command(Kind::PreArm);
		harness.Event(Harness::ExchangeOrderId, 100, 1, Action::New, 0);
		harness.Command(Kind::Arm);
		CheckEqual("ahead unknown", harness.Published, Mdp3::QueueTracker::UnknownQuantityAhead);
		harness.Event(7005, 200, 5, Action::New, 0);
		CheckEqual("behind exact meanwhile", harness.PublishedBehind, 5);
		harness.Visible = true;
		harness.LevelOnly(50);
		CheckEqual("the level appears: ahead = 50 - 1 - 5", harness.Published, 44);
	}

	// Step 6: A replace CME refuses: the feed shows nothing, the order rests where it was with everything it knew; the re-arm at the acked price changes nothing.
	std::cout << "Refused replace:\n";
	{
		Harness harness;
		harness.Level = 10;
		harness.Command(Kind::PreArm);
		harness.Event(Harness::ExchangeOrderId, 100, 1, Action::New, 11);
		harness.Command(Kind::Arm);
		harness.Event(7006, 200, 20, Action::New, 31);
		CheckEqual("resting with 20 behind", harness.PublishedBehind, 20);
		harness.Command(Kind::PreArm, Harness::OtherPrice);   // the replace goes out...
		harness.Command(Kind::PreArm);                        // ...is refused: re-armed at the acked price
		harness.Command(Kind::Arm);
		harness.LevelOnly(31);
		CheckEqual("ahead unchanged", harness.Published, 10);
		CheckEqual("behind unchanged", harness.PublishedBehind, 20);
	}

	// Step 7: The feed shows our replace landing before the send was noted (the command queue drained a packet late): the slot follows our order.
	std::cout << "Replace seen on the feed first:\n";
	{
		Harness harness;
		harness.Level = 10;
		harness.Command(Kind::PreArm);
		harness.Event(Harness::ExchangeOrderId, 100, 1, Action::New, 11);
		harness.Command(Kind::Arm);
		harness.Event(7007, 200, 20, Action::New, 31);
		harness.Tracker.OnOrderEvent(Harness::SecurityId, true, Harness::OtherPrice, Harness::ExchangeOrderId, 900, 1, Action::Update, ++harness.Now);   // we land one tick away
		harness.Level = 30;                                                                                                                   // the old price without us
		harness.Tracker.OnEndOfEvent();
		CheckEqual("followed to the other price: nothing behind", harness.PublishedBehind, 0);
		CheckEqual("the other price is not shown: ahead unknown", harness.Published, Mdp3::QueueTracker::UnknownQuantityAhead);
		harness.Command(Kind::PreArm, Harness::OtherPrice);   // the send is noted late: nothing to do
		harness.Command(Kind::Arm, Harness::OtherPrice);
		CheckEqual("still nothing behind", harness.PublishedBehind, 0);
	}

	// Step 8: A packet gap: the events of the gap are lost, so the set is dropped — everyone else ahead — until our order is next seen, which re-anchors it.
	std::cout << "Packet gap while resting:\n";
	{
		Harness harness;
		harness.Level = 10;
		harness.Command(Kind::PreArm);
		harness.Event(Harness::ExchangeOrderId, 100, 1, Action::New, 11);
		harness.Command(Kind::Arm);
		harness.Event(7008, 200, 20, Action::New, 31);
		CheckEqual("20 behind before the gap", harness.PublishedBehind, 20);
		harness.Tracker.OnStale(Harness::SecurityId);
		harness.LevelOnly(31);
		CheckEqual("after the gap: nobody known behind", harness.PublishedBehind, 0);
		CheckEqual("everyone else ahead", harness.Published, 30);
		CheckEqual("one reset counted", static_cast<int64_t>(harness.Tracker.Resets), 1);
		harness.Event(Harness::ExchangeOrderId, 100, 1, Action::Update, 31);   // our reduce acknowledged on the feed: the anchor again
		harness.Event(7009, 300, 5, Action::New, 36);
		CheckEqual("re-anchored: a new joiner is behind", harness.PublishedBehind, 5);
		CheckEqual("ahead = level - ours - behind", harness.Published, 30);
	}

	// Step 9: A batch whose event straddles into the next packet withholds our instrument's book: no settle against the stale level.
	std::cout << "Book withheld for a straddling event:\n";
	{
		Harness harness;
		harness.Level = 10;
		harness.Command(Kind::PreArm);
		harness.Event(Harness::ExchangeOrderId, 100, 1, Action::New, 11);
		harness.Command(Kind::Arm);
		CheckEqual("resting", harness.Published, 10);
		harness.Tracker.OnOrderEvent(Harness::SecurityId, true, Harness::Price, 7010, 200, 40, Action::New, ++harness.Now);   // joins behind, event not closed
		const int32_t withheld[1] = {Harness::SecurityId};
		harness.Tracker.OnEndOfEvent(std::span<const int32_t>(withheld, 1));                           // the book still says 11
		CheckEqual("not settled: behind unchanged", harness.PublishedBehind, 0);
		harness.LevelOnly(51);                                                                               // the next batch closes it
		CheckEqual("settled: 40 behind", harness.PublishedBehind, 40);
		CheckEqual("ahead still 10", harness.Published, 10);
	}

	// Step 10: A replace sent before the create's acknowledgment, then refused: the acknowledgment's price re-seats the slot where the order rests.
	std::cout << "Replace before the create's acknowledgment, refused:\n";
	{
		Harness harness;
		harness.Level = 10;
		harness.Command(Kind::PreArm);                        // create at Price
		harness.Command(Kind::PreArm, Harness::OtherPrice);   // replaced before the acknowledgment: the slot was moved
		harness.Command(Kind::Arm);                           // the create's acknowledgment: at Price
		harness.LevelOnly(11);
		CheckEqual("re-seated at the acked price: everyone else ahead", harness.Published, 10);
		CheckEqual("one re-seat counted", static_cast<int64_t>(harness.Tracker.Reseats), 1);
		harness.Command(Kind::Arm);                           // the refused replace re-arms at the acked price: nothing changes
		CheckEqual("still one re-seat", static_cast<int64_t>(harness.Tracker.Reseats), 1);
		harness.Event(Harness::ExchangeOrderId, 100, 1, Action::New, 11);   // our arrival, late on the feed
		harness.Event(7011, 200, 3, Action::New, 14);
		CheckEqual("anchored: 3 behind", harness.PublishedBehind, 3);
	}

	// Step 11: An order working across a restart (never pre-armed) is tracked from its first acknowledgment, conservatively.
	std::cout << "Acknowledgment without a pre-arm:\n";
	{
		Harness harness;
		harness.Level = 25;
		harness.Command(Kind::Arm);
		CheckEqual("claimed: everyone else ahead", harness.Published, 24);
		CheckEqual("nobody known behind", harness.PublishedBehind, 0);
		harness.Event(Harness::ExchangeOrderId, 100, 1, Action::Update, 25);   // a reduce of ours shows our priority
		harness.Event(7012, 200, 4, Action::New, 29);
		CheckEqual("anchored: 4 behind", harness.PublishedBehind, 4);
	}

	// Step 12: More working orders than slots: the extra one publishes unknown rather than keeping the hub's in-flight seed.
	std::cout << "Slots exhausted:\n";
	{
		Harness harness;
		harness.Level = 10;
		for (uint64_t clientOrderId = 1000; clientOrderId < 1064; ++clientOrderId)
		{
			Mdp3::QueueTracker::Command command;
			command.Kind = Kind::PreArm;
			command.IsBid = 1;
			command.SecurityID = Harness::SecurityId;
			command.Ticks = Harness::Price;
			command.Quantity = 1;
			command.ClientOrderId = clientOrderId;
			harness.Tracker.Apply(command);
		}
		harness.Command(Kind::PreArm);
		CheckEqual("the 65th publishes unknown ahead", harness.Published, Mdp3::QueueTracker::UnknownQuantityAhead);
		CheckEqual("and unknown behind", harness.PublishedBehind, Mdp3::QueueTracker::UnknownQuantityAhead);
		CheckEqual("one slot overflow counted", static_cast<int64_t>(harness.Tracker.SlotOverflows), 1);
	}

	// Step 13: Our own delete on the feed (a fill or cancel) before the done state frees the slot: nothing of ours rests, the numbers stay exact.
	std::cout << "Own delete before the done state:\n";
	{
		Harness harness;
		harness.Level = 10;
		harness.Command(Kind::PreArm);
		harness.Event(Harness::ExchangeOrderId, 100, 1, Action::New, 11);
		harness.Command(Kind::Arm);
		harness.Event(7013, 200, 20, Action::New, 31);
		harness.Event(Harness::ExchangeOrderId, 100, 1, Action::Delete, 30);
		CheckEqual("ahead of where we were", harness.Published, 10);
		CheckEqual("behind unchanged", harness.PublishedBehind, 20);
		harness.Command(Kind::Disarm);
		CheckEqual("slot freed", harness.Tracker.HasOrders() ? 1 : 0, 0);
	}

	// Step 14: Two replaces in flight: the first's acknowledgment lands after the feed showed the second landing. An acknowledgment older than our
	// last own event cannot move the slot; one newer than it can.
	std::cout << "Stale acknowledgment after a newer move:\n";
	{
		Harness harness;
		harness.Level = 10;
		harness.Command(Kind::PreArm);
		harness.Event(Harness::ExchangeOrderId, 100, 1, Action::New, 11);
		harness.Command(Kind::Arm);
		harness.Event(Harness::ExchangeOrderId, 200, 1, Action::Update, 0, Harness::OtherPrice);   // the first replace lands one tick away
		const uint64_t firstLanding = harness.Now;
		harness.Event(Harness::ExchangeOrderId, 300, 1, Action::Update, 11);                       // the second brings us back
		harness.Event(7014, 400, 6, Action::New, 17);
		CheckEqual("back at our price with 6 behind", harness.PublishedBehind, 6);
		harness.Command(Kind::Arm, Harness::OtherPrice, firstLanding);                              // the first replace's acknowledgment, late
		harness.LevelOnly(17);
		CheckEqual("the stale acknowledgment did not move the slot", harness.PublishedBehind, 6);
		CheckEqual("no re-seat counted", static_cast<int64_t>(harness.Tracker.Reseats), 0);
		harness.Command(Kind::Arm, Harness::OtherPrice, harness.Now + 1);                           // a newer acknowledgment at the other price (a move the feed never showed)
		harness.LevelOnly(16);
		CheckEqual("the newer acknowledgment re-seated the slot: nobody known behind", harness.PublishedBehind, 0);
		CheckEqual("one re-seat counted", static_cast<int64_t>(harness.Tracker.Reseats), 1);
	}

	// Step 15: Two reduces in flight, the first's acknowledgment after the feed showed both: a stale acknowledgment brings a stale size too.
	std::cout << "Stale acknowledgment's size:\n";
	{
		Harness harness;
		harness.Level = 20;
		harness.CommandQuantity = 10;
		harness.Command(Kind::PreArm);
		harness.Event(Harness::ExchangeOrderId, 100, 10, Action::New, 30);
		harness.Command(Kind::Arm);
		harness.Event(7015, 200, 4, Action::New, 34);
		CheckEqual("10 lots resting, 20 ahead, 4 behind", harness.Published, 20);
		harness.Event(Harness::ExchangeOrderId, 100, 8, Action::Update, 32);    // reduce to 8
		const uint64_t firstReduce = harness.Now;
		harness.Event(Harness::ExchangeOrderId, 100, 5, Action::Update, 29);    // reduce to 5
		CheckEqual("5 lots resting: still 20 ahead", harness.Published, 20);
		harness.CommandQuantity = 8;
		harness.Command(Kind::Arm, Harness::Price, firstReduce);                // the first reduce's acknowledgment, late
		harness.LevelOnly(29);
		CheckEqual("the stale size is ignored: still 20 ahead", harness.Published, 20);
		harness.CommandQuantity = 5;
		harness.Command(Kind::Arm);                                              // the second's, current
		harness.LevelOnly(29);
		CheckEqual("the current size agrees: 20 ahead", harness.Published, 20);
		CheckEqual("4 behind throughout", harness.PublishedBehind, 4);
	}

	// Step 16: A new order replaced before its acknowledgment, the feed ahead of both acknowledgments: our arrival was collected without a
	// name and then left for the other price; the acknowledgment finds the departure and the slot follows it there.
	std::cout << "Replaced before the create's acknowledgment, feed first:\n";
	{
		Harness harness;
		harness.Level = 10;
		harness.Command(Kind::PreArm);
		harness.Event(Harness::ExchangeOrderId, 100, 1, Action::New, 11);                           // our arrival, id unknown
		harness.Event(Harness::ExchangeOrderId, 300, 1, Action::Update, 10, Harness::OtherPrice);   // our replace lands one tick away, id still unknown
		const uint64_t landed = harness.Now;
		harness.Tracker.ReadLevelQuantity = [](int32_t, bool, int32_t ticks) { return ticks == Harness::OtherPrice ? 41 : 10; };
		harness.Command(Kind::Arm);                                                                  // the create's acknowledgment (at Price, older than the landing)
		CheckEqual("followed the departure: 40 others ahead at the other price", harness.Published, 40);
		CheckEqual("one move counted", static_cast<int64_t>(harness.Tracker.Moves), 1);
		harness.Event(7016, 400, 7, Action::New, 48, Harness::OtherPrice);
		CheckEqual("a joiner there is behind", harness.PublishedBehind, 7);
		harness.Command(Kind::Arm, Harness::OtherPrice, landed);                                     // the replace's acknowledgment: already there
		CheckEqual("no re-seat", static_cast<int64_t>(harness.Tracker.Reseats), 0);
		CheckEqual("still 7 behind", harness.PublishedBehind, 7);
	}

	// Step 17: Two replaces whose acknowledgments both drain before the feed catches up: the feed's first landing is older than the seat and cannot drag the slot back.
	std::cout << "Feed older than the acknowledgment that seated the slot:\n";
	{
		Harness harness;
		harness.Level = 10;
		harness.Command(Kind::PreArm);
		harness.Event(Harness::ExchangeOrderId, 100, 1, Action::New, 11);
		harness.Command(Kind::Arm);
		const uint64_t firstLanding = harness.Now + 1, secondLanding = harness.Now + 2;
		harness.Command(Kind::Arm, Harness::OtherPrice, firstLanding);     // the first replace's acknowledgment: away
		harness.Command(Kind::Arm, Harness::Price, secondLanding);         // the second's: back
		CheckEqual("two re-seats", static_cast<int64_t>(harness.Tracker.Reseats), 2);
		harness.Tracker.OnOrderEvent(Harness::SecurityId, true, Harness::OtherPrice, Harness::ExchangeOrderId, 300, 1, Action::Update, firstLanding);   // the feed's first landing, late
		harness.LevelOnly(11);
		CheckEqual("the slot stays at our price: 10 ahead", harness.Published, 10);
		CheckEqual("no move counted", static_cast<int64_t>(harness.Tracker.Moves), 0);
		harness.Tracker.OnOrderEvent(Harness::SecurityId, true, Harness::Price, Harness::ExchangeOrderId, 500, 1, Action::Update, secondLanding);       // the second landing anchors us
		harness.Event(7017, 600, 2, Action::New, 13);
		CheckEqual("anchored: 2 behind", harness.PublishedBehind, 2);
	}

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
