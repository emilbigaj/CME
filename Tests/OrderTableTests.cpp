// The order table's translation of CME's order states into the server's market-by-order events, offline:
//   1. a new order is an Add of its whole quantity
//   2. a smaller quantity at the same price is a Reduce by the lots taken
//   3. a larger quantity, or a new price, is a Cancel of the old state and an Add of the new
//   4. a change that leaves price and quantity as they were makes no event
//   5. a removal is a Cancel of the whole resting quantity, whatever quantity the message carries
//   6. a change to an order that rested before we joined is its arrival; a removal of one is passed over
//   7. an order still resting when the numbering comes round to its slot moves aside and is still found
//   8. a full overflow refuses the next arrival that needs it, and a cleared table takes orders again
//   9. a photo's order the table never saw is an Add, and one it knows is passed over
//  10. while tombstones are wanted, a removal leaves one and the photo cannot bring the order back
//  11. a tombstone another order's arrival displaces moves to the overflow, still stops the photo, and is swept once tombstones are no longer wanted
//
//   OrderTableTests

#include "OrderTable.hpp"

#include <cstdint>
#include <iostream>
#include <string>

namespace
{

using Mdp3::OrderEvents;
using Mdp3::OrderTable;
using Mdp3::OrderUpdateAction;
using Data::MarketByOrderAction;

int g_failures = 0;

// Report one condition; a false one fails the run.
void Check(const std::string& what, bool held)
{
	std::cout << (held ? "  ok:   " : "  FAIL: ") << what << "\n";
	if (!held)
		++g_failures;
}

// Whether one gathered event is the action, side, price and quantity expected.
bool Is(const Data::Order& order, MarketByOrderAction action, Data::Side side, int32_t ticks, int32_t quantity)
{
	return order.OrderAction() == action && order.Side() == side && order.Level.Ticks == ticks && order.Level.Quantity == quantity;
}

} // namespace

int main()
{
	OrderTable table(/*slots*/ 8, /*overflowCapacity*/ 2);
	OrderEvents events;

	std::cout << "1. a new order is an Add of its whole quantity\n";
	table.Apply(true, 100, 1, 11, 5, OrderUpdateAction::New, events);
	Check("one bid Add of 5 at 100", events.BidsCount == 1 && events.AsksCount == 0 && Is(events.Bids[0], MarketByOrderAction::Add, Data::Side::Buy, 100, 5));
	events.Clear();

	std::cout << "2. a smaller quantity at the same price is a Reduce by the lots taken\n";
	table.Apply(true, 100, 1, 11, 3, OrderUpdateAction::Update, events);
	Check("one bid Reduce by 2 at 100", events.BidsCount == 1 && Is(events.Bids[0], MarketByOrderAction::Reduce, Data::Side::Buy, 100, 2));
	events.Clear();

	std::cout << "3. a larger quantity, or a new price, is a Cancel of the old state and an Add of the new\n";
	table.Apply(true, 100, 1, 12, 7, OrderUpdateAction::Update, events);
	Check("larger: Cancel 3 at 100, Add 7 at 100", events.BidsCount == 2 && Is(events.Bids[0], MarketByOrderAction::Cancel, Data::Side::Buy, 100, 3) && Is(events.Bids[1], MarketByOrderAction::Add, Data::Side::Buy, 100, 7));
	events.Clear();
	table.Apply(true, 99, 1, 13, 4, OrderUpdateAction::Update, events);
	Check("new price: Cancel 7 at 100, Add 4 at 99", events.BidsCount == 2 && Is(events.Bids[0], MarketByOrderAction::Cancel, Data::Side::Buy, 100, 7) && Is(events.Bids[1], MarketByOrderAction::Add, Data::Side::Buy, 99, 4));
	events.Clear();

	std::cout << "4. a change that leaves price and quantity as they were makes no event\n";
	table.Apply(true, 99, 1, 14, 4, OrderUpdateAction::Update, events);
	Check("no event, one restatement", !events.Any() && table.Restatements == 1);

	std::cout << "5. a removal is a Cancel of the whole resting quantity, whatever quantity the message carries\n";
	table.Apply(false, 105, 2, 21, 6, OrderUpdateAction::New, events);
	events.Clear();
	table.Apply(false, 105, 2, 21, 0, OrderUpdateAction::Delete, events);
	Check("one ask Cancel of 6 at 105", events.AsksCount == 1 && Is(events.Asks[0], MarketByOrderAction::Cancel, Data::Side::Sell, 105, 6));
	events.Clear();
	table.Apply(false, 105, 2, 22, 0, OrderUpdateAction::Delete, events);
	Check("removed: a second removal is unknown", !events.Any() && table.UnknownDeletes == 1);
	events.Clear();

	std::cout << "6. a change to an order that rested before we joined is its arrival; a removal of one is passed over\n";
	table.Apply(false, 106, 3, 31, 9, OrderUpdateAction::Update, events);
	Check("unknown change: ask Add of 9 at 106", events.AsksCount == 1 && Is(events.Asks[0], MarketByOrderAction::Add, Data::Side::Sell, 106, 9) && table.UnknownChanges == 1);
	events.Clear();
	table.Apply(false, 107, 4, 41, 2, OrderUpdateAction::Delete, events);
	Check("unknown removal: no event, counted", !events.Any() && table.UnknownDeletes == 2);

	std::cout << "7. an order still resting when the numbering comes round to its slot moves aside and is still found\n";
	table.Apply(true, 90, 1 + 8, 51, 2, OrderUpdateAction::New, events);   // order 9 takes order 1's slot
	events.Clear();
	Check("order 1 moved to the overflow", table.Evictions == 1 && table.OverflowCount() == 1);
	table.Apply(true, 99, 1, 52, 0, OrderUpdateAction::Delete, events);
	Check("order 1 is still found: Cancel 4 at 99", events.BidsCount == 1 && Is(events.Bids[0], MarketByOrderAction::Cancel, Data::Side::Buy, 99, 4) && table.OverflowCount() == 0);
	events.Clear();
	table.Apply(true, 90, 9, 53, 0, OrderUpdateAction::Delete, events);
	Check("order 9 is found in its slot: Cancel 2 at 90", events.BidsCount == 1 && Is(events.Bids[0], MarketByOrderAction::Cancel, Data::Side::Buy, 90, 2));
	events.Clear();

	std::cout << "8. a full overflow refuses the next arrival that needs it, and a cleared table takes orders again\n";
	bool refused = false;
	for (uint64_t orderId = 100; orderId < 140 && !refused; ++orderId)
	{
		refused = !table.Apply(true, 90, orderId, orderId, 1, OrderUpdateAction::New, events);
		events.Clear();
	}
	Check("refused once 8 slots and 2 overflow hold orders (" + std::to_string(table.OverflowCount()) + " in the overflow)", refused && table.OverflowCount() == 2);
	table.Clear();
	Check("cleared, it takes an order again", table.Apply(true, 90, 200, 1, 1, OrderUpdateAction::New, events) && table.OverflowCount() == 0);
	events.Clear();

	OrderTable seeded(/*slots*/ 8, /*overflowCapacity*/ 2);
	seeded.SetTombstoning(true);
	std::cout << "9. a photo's order the table never saw is an Add, and one it knows is passed over\n";
	seeded.Apply(true, 100, 1, 11, 5, OrderUpdateAction::New, events);
	events.Clear();
	seeded.Seed(true, 100, 1, 11, 9, events);
	Check("known: no event", !events.Any() && seeded.SeedsKnown == 1);
	seeded.Seed(false, 105, 2, 21, 3, events);
	Check("never seen: ask Add of 3 at 105", events.AsksCount == 1 && Is(events.Asks[0], MarketByOrderAction::Add, Data::Side::Sell, 105, 3) && seeded.SeededOrders == 1);
	events.Clear();

	std::cout << "10. while tombstones are wanted, a removal leaves one and the photo cannot bring the order back\n";
	seeded.Apply(true, 100, 1, 12, 0, OrderUpdateAction::Delete, events);
	Check("a known removal: Cancel 5 at 100", events.BidsCount == 1 && Is(events.Bids[0], MarketByOrderAction::Cancel, Data::Side::Buy, 100, 5));
	events.Clear();
	seeded.Seed(true, 100, 1, 11, 5, events);
	Check("the photo's older state of it: no event", !events.Any() && seeded.SeedsKnown == 2);
	seeded.Apply(false, 106, 3, 31, 0, OrderUpdateAction::Delete, events);
	seeded.Seed(false, 106, 3, 31, 4, events);
	Check("an unknown removal, then the photo of it: no event", !events.Any() && seeded.UnknownDeletes == 1 && seeded.SeedsKnown == 3);

	std::cout << "11. a tombstone another order's arrival displaces moves to the overflow, still stops the photo, and is swept once tombstones are no longer wanted\n";
	seeded.Apply(true, 90, 1 + 8, 51, 1, OrderUpdateAction::New, events);   // order 9 takes the slot holding order 1's tombstone
	events.Clear();
	Check("order 1's tombstone moved to the overflow", seeded.OverflowCount() == 1);
	seeded.Seed(true, 100, 1, 11, 5, events);
	Check("the photo of order 1: still no event", !events.Any() && seeded.SeedsKnown == 4);
	seeded.SetTombstoning(false);
	Check("swept: the overflow is empty", seeded.OverflowCount() == 0);
	seeded.Apply(false, 105, 2, 22, 0, OrderUpdateAction::Delete, events);
	events.Clear();
	seeded.Seed(false, 105, 2, 21, 3, events);
	Check("no tombstone wanted: a removed order is unknown again", events.AsksCount == 1 && Is(events.Asks[0], MarketByOrderAction::Add, Data::Side::Sell, 105, 3));

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
