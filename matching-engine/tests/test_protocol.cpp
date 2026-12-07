// Regression tests for inbound order validation (Protocol.h).
//
// The gateway used to forward every 32-byte frame straight into the book. A NaN
// price is undefined behaviour as a std::map key, a zero quantity produces empty
// trades, a quantity above INT_MAX turns negative once stored in Order, and any
// unrecognised side byte was silently treated as a sell.
//
// Build and run:
//   g++ -std=c++17 -I matching-engine matching-engine/tests/test_protocol.cpp -o /tmp/test_protocol
//   /tmp/test_protocol

#include <cassert>
#include <climits>
#include <initializer_list>
#include <iostream>
#include <limits>

#include "../Protocol.h"

namespace {

OrderMessage validOrder() {
    OrderMessage msg{};
    msg.order_id = 42;
    msg.timestamp_ns = 1;
    msg.price = 100.5;
    msg.qty = 10;
    msg.side = 1;
    return msg;
}

void acceptsWhatTheShippedClientsSend() {
    // sandbox_sdk.py and bot-fleet/main.py both encode BUY as 1 and SELL as 2.
    OrderMessage buy = validOrder();
    OrderMessage sell = validOrder();
    sell.side = 2;
    assert(isValidOrder(buy) && parseSide(buy.side) == OrderSide::Buy);
    assert(isValidOrder(sell) && parseSide(sell.side) == OrderSide::Sell);

    for (uint8_t side : std::initializer_list<uint8_t>{'B', 'b'}) assert(parseSide(side) == OrderSide::Buy);
    for (uint8_t side : std::initializer_list<uint8_t>{'S', 's'}) assert(parseSide(side) == OrderSide::Sell);
}

void rejectsUnknownSides() {
    // Previously anything that was not a buy code fell through to "sell".
    for (uint8_t side : std::initializer_list<uint8_t>{0, 3, 'X', 255}) {
        OrderMessage msg = validOrder();
        msg.side = side;
        assert(!isValidOrder(msg) && "unknown side byte must not become a sell");
    }
}

void rejectsPricesTheBookCannotOrder() {
    const double bad[] = {
        std::numeric_limits<double>::quiet_NaN(),
        std::numeric_limits<double>::infinity(),
        -std::numeric_limits<double>::infinity(),
        0.0,
        -1.0,
    };
    for (double price : bad) {
        OrderMessage msg = validOrder();
        msg.price = price;
        assert(!isValidOrder(msg));
    }
}

void rejectsQuantitiesThatDoNotFitAnOrder() {
    OrderMessage zero = validOrder();
    zero.qty = 0;
    assert(!isValidOrder(zero));

    OrderMessage largest = validOrder();
    largest.qty = static_cast<uint32_t>(INT_MAX);
    assert(isValidOrder(largest) && "INT_MAX still fits Order::quantity");

    OrderMessage overflow = validOrder();
    overflow.qty = static_cast<uint32_t>(INT_MAX) + 1u;
    assert(!isValidOrder(overflow) && "would wrap negative in Order::quantity");
}

void rejectsZeroOrderId() {
    OrderMessage msg = validOrder();
    msg.order_id = 0;
    assert(!isValidOrder(msg));
}

}  // namespace

int main() {
    acceptsWhatTheShippedClientsSend();
    rejectsUnknownSides();
    rejectsPricesTheBookCannotOrder();
    rejectsQuantitiesThatDoNotFitAnOrder();
    rejectsZeroOrderId();
    std::cout << "order validation: all tests passed\n";
    return 0;
}
