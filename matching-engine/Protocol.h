#pragma once
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>

struct OrderMessage {
    uint64_t order_id;      // 8
    uint64_t timestamp_ns;  // 8
    double   price;         // 8
    uint32_t qty;           // 4
    uint8_t  side;          // 1 ('B'=66, 'S'=83)
    uint8_t  padding[3];    // Explicit wire padding to 32 bytes
};

static_assert(sizeof(OrderMessage) == 32, "OrderMessage wire frame must be 32 bytes");
static_assert(offsetof(OrderMessage, side) == 28, "OrderMessage side offset must match bot protocol");

enum class OrderSide { Buy, Sell, Invalid };

// The SDK and bot fleet send 1/2; the ASCII forms are accepted for hand-written clients.
inline OrderSide parseSide(uint8_t side) {
    switch (side) {
        case 1: case 'B': case 'b': return OrderSide::Buy;
        case 2: case 'S': case 's': return OrderSide::Sell;
        default:                    return OrderSide::Invalid;
    }
}

// Rejects frames the book cannot hold safely. A NaN price breaks the strict weak
// ordering std::map relies on (undefined behaviour), a zero quantity produces
// empty trades, and Order stores quantity as int, so anything above INT_MAX
// would turn negative. Id 0 is rejected because the scorer treats it as a
// disqualifying error, and it is better refused at the door than scored.
inline bool isValidOrder(const OrderMessage& msg) {
    return parseSide(msg.side) != OrderSide::Invalid
        && std::isfinite(msg.price) && msg.price > 0.0
        && msg.qty > 0
        && msg.qty <= static_cast<uint32_t>(std::numeric_limits<int>::max())
        && msg.order_id != 0;
}
