// The reference exchange's order book: matching only, no I/O.
//
// Implements the matching rules and reply order in the protocol (README.md). Every
// reply goes out through a ReplySink, so the same book serves the TCP server and
// the tests, and given the same calls it always produces the same replies.
#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <map>
#include <unordered_map>
#include <vector>

#include "exchange_protocol.h"

// Identifies one client connection. The server never reuses a value, so a new
// connection can't inherit a closed one's order ids or its fills.
using SessionId = uint64_t;

class ReplySink {
public:
    virtual ~ReplySink() = default;
    // `message` is one complete protocol message of `length` bytes.
    virtual void deliver(SessionId session, const void* message, std::size_t length) = 0;
};

class OrderBook {
public:
    explicit OrderBook(ReplySink& sink) : sink_(sink) {}

    void newOrder(SessionId session, const protocol::NewOrder& msg);
    void cancel(SessionId session, const protocol::Cancel& msg);

    // For tests and shutdown statistics.
    std::size_t restingOrders() const { return index_.size(); }
    std::size_t priceLevels() const { return bids_.size() + asks_.size(); }
    uint64_t tradesExecuted() const { return next_trade_id_ - 1; }

private:
    struct RestingOrder {
        SessionId session;
        uint64_t  order_id;
        uint32_t  leaves;
    };
    // FIFO per price. A list keeps every other order's iterator valid when one is
    // removed, so fills from the front and cancels from the middle are both O(1).
    using Level = std::list<RestingOrder>;

    struct OrderKey {
        SessionId session;
        uint64_t  order_id;
        bool operator==(const OrderKey& other) const {
            return session == other.session && order_id == other.order_id;
        }
    };
    struct OrderKeyHash {
        std::size_t operator()(const OrderKey& key) const {
            return std::hash<uint64_t>{}(key.order_id * 0x9E3779B97F4A7C15ULL ^ key.session);
        }
    };
    struct Locator {
        bool            is_buy;
        int64_t         price;
        Level::iterator position;
    };

    // One trade found while matching an incoming order, reported after its ACK.
    struct Trade {
        uint64_t  trade_id;
        SessionId maker_session;
        uint64_t  maker_order_id;
        uint32_t  maker_leaves;
        int64_t   price;
        uint32_t  quantity;
        uint32_t  taker_leaves;
    };

    template <typename Levels>
    uint32_t match(Levels& opposite, bool incoming_is_buy, int64_t limit, uint32_t quantity);

    void reject(SessionId session, uint8_t reason, uint8_t rejected_type, uint64_t order_id);
    void fill(SessionId session, uint64_t order_id, const Trade& trade, uint32_t leaves);

    ReplySink& sink_;
    std::map<int64_t, Level, std::greater<int64_t>> bids_;  // best (highest) first
    std::map<int64_t, Level, std::less<int64_t>>    asks_;  // best (lowest) first
    std::unordered_map<OrderKey, Locator, OrderKeyHash> index_;
    std::vector<Trade> trades_;  // reused across orders to avoid reallocating
    uint64_t next_trade_id_ = 1;
};
