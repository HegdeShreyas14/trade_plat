// Per-session bookkeeping for the load generator: what was sent, what came back,
// how long it took, and whether the replies are consistent with the protocol.
//
// The checks are the ones a client can make without knowing the rest of the
// book: replies arrive once each and in order, fills never exceed what is left
// of an order, trades happen at or inside the order's limit, and so on. Whether
// the exchange matched *correctly* is the correctness replay's job, not this.
#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <string>
#include <vector>

#include "exchange_protocol.h"

// Problems found in an exchange's replies, by kind, with a few examples.
struct Violations {
    std::map<std::string, uint64_t> counts;
    std::vector<std::string> examples;
    static constexpr std::size_t kMaxExamples = 20;

    void add(const std::string& kind, const std::string& detail);
    uint64_t total() const;
    void merge(const Violations& other);
};

// One side of a trade, as a session saw it. Both sides must agree.
struct FillRecord {
    uint64_t trade_id;
    int64_t  price;
    uint32_t quantity;
};

// Latencies in nanoseconds, for replies that arrive after measurement starts.
struct LatencyLog {
    int64_t measure_from_ns = 0;
    std::vector<int64_t> order;          // NEW_ORDER scheduled send -> ACK/REJECT
    std::vector<int64_t> order_service;  // NEW_ORDER actual send   -> ACK/REJECT
    std::vector<int64_t> cancel;         // CANCEL scheduled send   -> CANCELLED/REJECT
    std::vector<int64_t> send_lag;       // actual send - scheduled send
};

class Tracker {
public:
    Tracker(Violations& violations, std::vector<FillRecord>& fills, LatencyLog& latency)
        : violations_(violations), fills_(fills), latency_(latency) {}

    // Record a NEW_ORDER about to be sent; returns the order id to put in it.
    uint64_t sentNewOrder(uint8_t side, int64_t price, uint32_t quantity,
                          int64_t scheduled_ns, int64_t sent_ns);
    void sentCancel(uint64_t order_id, int64_t scheduled_ns, int64_t sent_ns);

    // One complete message from the exchange (its header already validated).
    void received(const uint8_t* message, int64_t received_ns);

    // An order of ours still resting, to cancel; 0 if none. Oldest first.
    uint64_t cancelCandidate();
    std::size_t restingCount() const { return resting_count_; }

    std::size_t awaitingReplies() const { return pending_.size(); }
    // Scheduled send time of the oldest request still waiting for its reply.
    int64_t oldestAwaitingNs() const { return pending_.empty() ? 0 : pending_.front().scheduled_ns; }

    // End of run: anything still unanswered is a violation.
    void finish();

    uint64_t ordersSent() const { return orders_.size(); }
    uint64_t cancelsSent() const { return cancels_sent_; }
    uint64_t fillsReceived() const { return fills_received_; }

private:
    enum class State : uint8_t { AwaitingAck, Live, Rejected };
    struct Order {
        uint8_t  side;
        int64_t  price;
        uint32_t quantity;
        uint32_t remaining;       // after every fill and cancel seen so far
        uint32_t acked_leaves = 0;
        State    state = State::AwaitingAck;
        bool     cancel_sent = false;
        bool     counted_resting = false;
    };
    struct Pending {
        uint8_t  type;  // NEW_ORDER or CANCEL
        uint64_t order_id;
        int64_t  scheduled_ns;
        int64_t  sent_ns;
    };

    Order* find(uint64_t order_id, const char* what);
    bool takeReply(uint8_t type, uint64_t order_id, const char* what, Pending& out);
    void onAck(const protocol::Ack& msg, int64_t now);
    void onReject(const protocol::Reject& msg, int64_t now);
    void onCancelled(const protocol::Cancelled& msg, int64_t now);
    void onFill(const protocol::Fill& msg);
    void markGone(Order& order);

    Violations& violations_;
    std::vector<FillRecord>& fills_;
    LatencyLog& latency_;
    std::vector<Order> orders_;        // order id n is orders_[n - 1]
    std::deque<Pending> pending_;      // requests in send order; replies come in the same order
    std::deque<uint64_t> resting_;     // possibly-resting order ids, oldest first (pruned lazily)
    std::size_t resting_count_ = 0;
    uint64_t cancels_sent_ = 0;
    uint64_t fills_received_ = 0;
};
