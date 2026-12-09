// The load generator's per-session checks: each kind of bad reply must be
// reported, and a well-behaved exchange's replies must report nothing.
//
// Build and run from the repo root:
//   make -C loadgen test

#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

#include "../Tracker.h"

using namespace protocol;

namespace {

int failures = 0;

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);          \
            ++failures;                                                          \
        }                                                                        \
    } while (0)

struct Fixture {
    Violations violations;
    std::vector<FillRecord> fills;
    LatencyLog latency;
    Tracker tracker{violations, fills, latency};

    uint64_t order(uint8_t side, int64_t price, uint32_t qty, int64_t scheduled = 0, int64_t sent = 0) {
        return tracker.sentNewOrder(side, price, qty, scheduled, sent);
    }
    void ack(uint64_t id, uint32_t leaves, int64_t at = 0) {
        Ack m{};
        m.header = makeHeader(ACK);
        m.order_id = id;
        m.leaves = leaves;
        tracker.received(reinterpret_cast<const uint8_t*>(&m), at);
    }
    void fill(uint64_t id, uint64_t trade, int64_t price, uint32_t qty, uint32_t leaves) {
        Fill m{};
        m.header = makeHeader(FILL);
        m.order_id = id;
        m.trade_id = trade;
        m.price = price;
        m.quantity = qty;
        m.leaves = leaves;
        tracker.received(reinterpret_cast<const uint8_t*>(&m), 0);
    }
    void cancelled(uint64_t id, uint32_t qty) {
        Cancelled m{};
        m.header = makeHeader(CANCELLED);
        m.order_id = id;
        m.quantity = qty;
        tracker.received(reinterpret_cast<const uint8_t*>(&m), 0);
    }
    void reject(uint64_t id, uint8_t reason, uint8_t type) {
        Reject m{};
        m.header = makeHeader(REJECT);
        m.order_id = id;
        m.reason = reason;
        m.rejected_type = type;
        tracker.received(reinterpret_cast<const uint8_t*>(&m), 0);
    }
    bool reported(const std::string& kind) const { return violations.counts.count(kind) != 0; }
    bool clean() const {
        for (const auto& e : violations.examples) std::printf("  unexpected: %s\n", e.c_str());
        return violations.total() == 0;
    }
};

void wellBehavedRepliesReportNothing() {
    Fixture f;
    const uint64_t a = f.order(SELL, 100, 10);
    const uint64_t b = f.order(BUY, 101, 4);
    f.ack(a, 10);
    f.ack(b, 0);
    f.fill(a, 1, 100, 4, 6);   // a rests, b takes 4 of it
    f.fill(b, 1, 100, 4, 0);
    f.tracker.sentCancel(a, 0, 0);
    f.cancelled(a, 6);
    f.tracker.finish();
    CHECK(f.clean());
    CHECK(f.fills.size() == 2);
    CHECK(f.tracker.awaitingReplies() == 0);
}

void latencyRunsFromTheScheduledTime() {
    Fixture f;
    f.latency.measure_from_ns = 1000;
    const uint64_t early = f.order(BUY, 10, 1, 500, 500);
    const uint64_t late = f.order(BUY, 10, 1, 2000, 2600);  // went out 600ns behind schedule
    f.ack(early, 1, 900);    // before measurement starts: not counted
    f.ack(late, 1, 3000);
    CHECK(f.clean());
    CHECK(f.latency.order.size() == 1 && f.latency.order[0] == 1000);
    CHECK(f.latency.order_service.size() == 1 && f.latency.order_service[0] == 400);
    CHECK(f.latency.send_lag.size() == 1 && f.latency.send_lag[0] == 600);
}

void repliesOutOfOrder() {
    Fixture f;
    const uint64_t a = f.order(BUY, 10, 1);
    const uint64_t b = f.order(BUY, 10, 1);
    f.ack(b, 1);
    CHECK(f.reported("reply out of order"));
    (void)a;
}

void ackNobodyAskedFor() {
    Fixture f;
    f.ack(7, 1);
    CHECK(f.reported("unrequested ACK"));
}

void fillBeforeAck() {
    Fixture f;
    const uint64_t a = f.order(BUY, 10, 5);
    f.fill(a, 1, 10, 5, 0);
    CHECK(f.reported("FILL before the order's ACK"));
}

void fillLeavesThatDoNotAddUp() {
    Fixture f;
    const uint64_t a = f.order(SELL, 10, 5);
    f.ack(a, 5);
    f.fill(a, 1, 10, 2, 2);  // 5 - 2 is 3, not 2
    CHECK(f.reported("FILL leaves does not add up"));
}

void overfill() {
    Fixture f;
    const uint64_t a = f.order(SELL, 10, 5);
    f.ack(a, 5);
    f.fill(a, 1, 10, 6, 0);
    CHECK(f.reported("FILL for more than was left"));
}

void tradeOutsideTheLimit() {
    Fixture f;
    const uint64_t buy = f.order(BUY, 100, 5);
    const uint64_t sell = f.order(SELL, 100, 5);
    f.ack(buy, 5);
    f.ack(sell, 5);
    f.fill(buy, 1, 101, 1, 4);   // paid more than its limit
    CHECK(f.violations.counts["trade outside the order's limit"] == 1);
    f.fill(sell, 2, 99, 1, 4);   // sold for less than its limit
    CHECK(f.violations.counts["trade outside the order's limit"] == 2);
    f.fill(buy, 3, 99, 1, 3);    // inside the limit: fine
    f.fill(sell, 4, 101, 1, 3);
    CHECK(f.violations.counts["trade outside the order's limit"] == 2);
}

void cancelledQuantityMustBeWhatWasLeft() {
    Fixture f;
    const uint64_t a = f.order(SELL, 10, 8);
    f.ack(a, 8);
    f.fill(a, 1, 10, 3, 5);
    f.tracker.sentCancel(a, 0, 0);
    f.cancelled(a, 8);
    CHECK(f.reported("CANCELLED quantity is not what was left"));
}

void rejectedCancelIsFineOnlyIfTheOrderIsGone() {
    Fixture raced;
    const uint64_t a = raced.order(SELL, 10, 3);
    raced.ack(a, 3);
    raced.tracker.sentCancel(a, 0, 0);
    raced.fill(a, 1, 10, 3, 0);              // filled before the cancel was handled
    raced.reject(a, UNKNOWN_ORDER, CANCEL);
    CHECK(raced.clean());

    Fixture live;
    const uint64_t b = live.order(SELL, 10, 3);
    live.ack(b, 3);
    live.tracker.sentCancel(b, 0, 0);
    live.reject(b, UNKNOWN_ORDER, CANCEL);
    CHECK(live.reported("cancel of a live order rejected"));
}

void validOrderRejected() {
    Fixture f;
    const uint64_t a = f.order(BUY, 10, 1);
    f.reject(a, INVALID_PRICE, NEW_ORDER);
    CHECK(f.reported("valid order rejected"));
}

void unansweredAtTheEnd() {
    Fixture f;
    f.order(BUY, 10, 1);
    f.tracker.finish();
    CHECK(f.reported("no reply"));
}

void ackPromisedFillsThatNeverCame() {
    Fixture f;
    const uint64_t a = f.order(BUY, 10, 10);
    f.ack(a, 0);           // says it traded completely
    f.fill(a, 1, 10, 4, 6); // but only 4 arrive
    f.tracker.finish();
    CHECK(f.reported("fills missing after ACK"));
}

void cancelCandidatesAreLiveRestingOrdersOldestFirst() {
    Fixture f;
    const uint64_t a = f.order(SELL, 10, 2);
    const uint64_t b = f.order(SELL, 10, 2);
    const uint64_t c = f.order(SELL, 10, 2);
    f.ack(a, 2);
    f.ack(b, 2);
    f.ack(c, 2);
    CHECK(f.tracker.restingCount() == 3);
    f.fill(a, 1, 10, 2, 0);  // a is gone
    CHECK(f.tracker.restingCount() == 2);
    CHECK(f.tracker.cancelCandidate() == b);
    f.tracker.sentCancel(b, 0, 0);
    CHECK(f.tracker.cancelCandidate() == c);
    f.tracker.sentCancel(c, 0, 0);
    CHECK(f.tracker.cancelCandidate() == 0);
    CHECK(f.clean());
}

}  // namespace

int main() {
    wellBehavedRepliesReportNothing();
    latencyRunsFromTheScheduledTime();
    repliesOutOfOrder();
    ackNobodyAskedFor();
    fillBeforeAck();
    fillLeavesThatDoNotAddUp();
    overfill();
    tradeOutsideTheLimit();
    cancelledQuantityMustBeWhatWasLeft();
    rejectedCancelIsFineOnlyIfTheOrderIsGone();
    validOrderRejected();
    unansweredAtTheEnd();
    ackPromisedFillsThatNeverCame();
    cancelCandidatesAreLiveRestingOrdersOldestFirst();
    if (failures) return EXIT_FAILURE;
    std::printf("load generator checks: all tests passed\n");
    return EXIT_SUCCESS;
}
