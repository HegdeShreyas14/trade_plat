// The reference order book must follow the protocol in README.md exactly: which
// replies it sends, to which session, in what order, with what fields.
//
// Build and run from the repo root:
//   make -C reference-exchange test

#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include <unistd.h>

#include "../OrderBook.h"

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

// One reply as the book delivered it.
struct Sent {
    SessionId session;
    std::vector<uint8_t> bytes;
    bool operator==(const Sent& other) const {
        return session == other.session && bytes == other.bytes;
    }
};

struct Recorder : ReplySink {
    std::vector<Sent> sent;
    void deliver(SessionId session, const void* message, std::size_t length) override {
        const auto* p = static_cast<const uint8_t*>(message);
        sent.push_back(Sent{session, std::vector<uint8_t>(p, p + length)});
    }
    std::vector<Sent> take() {
        std::vector<Sent> out;
        out.swap(sent);
        return out;
    }
};

template <typename T>
Sent to(SessionId session, const T& msg) {
    const auto* p = reinterpret_cast<const uint8_t*>(&msg);
    return Sent{session, std::vector<uint8_t>(p, p + sizeof(T))};
}

NewOrder order(uint64_t id, uint8_t side, int64_t price, uint32_t quantity) {
    NewOrder m{};
    m.header = makeHeader(NEW_ORDER);
    m.side = side;
    m.order_id = id;
    m.price = price;
    m.quantity = quantity;
    return m;
}

Cancel cancelOf(uint64_t id) {
    Cancel m{};
    m.header = makeHeader(CANCEL);
    m.order_id = id;
    return m;
}

Sent ack(SessionId s, uint64_t id, uint32_t leaves) {
    Ack m{};
    m.header = makeHeader(ACK);
    m.order_id = id;
    m.leaves = leaves;
    return to(s, m);
}

Sent fill(SessionId s, uint64_t id, uint64_t trade, int64_t price, uint32_t qty, uint32_t leaves) {
    Fill m{};
    m.header = makeHeader(FILL);
    m.order_id = id;
    m.trade_id = trade;
    m.price = price;
    m.quantity = qty;
    m.leaves = leaves;
    return to(s, m);
}

Sent cancelled(SessionId s, uint64_t id, uint32_t qty) {
    Cancelled m{};
    m.header = makeHeader(CANCELLED);
    m.order_id = id;
    m.quantity = qty;
    return to(s, m);
}

Sent rejected(SessionId s, uint64_t id, uint8_t reason, uint8_t type) {
    Reject m{};
    m.header = makeHeader(REJECT);
    m.order_id = id;
    m.reason = reason;
    m.rejected_type = type;
    return to(s, m);
}

void expect(const char* name, const std::vector<Sent>& got, const std::vector<Sent>& want) {
    if (got != want) {
        std::printf("FAIL %s: got %zu replies, wanted %zu, or their contents differ\n",
                    name, got.size(), want.size());
        ++failures;
    }
}

constexpr SessionId A = 1, B = 2;

void protocolWorkedExample() {
    // The example in README.md, "What to send, and in what order".
    Recorder out;
    OrderBook book(out);
    book.newOrder(A, order(1, SELL, 100, 10));
    book.newOrder(A, order(2, SELL, 101, 5));
    out.take();

    book.newOrder(B, order(9, BUY, 101, 12));
    expect("worked example", out.take(), {
        ack(B, 9, 0),
        fill(A, 1, 1, 100, 10, 0),
        fill(B, 9, 1, 100, 10, 2),
        fill(A, 2, 2, 101, 2, 3),
        fill(B, 9, 2, 101, 2, 0),
    });
    CHECK(book.restingOrders() == 1);  // order 2 with 3 left
}

void restingOrderIsAcknowledgedWithItsFullQuantity() {
    Recorder out;
    OrderBook book(out);
    book.newOrder(A, order(5, BUY, 99, 40));
    expect("resting ack", out.take(), {ack(A, 5, 40)});
    CHECK(book.restingOrders() == 1);
}

void pricesThatDoNotCrossDoNotTrade() {
    Recorder out;
    OrderBook book(out);
    book.newOrder(A, order(1, BUY, 99, 10));
    book.newOrder(B, order(2, SELL, 100, 10));
    expect("no cross", out.take(), {ack(A, 1, 10), ack(B, 2, 10)});
    CHECK(book.restingOrders() == 2);
}

void sellerTradesAtTheRestingBuyersPrice() {
    Recorder out;
    OrderBook book(out);
    book.newOrder(A, order(1, BUY, 105, 10));
    out.take();
    book.newOrder(B, order(2, SELL, 100, 4));
    expect("sell at resting price", out.take(), {
        ack(B, 2, 0),
        fill(A, 1, 1, 105, 4, 6),
        fill(B, 2, 1, 105, 4, 0),
    });
}

void betterPriceBeatsEarlierArrival() {
    Recorder out;
    OrderBook book(out);
    book.newOrder(A, order(1, SELL, 102, 5));  // first, worse price
    book.newOrder(A, order(2, SELL, 101, 5));  // later, better price
    out.take();
    book.newOrder(B, order(3, BUY, 102, 5));
    expect("price priority", out.take(), {
        ack(B, 3, 0),
        fill(A, 2, 1, 101, 5, 0),
        fill(B, 3, 1, 101, 5, 0),
    });
}

void earlierArrivalWinsAtTheSamePrice() {
    Recorder out;
    OrderBook book(out);
    book.newOrder(B, order(7, SELL, 100, 5));  // B's order arrives first
    book.newOrder(A, order(1, SELL, 100, 5));
    out.take();
    book.newOrder(A, order(2, BUY, 100, 7));
    expect("time priority", out.take(), {
        ack(A, 2, 0),
        fill(B, 7, 1, 100, 5, 0),
        fill(A, 2, 1, 100, 5, 2),
        fill(A, 1, 2, 100, 2, 3),
        fill(A, 2, 2, 100, 2, 0),
    });
}

void unfilledRemainderRestsAtItsLimit() {
    Recorder out;
    OrderBook book(out);
    book.newOrder(A, order(1, SELL, 100, 3));
    book.newOrder(B, order(2, BUY, 100, 10));
    out.take();
    // B's 7 remaining should now rest as a bid at 100.
    book.newOrder(A, order(3, SELL, 100, 7));
    expect("remainder rests", out.take(), {
        ack(A, 3, 0),
        fill(B, 2, 2, 100, 7, 0),
        fill(A, 3, 2, 100, 7, 0),
    });
    CHECK(book.restingOrders() == 0);
    CHECK(book.priceLevels() == 0);
}

void sessionMayTradeWithItself() {
    Recorder out;
    OrderBook book(out);
    book.newOrder(A, order(1, SELL, 100, 5));
    out.take();
    book.newOrder(A, order(2, BUY, 100, 5));
    expect("self trade", out.take(), {
        ack(A, 2, 0),
        fill(A, 1, 1, 100, 5, 0),
        fill(A, 2, 1, 100, 5, 0),
    });
}

void rejectsInTheDocumentedOrder() {
    Recorder out;
    OrderBook book(out);
    book.newOrder(A, order(1, 3, 100, 5));
    book.newOrder(A, order(2, 0, -1, 0));      // bad side, price and quantity: side wins
    book.newOrder(A, order(3, BUY, 0, 5));
    book.newOrder(A, order(4, SELL, -7, 0));   // bad price and quantity: price wins
    book.newOrder(A, order(5, BUY, 100, 0));
    expect("reject reasons", out.take(), {
        rejected(A, 1, INVALID_SIDE, NEW_ORDER),
        rejected(A, 2, INVALID_SIDE, NEW_ORDER),
        rejected(A, 3, INVALID_PRICE, NEW_ORDER),
        rejected(A, 4, INVALID_PRICE, NEW_ORDER),
        rejected(A, 5, INVALID_QUANTITY, NEW_ORDER),
    });
    CHECK(book.restingOrders() == 0);
    CHECK(book.tradesExecuted() == 0);
}

void duplicateIdIsRejectedOnlyWhileTheFirstOrderRests() {
    Recorder out;
    OrderBook book(out);
    book.newOrder(A, order(1, BUY, 100, 5));
    out.take();
    book.newOrder(A, order(1, SELL, 200, 5));
    expect("duplicate", out.take(), {rejected(A, 1, DUPLICATE_ORDER_ID, NEW_ORDER)});

    // Once order 1 has filled, its id is free again.
    book.newOrder(B, order(50, SELL, 100, 5));
    out.take();
    book.newOrder(A, order(1, SELL, 200, 5));
    expect("id reused after fill", out.take(), {ack(A, 1, 5)});
}

void orderIdsBelongToTheirSession() {
    // The old engine kept one id space for every client, so two bots both using
    // id 1 overwrote each other's book entries.
    Recorder out;
    OrderBook book(out);
    book.newOrder(A, order(1, BUY, 90, 5));
    book.newOrder(B, order(1, BUY, 91, 6));
    expect("same id, two sessions", out.take(), {ack(A, 1, 5), ack(B, 1, 6)});

    book.cancel(B, cancelOf(1));
    expect("cancel hits only B's order", out.take(), {cancelled(B, 1, 6)});
    CHECK(book.restingOrders() == 1);

    book.newOrder(B, order(2, SELL, 90, 5));
    expect("A's order 1 still trades", out.take(), {
        ack(B, 2, 0),
        fill(A, 1, 1, 90, 5, 0),
        fill(B, 2, 1, 90, 5, 0),
    });
}

void cancelRemovesWhatIsLeft() {
    Recorder out;
    OrderBook book(out);
    book.newOrder(A, order(1, SELL, 100, 10));
    book.newOrder(B, order(2, BUY, 100, 4));
    out.take();
    book.cancel(A, cancelOf(1));
    expect("cancel after partial fill", out.take(), {cancelled(A, 1, 6)});
    CHECK(book.restingOrders() == 0);
    CHECK(book.priceLevels() == 0);

    book.cancel(A, cancelOf(1));   // already cancelled
    book.cancel(A, cancelOf(2));   // never A's
    book.cancel(B, cancelOf(2));   // filled
    expect("unknown cancels", out.take(), {
        rejected(A, 1, UNKNOWN_ORDER, CANCEL),
        rejected(A, 2, UNKNOWN_ORDER, CANCEL),
        rejected(B, 2, UNKNOWN_ORDER, CANCEL),
    });
}

void cancelFromTheMiddleKeepsTimePriorityOfTheRest() {
    Recorder out;
    OrderBook book(out);
    for (uint64_t id = 1; id <= 5; ++id) book.newOrder(A, order(id, SELL, 100, 1));
    book.cancel(A, cancelOf(3));
    book.cancel(A, cancelOf(1));
    out.take();
    book.newOrder(B, order(9, BUY, 100, 3));
    expect("order after middle cancels", out.take(), {
        ack(B, 9, 0),
        fill(A, 2, 1, 100, 1, 0), fill(B, 9, 1, 100, 1, 2),
        fill(A, 4, 2, 100, 1, 0), fill(B, 9, 2, 100, 1, 1),
        fill(A, 5, 3, 100, 1, 0), fill(B, 9, 3, 100, 1, 0),
    });
}

void tradeIdsCountAcrossTheWholeExchange() {
    Recorder out;
    OrderBook book(out);
    book.newOrder(A, order(1, SELL, 100, 1));
    book.newOrder(B, order(1, BUY, 100, 1));
    book.newOrder(B, order(2, SELL, 100, 1));
    book.newOrder(A, order(2, BUY, 100, 1));
    CHECK(book.tradesExecuted() == 2);
    const std::vector<Sent> sent = out.take();
    CHECK(sent.size() == 8);
    CHECK(sent[6] == fill(B, 2, 2, 100, 1, 0));
}

void sweepingAFullLevelTakesLinearTime() {
    // The old engine erased each filled order from the front of a vector and then
    // re-indexed everything behind it, so one order sweeping n resting orders cost
    // O(n^2). Measured there: 0.13s for 10,000 orders, 0.56s for 20,000, 2.1s for
    // 40,000, so about a minute for the 200,000 swept here. This book takes ~0.06s.
    constexpr uint64_t kResting = 200000;
    struct Counter : ReplySink {
        uint64_t fills = 0;
        void deliver(SessionId, const void* m, std::size_t) override {
            if (static_cast<const uint8_t*>(m)[0] == FILL) ++fills;
        }
    } out;
    OrderBook book(out);
    for (uint64_t id = 1; id <= kResting; ++id) book.newOrder(A, order(id, SELL, 100, 1));

    // A quadratic sweep would run for minutes; fail it rather than hang.
    std::signal(SIGALRM, [](int) {
        const char msg[] = "FAIL sweep still running after 10s: matching is not linear\n";
        (void)!write(STDOUT_FILENO, msg, sizeof(msg) - 1);
        _exit(EXIT_FAILURE);
    });
    alarm(10);
    const auto start = std::chrono::steady_clock::now();
    book.newOrder(B, order(1, BUY, 100, static_cast<uint32_t>(kResting)));
    const double seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    alarm(0);
    std::printf("sweep of %llu resting orders took %.3fs\n", static_cast<unsigned long long>(kResting), seconds);

    CHECK(out.fills == 2 * kResting);
    CHECK(book.restingOrders() == 0);
    CHECK(seconds < 2.0);
}

}  // namespace

int main() {
    protocolWorkedExample();
    restingOrderIsAcknowledgedWithItsFullQuantity();
    pricesThatDoNotCrossDoNotTrade();
    sellerTradesAtTheRestingBuyersPrice();
    betterPriceBeatsEarlierArrival();
    earlierArrivalWinsAtTheSamePrice();
    unfilledRemainderRestsAtItsLimit();
    sessionMayTradeWithItself();
    rejectsInTheDocumentedOrder();
    duplicateIdIsRejectedOnlyWhileTheFirstOrderRests();
    orderIdsBelongToTheirSession();
    cancelRemovesWhatIsLeft();
    cancelFromTheMiddleKeepsTimePriorityOfTheRest();
    tradeIdsCountAcrossTheWholeExchange();
    sweepingAFullLevelTakesLinearTime();
    if (failures) return EXIT_FAILURE;
    std::printf("reference order book: all tests passed\n");
    return EXIT_SUCCESS;
}
