#include "Tracker.h"

#include <cstring>

using namespace protocol;

void Violations::add(const std::string& kind, const std::string& detail) {
    ++counts[kind];
    if (examples.size() < kMaxExamples) examples.push_back(kind + ": " + detail);
}

uint64_t Violations::total() const {
    uint64_t sum = 0;
    for (const auto& entry : counts) sum += entry.second;
    return sum;
}

void Violations::merge(const Violations& other) {
    for (const auto& entry : other.counts) counts[entry.first] += entry.second;
    for (const auto& example : other.examples) {
        if (examples.size() >= kMaxExamples) break;
        examples.push_back(example);
    }
}

namespace {
std::string id(uint64_t order_id) { return "order " + std::to_string(order_id); }
}  // namespace

uint64_t Tracker::sentNewOrder(uint8_t side, int64_t price, uint32_t quantity,
                               int64_t scheduled_ns, int64_t sent_ns) {
    orders_.push_back(Order{side, price, quantity, quantity});
    const uint64_t order_id = orders_.size();
    pending_.push_back(Pending{NEW_ORDER, order_id, scheduled_ns, sent_ns});
    if (scheduled_ns >= latency_.measure_from_ns) latency_.send_lag.push_back(sent_ns - scheduled_ns);
    return order_id;
}

void Tracker::sentCancel(uint64_t order_id, int64_t scheduled_ns, int64_t sent_ns) {
    if (order_id >= 1 && order_id <= orders_.size()) orders_[order_id - 1].cancel_sent = true;
    pending_.push_back(Pending{CANCEL, order_id, scheduled_ns, sent_ns});
    ++cancels_sent_;
}

uint64_t Tracker::cancelCandidate() {
    while (!resting_.empty()) {
        const uint64_t order_id = resting_.front();
        resting_.pop_front();
        const Order& order = orders_[order_id - 1];
        if (order.state == State::Live && order.remaining > 0 && !order.cancel_sent) return order_id;
    }
    return 0;
}

void Tracker::received(const uint8_t* message, int64_t now) {
    switch (message[0]) {
        case ACK: {
            Ack msg;
            std::memcpy(&msg, message, sizeof(msg));
            return onAck(msg, now);
        }
        case REJECT: {
            Reject msg;
            std::memcpy(&msg, message, sizeof(msg));
            return onReject(msg, now);
        }
        case CANCELLED: {
            Cancelled msg;
            std::memcpy(&msg, message, sizeof(msg));
            return onCancelled(msg, now);
        }
        case FILL: {
            Fill msg;
            std::memcpy(&msg, message, sizeof(msg));
            return onFill(msg);
        }
        default:
            violations_.add("unexpected message type", "type " + std::to_string(message[0]));
    }
}

Tracker::Order* Tracker::find(uint64_t order_id, const char* what) {
    if (order_id == 0 || order_id > orders_.size()) {
        violations_.add(std::string(what) + " for an order never sent", id(order_id));
        return nullptr;
    }
    return &orders_[order_id - 1];
}

// Replies to NEW_ORDER and CANCEL come back in the order the requests were sent,
// because the exchange handles one session's messages in order.
bool Tracker::takeReply(uint8_t type, uint64_t order_id, const char* what, Pending& out) {
    if (pending_.empty()) {
        violations_.add(std::string("unrequested ") + what, id(order_id));
        return false;
    }
    out = pending_.front();
    if (out.type != type || out.order_id != order_id) {
        violations_.add("reply out of order",
                        std::string(what) + " for " + id(order_id) + " while waiting for the reply to " +
                            (out.type == NEW_ORDER ? "NEW_ORDER " : "CANCEL ") + id(out.order_id));
        return false;
    }
    pending_.pop_front();
    return true;
}

void Tracker::onAck(const Ack& msg, int64_t now) {
    Pending request;
    if (!takeReply(NEW_ORDER, msg.order_id, "ACK", request)) return;
    Order& order = orders_[msg.order_id - 1];
    if (now >= latency_.measure_from_ns) {
        latency_.order.push_back(now - request.scheduled_ns);
        latency_.order_service.push_back(now - request.sent_ns);
    }
    // No fill can come before the ACK, so nothing has been taken off it yet.
    if (msg.leaves > order.quantity) {
        violations_.add("ACK leaves more than the order's quantity",
                        id(msg.order_id) + ": leaves " + std::to_string(msg.leaves) + " of " +
                            std::to_string(order.quantity));
    }
    order.state = State::Live;
    order.acked_leaves = msg.leaves;
    if (msg.leaves > 0) {
        resting_.push_back(msg.order_id);
        order.counted_resting = true;
        ++resting_count_;
    }
}

void Tracker::onReject(const Reject& msg, int64_t now) {
    const uint8_t type = msg.rejected_type == CANCEL ? CANCEL : NEW_ORDER;
    Pending request;
    if (!takeReply(type, msg.order_id, "REJECT", request)) return;
    if (type == NEW_ORDER) {
        if (now >= latency_.measure_from_ns) {
            latency_.order.push_back(now - request.scheduled_ns);
            latency_.order_service.push_back(now - request.sent_ns);
        }
        // Every order the load generator sends is valid, with a fresh id.
        violations_.add("valid order rejected", id(msg.order_id) + " reason " + std::to_string(msg.reason));
        orders_[msg.order_id - 1].state = State::Rejected;
        return;
    }
    if (now >= latency_.measure_from_ns) latency_.cancel.push_back(now - request.scheduled_ns);
    // Losing a race with a fill is fine: the fills that emptied the order reach
    // us before this reject does. If we still see quantity left, it was live.
    Order* order = find(msg.order_id, "REJECT");
    if (order && order->state == State::Live && order->remaining > 0) {
        violations_.add("cancel of a live order rejected",
                        id(msg.order_id) + " with " + std::to_string(order->remaining) + " left");
    }
}

void Tracker::onCancelled(const Cancelled& msg, int64_t now) {
    Pending request;
    if (!takeReply(CANCEL, msg.order_id, "CANCELLED", request)) return;
    if (now >= latency_.measure_from_ns) latency_.cancel.push_back(now - request.scheduled_ns);
    Order* order = find(msg.order_id, "CANCELLED");
    if (!order) return;
    if (msg.quantity != order->remaining) {
        violations_.add("CANCELLED quantity is not what was left",
                        id(msg.order_id) + ": cancelled " + std::to_string(msg.quantity) + ", left " +
                            std::to_string(order->remaining));
    }
    order->remaining = 0;
    markGone(*order);
}

void Tracker::onFill(const Fill& msg) {
    ++fills_received_;
    fills_.push_back(FillRecord{msg.trade_id, msg.price, msg.quantity});
    Order* order = find(msg.order_id, "FILL");
    if (!order) return;
    if (order->state != State::Live) {
        violations_.add(order->state == State::AwaitingAck ? "FILL before the order's ACK"
                                                          : "FILL for a rejected order",
                        id(msg.order_id));
        return;
    }
    if (msg.quantity == 0 || msg.quantity > order->remaining) {
        violations_.add("FILL for more than was left",
                        id(msg.order_id) + ": filled " + std::to_string(msg.quantity) + ", left " +
                            std::to_string(order->remaining));
        order->remaining = 0;
        return markGone(*order);
    }
    order->remaining -= msg.quantity;
    if (msg.leaves != order->remaining) {
        violations_.add("FILL leaves does not add up",
                        id(msg.order_id) + ": reports " + std::to_string(msg.leaves) + ", expected " +
                            std::to_string(order->remaining));
    }
    const bool outside_limit = order->side == BUY ? msg.price > order->price : msg.price < order->price;
    if (outside_limit) {
        violations_.add("trade outside the order's limit",
                        id(msg.order_id) + (order->side == BUY ? " buys" : " sells") + " at " +
                            std::to_string(msg.price) + ", limit " + std::to_string(order->price));
    }
    if (order->remaining == 0) markGone(*order);
}

void Tracker::markGone(Order& order) {
    if (order.counted_resting) {
        order.counted_resting = false;
        --resting_count_;
    }
}

void Tracker::finish() {
    for (const Pending& request : pending_) {
        violations_.add("no reply", std::string(request.type == NEW_ORDER ? "NEW_ORDER " : "CANCEL ") +
                                         id(request.order_id));
    }
    pending_.clear();
    // The ACK reports what is left after the order's own trades, and those fills
    // follow it. Once every reply is in, at most that much can remain.
    for (std::size_t i = 0; i < orders_.size(); ++i) {
        const Order& order = orders_[i];
        if (order.state == State::Live && order.remaining > order.acked_leaves) {
            violations_.add("fills missing after ACK",
                            id(i + 1) + ": ACK said " + std::to_string(order.acked_leaves) + " left, but " +
                                std::to_string(order.remaining) + " still is");
        }
    }
}
