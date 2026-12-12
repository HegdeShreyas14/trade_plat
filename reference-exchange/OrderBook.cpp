#include "OrderBook.h"

#include <algorithm>

using namespace protocol;

void OrderBook::newOrder(SessionId session, const NewOrder& msg) {
    // Checked in the order the protocol lists the reasons; the first that applies wins.
    if (msg.side != BUY && msg.side != SELL) {
        return reject(session, INVALID_SIDE, NEW_ORDER, msg.order_id);
    }
    if (msg.price <= 0) {
        return reject(session, INVALID_PRICE, NEW_ORDER, msg.order_id);
    }
    if (msg.quantity == 0) {
        return reject(session, INVALID_QUANTITY, NEW_ORDER, msg.order_id);
    }
    const OrderKey key{session, msg.order_id};
    if (index_.count(key) != 0) {
        return reject(session, DUPLICATE_ORDER_ID, NEW_ORDER, msg.order_id);
    }

    const bool is_buy = msg.side == BUY;
    trades_.clear();
    const uint32_t leaves = is_buy ? match(asks_, true, msg.price, msg.quantity)
                                   : match(bids_, false, msg.price, msg.quantity);

    if (leaves > 0) {
        Level& level = is_buy ? bids_[msg.price] : asks_[msg.price];
        level.push_back(RestingOrder{session, msg.order_id, leaves});
        index_.emplace(key, Locator{is_buy, msg.price, std::prev(level.end())});
    }

    // The ACK goes first and carries the quantity left after matching, so it
    // cannot be produced before matching is done. Then each trade: maker, taker.
    Ack ack{};
    ack.header = makeHeader(ACK);
    ack.leaves = leaves;
    ack.order_id = msg.order_id;
    sink_.deliver(session, &ack, sizeof(ack));

    for (const Trade& trade : trades_) {
        fill(trade.maker_session, trade.maker_order_id, trade, trade.maker_leaves);
        fill(session, msg.order_id, trade, trade.taker_leaves);
    }
}

template <typename Levels>
uint32_t OrderBook::match(Levels& opposite, bool incoming_is_buy, int64_t limit, uint32_t quantity) {
    while (quantity > 0 && !opposite.empty()) {
        auto best = opposite.begin();
        const int64_t price = best->first;
        if (incoming_is_buy ? price > limit : price < limit) break;

        Level& level = best->second;
        while (quantity > 0 && !level.empty()) {
            RestingOrder& maker = level.front();
            const uint32_t traded = std::min(quantity, maker.leaves);
            maker.leaves -= traded;
            quantity -= traded;
            trades_.push_back(Trade{next_trade_id_++, maker.session, maker.order_id,
                                    maker.leaves, price, traded, quantity});
            if (maker.leaves == 0) {
                index_.erase(OrderKey{maker.session, maker.order_id});
                level.pop_front();
            }
        }
        if (level.empty()) opposite.erase(best);
    }
    return quantity;
}

void OrderBook::cancel(SessionId session, const Cancel& msg) {
    auto found = index_.find(OrderKey{session, msg.order_id});
    if (found == index_.end()) {
        return reject(session, UNKNOWN_ORDER, CANCEL, msg.order_id);
    }

    const Locator locator = found->second;
    const uint32_t removed = locator.position->leaves;
    index_.erase(found);
    if (locator.is_buy) {
        auto level = bids_.find(locator.price);
        level->second.erase(locator.position);
        if (level->second.empty()) bids_.erase(level);
    } else {
        auto level = asks_.find(locator.price);
        level->second.erase(locator.position);
        if (level->second.empty()) asks_.erase(level);
    }

    Cancelled reply{};
    reply.header = makeHeader(CANCELLED);
    reply.quantity = removed;
    reply.order_id = msg.order_id;
    sink_.deliver(session, &reply, sizeof(reply));
}

void OrderBook::reject(SessionId session, uint8_t reason, uint8_t rejected_type, uint64_t order_id) {
    Reject reply{};
    reply.header = makeHeader(REJECT);
    reply.reason = reason;
    reply.rejected_type = rejected_type;
    reply.order_id = order_id;
    sink_.deliver(session, &reply, sizeof(reply));
}

void OrderBook::fill(SessionId session, uint64_t order_id, const Trade& trade, uint32_t leaves) {
    Fill reply{};
    reply.header = makeHeader(FILL);
    reply.order_id = order_id;
    reply.trade_id = trade.trade_id;
    reply.price = trade.price;
    reply.quantity = trade.quantity;
    reply.leaves = leaves;
    sink_.deliver(session, &reply, sizeof(reply));
}
