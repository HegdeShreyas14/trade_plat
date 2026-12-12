// Exchange wire protocol, version 1.
//
// This is the byte layout of every message between the platform's trading
// clients and an exchange (yours, or the platform's reference engine). The
// rules for what to send when are in the protocol section of README.md; read both.
//
// Every struct here is exactly its wire image: fixed size, little-endian,
// naturally aligned, no compiler padding. You can memcpy a message into one of
// these structs and read its fields directly. Self-contained on purpose, so it
// can be copied into a submission unchanged.
#pragma once

#include <cstddef>
#include <cstdint>

#if !defined(__BYTE_ORDER__) || __BYTE_ORDER__ != __ORDER_LITTLE_ENDIAN__
#error "exchange_protocol.h assumes a little-endian target"
#endif

namespace protocol {

constexpr uint8_t  kVersion = 1;
constexpr uint16_t kPort    = 9000;  // the exchange listens here on all interfaces

enum MsgType : uint8_t {
    // client -> exchange
    NEW_ORDER = 1,
    CANCEL    = 2,
    // exchange -> client
    ACK       = 3,
    CANCELLED = 4,
    FILL      = 5,
    REJECT    = 6,
};

enum Side : uint8_t {
    BUY  = 1,
    SELL = 2,
};

enum RejectReason : uint8_t {
    INVALID_SIDE       = 1,  // NEW_ORDER side is neither BUY nor SELL
    INVALID_PRICE      = 2,  // NEW_ORDER price <= 0
    INVALID_QUANTITY   = 3,  // NEW_ORDER quantity == 0
    DUPLICATE_ORDER_ID = 4,  // NEW_ORDER reuses the id of this session's resting order
    UNKNOWN_ORDER      = 5,  // CANCEL names no resting order of this session
};

// Starts every message. `length` is the size of the whole message, this
// header included, so a reader knows how many bytes to wait for.
struct Header {
    uint8_t  type;     // MsgType
    uint8_t  version;  // kVersion
    uint16_t length;
};

// Client -> exchange: place a limit order.
struct NewOrder {
    Header   header;
    uint8_t  side;         // Side
    uint8_t  reserved[3];
    uint64_t order_id;     // chosen by the client, unique among its resting orders
    int64_t  price;        // in ticks; must be > 0
    uint32_t quantity;     // must be > 0
    uint32_t reserved2;
};

// Client -> exchange: remove the rest of a resting order.
struct Cancel {
    Header   header;
    uint32_t reserved;
    uint64_t order_id;
};

// Exchange -> client: the order was accepted and has been matched.
struct Ack {
    Header   header;
    uint32_t leaves;       // quantity left resting in the book after matching
    uint64_t order_id;
};

// Exchange -> client: the cancel succeeded.
struct Cancelled {
    Header   header;
    uint32_t quantity;     // quantity removed from the book
    uint64_t order_id;
};

// Exchange -> client: one of the client's orders traded.
struct Fill {
    Header   header;
    uint32_t reserved;
    uint64_t order_id;     // the receiving client's own order id
    uint64_t trade_id;     // 1 for the exchange's first trade, then +1 per trade
    int64_t  price;        // in ticks: always the resting (maker) order's price
    uint32_t quantity;     // traded in this fill
    uint32_t leaves;       // quantity of this order still resting after the fill
};

// Exchange -> client: a NEW_ORDER or CANCEL was refused and changed nothing.
struct Reject {
    Header   header;
    uint8_t  reason;        // RejectReason
    uint8_t  rejected_type; // MsgType of the refused message
    uint8_t  reserved[2];
    uint64_t order_id;      // as given in the refused message
};

static_assert(sizeof(Header)    == 4,  "Header must be 4 bytes");
static_assert(sizeof(NewOrder)  == 32, "NewOrder must be 32 bytes");
static_assert(sizeof(Cancel)    == 16, "Cancel must be 16 bytes");
static_assert(sizeof(Ack)       == 16, "Ack must be 16 bytes");
static_assert(sizeof(Cancelled) == 16, "Cancelled must be 16 bytes");
static_assert(sizeof(Fill)      == 40, "Fill must be 40 bytes");
static_assert(sizeof(Reject)    == 16, "Reject must be 16 bytes");

static_assert(offsetof(NewOrder, side) == 4 && offsetof(NewOrder, order_id) == 8 &&
              offsetof(NewOrder, price) == 16 && offsetof(NewOrder, quantity) == 24,
              "NewOrder layout");
static_assert(offsetof(Fill, order_id) == 8 && offsetof(Fill, trade_id) == 16 &&
              offsetof(Fill, price) == 24 && offsetof(Fill, quantity) == 32 &&
              offsetof(Fill, leaves) == 36,
              "Fill layout");
static_assert(offsetof(Reject, reason) == 4 && offsetof(Reject, rejected_type) == 5 &&
              offsetof(Reject, order_id) == 8,
              "Reject layout");

// The only valid `length` for each message type, or 0 for an unknown type.
// A message whose length does not match its type is malformed.
constexpr uint16_t messageLength(uint8_t type) {
    switch (type) {
        case NEW_ORDER: return sizeof(NewOrder);
        case CANCEL:    return sizeof(Cancel);
        case ACK:       return sizeof(Ack);
        case CANCELLED: return sizeof(Cancelled);
        case FILL:      return sizeof(Fill);
        case REJECT:    return sizeof(Reject);
        default:        return 0;
    }
}

// The header to put on a message of the given type.
constexpr Header makeHeader(MsgType type) {
    return Header{type, kVersion, messageLength(type)};
}

}  // namespace protocol
