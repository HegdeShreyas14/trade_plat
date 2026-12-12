// exchange_protocol.h must lay messages out exactly as the protocol in README.md says.
//
// Each struct is filled in, then its bytes are compared with the example bytes
// that test_protocol.py checks the Python module against and that README.md
// shows. Change all three together. Build and run from the repo root:
//   g++ -std=c++17 -Wall -Wextra -I contract contract/tests/test_exchange_protocol.cpp -o /tmp/test_exchange_protocol && /tmp/test_exchange_protocol

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <sstream>
#include <string>
#include <vector>

#include "exchange_protocol.h"

using namespace protocol;

namespace {

int failures = 0;

std::vector<unsigned char> fromHex(const std::string& hex) {
    std::vector<unsigned char> bytes;
    std::istringstream in(hex);
    std::string pair;
    while (in >> pair) bytes.push_back(static_cast<unsigned char>(std::stoul(pair, nullptr, 16)));
    return bytes;
}

template <typename T>
void expectBytes(const char* name, const T& msg, const std::string& hex) {
    const std::vector<unsigned char> want = fromHex(hex);
    if (want.size() != sizeof(T) || std::memcmp(&msg, want.data(), sizeof(T)) != 0) {
        std::printf("FAIL %s: bytes differ from the contract example\n", name);
        ++failures;
    }
    // The header must announce the struct's own size.
    if (msg.header.length != sizeof(T) || messageLength(msg.header.type) != sizeof(T)) {
        std::printf("FAIL %s: header length disagrees with sizeof\n", name);
        ++failures;
    }
}

// Order id 258 is 0x0102, so swapped byte order shows up as a different id.
void messagesMatchTheContractExamples() {
    NewOrder order{};
    order.header = makeHeader(NEW_ORDER);
    order.side = BUY;
    order.order_id = 258;
    order.price = 10050;
    order.quantity = 25;
    expectBytes("NewOrder", order,
        "01 01 20 00 01 00 00 00 02 01 00 00 00 00 00 00 42 27 00 00 00 00 00 00 19 00 00 00 00 00 00 00");

    Cancel cancel{};
    cancel.header = makeHeader(CANCEL);
    cancel.order_id = 258;
    expectBytes("Cancel", cancel, "02 01 10 00 00 00 00 00 02 01 00 00 00 00 00 00");

    Ack ack{};
    ack.header = makeHeader(ACK);
    ack.order_id = 258;
    ack.leaves = 15;
    expectBytes("Ack", ack, "03 01 10 00 0f 00 00 00 02 01 00 00 00 00 00 00");

    Cancelled cancelled{};
    cancelled.header = makeHeader(CANCELLED);
    cancelled.order_id = 258;
    cancelled.quantity = 15;
    expectBytes("Cancelled", cancelled, "04 01 10 00 0f 00 00 00 02 01 00 00 00 00 00 00");

    Fill fill{};
    fill.header = makeHeader(FILL);
    fill.order_id = 258;
    fill.trade_id = 3;
    fill.price = 10040;
    fill.quantity = 10;
    fill.leaves = 15;
    expectBytes("Fill", fill,
        "05 01 28 00 00 00 00 00 02 01 00 00 00 00 00 00 03 00 00 00 00 00 00 00"
        " 38 27 00 00 00 00 00 00 0a 00 00 00 0f 00 00 00");

    Reject reject{};
    reject.header = makeHeader(REJECT);
    reject.reason = UNKNOWN_ORDER;
    reject.rejected_type = CANCEL;
    reject.order_id = 258;
    expectBytes("Reject", reject, "06 01 10 00 05 02 00 00 02 01 00 00 00 00 00 00");
}

void unknownTypesHaveNoLength() {
    for (unsigned type : {0u, 7u, 255u}) {
        if (messageLength(static_cast<uint8_t>(type)) != 0) {
            std::printf("FAIL messageLength(%u) should be 0 for an unknown type\n", type);
            ++failures;
        }
    }
}

}  // namespace

int main() {
    messagesMatchTheContractExamples();
    unknownTypesHaveNoLength();
    if (failures) return EXIT_FAILURE;
    std::printf("exchange protocol layout: all tests passed\n");
    return EXIT_SUCCESS;
}
