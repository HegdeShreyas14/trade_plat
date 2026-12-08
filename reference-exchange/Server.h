// The reference exchange's network side: one thread, one epoll loop.
//
// Reads each connection's byte stream, cuts it into protocol messages, passes
// them to the OrderBook in arrival order, and writes the book's replies back.
// Replies are buffered per session and flushed once per loop pass, so a burst of
// orders costs one send() per client rather than one per reply.
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include "OrderBook.h"

class Server : public ReplySink {
public:
    // Replies a client may leave unread before it is disconnected. The platform's
    // clients read continuously; this only stops a stuck one exhausting memory.
    static constexpr std::size_t kMaxPendingOutput = 64u << 20;

    Server() : book_(*this) {}
    ~Server() override;
    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;

    // Binds and listens on all interfaces. Port 0 picks a free port; port() then
    // says which. On failure returns false and describes why in `error`.
    bool listen(uint16_t port, std::string& error);
    uint16_t port() const { return port_; }

    // Serves until `stop_fd` becomes readable (main passes a signalfd for SIGTERM
    // and SIGINT). Returns false if the event loop itself failed.
    bool run(int stop_fd);

    void deliver(SessionId session, const void* message, std::size_t length) override;

    struct Stats {
        uint64_t sessions_opened = 0;
        uint64_t messages_received = 0;
        uint64_t replies_dropped = 0;  // addressed to sessions that had disconnected
        uint64_t sessions_dropped_malformed = 0;
        uint64_t sessions_dropped_slow = 0;
    };
    const Stats& stats() const { return stats_; }
    const OrderBook& book() const { return book_; }

private:
    struct Session {
        int fd = -1;
        std::vector<uint8_t> in;     // unparsed bytes, from in_start
        std::size_t in_start = 0;
        std::vector<uint8_t> out;    // unsent bytes, from out_start
        std::size_t out_start = 0;
        bool queued_for_flush = false;
        bool waiting_for_writable = false;
        bool peer_done = false;      // client shut down its sending side
    };

    void acceptAll();
    void readFrom(SessionId id);
    bool handleMessages(SessionId id, Session& session);
    void flush(SessionId id);
    void flushQueued();
    void close(SessionId id, const char* reason);
    void watchWritable(SessionId id, Session& session, bool on);

    OrderBook book_;
    int listen_fd_ = -1;
    int epoll_fd_ = -1;
    uint16_t port_ = 0;
    SessionId next_session_ = 1;
    std::unordered_map<SessionId, Session> sessions_;
    std::vector<SessionId> flush_queue_;
    std::vector<uint8_t> read_chunk_ = std::vector<uint8_t>(64 * 1024);
    Stats stats_;
};
