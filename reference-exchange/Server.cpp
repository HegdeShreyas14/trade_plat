#include "Server.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstring>

using namespace protocol;

namespace {

// epoll user data for the two non-client descriptors. Session ids start at 1.
constexpr uint64_t kListenTag = 0;
constexpr uint64_t kStopTag = UINT64_MAX;

// Drop already-consumed bytes from the front once they dominate the buffer.
void compact(std::vector<uint8_t>& buffer, std::size_t& start) {
    if (start == buffer.size()) {
        buffer.clear();
        start = 0;
    } else if (start > 4096 && start * 2 > buffer.size()) {
        buffer.erase(buffer.begin(), buffer.begin() + static_cast<std::ptrdiff_t>(start));
        start = 0;
    }
}

}  // namespace

Server::~Server() {
    for (auto& entry : sessions_) ::close(entry.second.fd);
    if (listen_fd_ >= 0) ::close(listen_fd_);
    if (epoll_fd_ >= 0) ::close(epoll_fd_);
}

bool Server::listen(uint16_t port, std::string& error) {
    listen_fd_ = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (listen_fd_ < 0) {
        error = std::string("socket: ") + std::strerror(errno);
        return false;
    }
    int one = 1;
    setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);
    if (bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        error = "cannot bind port " + std::to_string(port) + ": " + std::strerror(errno);
        return false;
    }
    if (::listen(listen_fd_, SOMAXCONN) < 0) {
        error = std::string("listen: ") + std::strerror(errno);
        return false;
    }
    socklen_t len = sizeof(addr);
    getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len);
    port_ = ntohs(addr.sin_port);

    epoll_fd_ = epoll_create1(EPOLL_CLOEXEC);
    if (epoll_fd_ < 0) {
        error = std::string("epoll_create1: ") + std::strerror(errno);
        return false;
    }
    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.u64 = kListenTag;
    if (epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, listen_fd_, &ev) < 0) {
        error = std::string("epoll_ctl: ") + std::strerror(errno);
        return false;
    }
    return true;
}

bool Server::run(int stop_fd) {
    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.u64 = kStopTag;
    if (epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, stop_fd, &ev) < 0) {
        std::fprintf(stderr, "epoll_ctl(stop): %s\n", std::strerror(errno));
        return false;
    }

    epoll_event events[256];
    for (;;) {
        const int n = epoll_wait(epoll_fd_, events, 256, -1);
        if (n < 0) {
            if (errno == EINTR) continue;
            std::fprintf(stderr, "epoll_wait: %s\n", std::strerror(errno));
            return false;
        }
        for (int i = 0; i < n; ++i) {
            const uint64_t tag = events[i].data.u64;
            if (tag == kStopTag) {
                flushQueued();
                return true;
            }
            if (tag == kListenTag) {
                acceptAll();
                continue;
            }
            // A session closed earlier in this batch can still have events here.
            if (sessions_.count(tag) == 0) continue;
            if (events[i].events & EPOLLOUT) flush(tag);
            if (sessions_.count(tag) && (events[i].events & (EPOLLIN | EPOLLHUP | EPOLLERR))) {
                readFrom(tag);
            }
        }
        flushQueued();
    }
}

void Server::acceptAll() {
    for (;;) {
        const int fd = accept4(listen_fd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno == EINTR || errno == ECONNABORTED) continue;
            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                std::fprintf(stderr, "accept: %s\n", std::strerror(errno));
            }
            return;
        }
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

        const SessionId id = next_session_++;
        epoll_event ev{};
        ev.events = EPOLLIN;
        ev.data.u64 = id;
        if (epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &ev) < 0) {
            std::fprintf(stderr, "epoll_ctl(add client): %s\n", std::strerror(errno));
            ::close(fd);
            continue;
        }
        sessions_[id].fd = fd;
        ++stats_.sessions_opened;
    }
}

void Server::readFrom(SessionId id) {
    Session& session = sessions_[id];
    if (session.peer_done) return;
    const ssize_t n = ::read(session.fd, read_chunk_.data(), read_chunk_.size());
    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) return;
        return close(id, nullptr);  // connection reset
    }
    if (n == 0) {
        // The client has sent everything. Deliver what is still owed to it, then
        // close: a client can send its orders, shut down writing, and read to EOF.
        session.peer_done = true;
        if (session.out_start == session.out.size()) return close(id, nullptr);
        return watchWritable(id, session, true);
    }
    session.in.insert(session.in.end(), read_chunk_.begin(), read_chunk_.begin() + n);
    if (!handleMessages(id, session)) {
        // Replies to the valid messages before the bad one still go out, if they can.
        ++stats_.sessions_dropped_malformed;
        flush(id);
        return close(id, "malformed message");
    }
    compact(session.in, session.in_start);
}

// Runs every complete message in the session's buffer through the book. Returns
// false on a malformed message: after one, the stream cannot be re-synchronised.
bool Server::handleMessages(SessionId id, Session& session) {
    while (session.in.size() - session.in_start >= sizeof(Header)) {
        const uint8_t* p = session.in.data() + session.in_start;
        Header header;
        std::memcpy(&header, p, sizeof(header));
        if ((header.type != NEW_ORDER && header.type != CANCEL) || header.version != kVersion ||
            header.length != messageLength(header.type)) {
            return false;
        }
        if (session.in.size() - session.in_start < header.length) break;

        if (header.type == NEW_ORDER) {
            NewOrder msg;
            std::memcpy(&msg, p, sizeof(msg));
            book_.newOrder(id, msg);
        } else {
            Cancel msg;
            std::memcpy(&msg, p, sizeof(msg));
            book_.cancel(id, msg);
        }
        ++stats_.messages_received;
        // The book may have replied to this session; `session` stays valid because
        // deliver() only appends to buffers and never adds or removes sessions.
        session.in_start += header.length;
    }
    return true;
}

void Server::deliver(SessionId id, const void* message, std::size_t length) {
    auto found = sessions_.find(id);
    if (found == sessions_.end()) {
        // Resting orders outlive their session (matching rule 8 in README.md), but their fills
        // have nowhere to go.
        ++stats_.replies_dropped;
        return;
    }
    Session& session = found->second;
    const auto* bytes = static_cast<const uint8_t*>(message);
    session.out.insert(session.out.end(), bytes, bytes + length);
    if (!session.queued_for_flush) {
        session.queued_for_flush = true;
        flush_queue_.push_back(id);
    }
}

void Server::flushQueued() {
    // flush() may close sessions, but never queues new ones, so iterate by index.
    for (std::size_t i = 0; i < flush_queue_.size(); ++i) {
        const SessionId id = flush_queue_[i];
        auto found = sessions_.find(id);
        if (found == sessions_.end()) continue;
        found->second.queued_for_flush = false;
        flush(id);
    }
    flush_queue_.clear();
}

void Server::flush(SessionId id) {
    Session& session = sessions_[id];
    while (session.out_start < session.out.size()) {
        const ssize_t n = send(session.fd, session.out.data() + session.out_start,
                               session.out.size() - session.out_start, MSG_NOSIGNAL);
        if (n > 0) {
            session.out_start += static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            if (session.out.size() - session.out_start > kMaxPendingOutput) {
                ++stats_.sessions_dropped_slow;
                return close(id, "client stopped reading its replies");
            }
            compact(session.out, session.out_start);
            return watchWritable(id, session, true);
        }
        return close(id, nullptr);  // the peer went away
    }
    session.out.clear();
    session.out_start = 0;
    if (session.peer_done) return close(id, nullptr);
    watchWritable(id, session, false);
}

void Server::watchWritable(SessionId id, Session& session, bool on) {
    // A half-closed session always needs updating, to stop watching for input.
    if (session.waiting_for_writable == on && !session.peer_done) return;
    epoll_event ev{};
    ev.events = (session.peer_done ? 0u : static_cast<uint32_t>(EPOLLIN)) | (on ? static_cast<uint32_t>(EPOLLOUT) : 0u);
    ev.data.u64 = id;
    epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, session.fd, &ev);
    session.waiting_for_writable = on;
}

void Server::close(SessionId id, const char* reason) {
    auto found = sessions_.find(id);
    if (found == sessions_.end()) return;
    if (reason) std::printf("session %llu closed: %s\n", static_cast<unsigned long long>(id), reason);
    epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, found->second.fd, nullptr);
    ::close(found->second.fd);
    sessions_.erase(found);
}
