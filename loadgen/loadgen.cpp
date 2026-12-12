// Load generator: drives an exchange that speaks the protocol in README.md and
// measures it from the client side.
//
// Open loop: orders go out on a fixed schedule no matter how the exchange is
// doing, and latency is measured from when each order was *scheduled*, not from
// when it was finally written. A stalled exchange therefore shows up as latency
// instead of quietly lowering the send rate (coordinated omission).
//
// Every reply is checked as it arrives (see Tracker.h), and trades are checked
// across all sessions at the end. Exit status: 0 the run passed, 1 the exchange
// broke the protocol or stopped answering, 2 it could not be reached, 3 bad
// arguments. Run against a freshly started exchange: orders left resting by an
// earlier run would trade with this one and break the trade checks.
#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "Tracker.h"
#include "exchange_protocol.h"

using namespace protocol;

namespace {

void setNonBlocking(int fd) {
    fcntl(fd, F_SETFL, fcntl(fd, F_GETFL, 0) | O_NONBLOCK);
}

int64_t nowNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

struct Options {
    std::string host = "127.0.0.1";
    uint16_t port = kPort;
    int sessions = 8;
    int threads = 2;
    double rate = 20000;          // orders + cancels per second, all sessions together
    double duration = 30;         // seconds of sending, warmup included
    double warmup = 5;            // seconds at the start left out of the latency figures
    double connect_timeout = 10;  // how long to keep retrying the first connection
    double stall_timeout = 5;     // a request unanswered this long ends the run
    uint64_t seed = 1;
    std::string json_path;        // also write the JSON report here
};

int usage(const char* problem) {
    std::fprintf(stderr,
                 "loadgen: %s\n"
                 "usage: loadgen [--host H] [--port P] [--sessions N] [--threads N] [--rate R]\n"
                 "               [--duration S] [--warmup S] [--connect-timeout S] [--stall-timeout S]\n"
                 "               [--seed N] [--json PATH]\n",
                 problem);
    return 3;
}

bool parse(int argc, char** argv, Options& o, std::string& problem) {
    for (int i = 1; i < argc; ++i) {
        const std::string flag = argv[i];
        if (i + 1 >= argc) { problem = flag + " needs a value"; return false; }
        const char* value = argv[++i];
        char* end = nullptr;
        errno = 0;
        const double number = std::strtod(value, &end);
        const bool numeric = errno == 0 && end != value && *end == '\0';
        auto need = [&](bool ok) {
            if (!ok) problem = "bad value for " + flag + ": " + value;
            return ok;
        };
        if (flag == "--host") o.host = value;
        else if (flag == "--json") o.json_path = value;
        else if (flag == "--port") { if (!need(numeric && number >= 1 && number <= 65535)) return false; o.port = static_cast<uint16_t>(number); }
        else if (flag == "--sessions") { if (!need(numeric && number >= 1 && number <= 10000)) return false; o.sessions = static_cast<int>(number); }
        else if (flag == "--threads") { if (!need(numeric && number >= 1 && number <= 64)) return false; o.threads = static_cast<int>(number); }
        else if (flag == "--rate") { if (!need(numeric && number > 0 && number <= 1e7)) return false; o.rate = number; }
        else if (flag == "--duration") { if (!need(numeric && number > 0)) return false; o.duration = number; }
        else if (flag == "--warmup") { if (!need(numeric && number >= 0)) return false; o.warmup = number; }
        else if (flag == "--connect-timeout") { if (!need(numeric && number >= 0)) return false; o.connect_timeout = number; }
        else if (flag == "--stall-timeout") { if (!need(numeric && number > 0)) return false; o.stall_timeout = number; }
        else if (flag == "--seed") { if (!need(numeric && number >= 0)) return false; o.seed = static_cast<uint64_t>(number); }
        else { problem = "unknown option " + flag; return false; }
    }
    if (o.warmup >= o.duration) { problem = "--warmup must be shorter than --duration"; return false; }
    if (o.threads > o.sessions) o.threads = o.sessions;
    return true;
}

// Connects, retrying until the deadline: the exchange may still be starting.
int connectTo(const Options& o, int64_t deadline_ns, std::string& error) {
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* found = nullptr;
    const int rc = getaddrinfo(o.host.c_str(), std::to_string(o.port).c_str(), &hints, &found);
    if (rc != 0) {
        error = "cannot resolve " + o.host + ": " + gai_strerror(rc);
        return -1;
    }
    for (;;) {
        const int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (fd >= 0 && connect(fd, found->ai_addr, found->ai_addrlen) == 0) {
            freeaddrinfo(found);
            int one = 1;
            setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
            return fd;
        }
        error = std::string("cannot connect to ") + o.host + ":" + std::to_string(o.port) + ": " +
                std::strerror(errno);
        if (fd >= 0) close(fd);
        if (nowNs() >= deadline_ns) {
            freeaddrinfo(found);
            return -1;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
}

struct Session {
    int fd = -1;
    Tracker* tracker = nullptr;
    std::vector<uint8_t> in;
    std::size_t in_start = 0;
    std::vector<uint8_t> out;
    std::size_t out_start = 0;
    bool closed = false;
};

// What one thread produced; merged into the report at the end.
struct ThreadResult {
    Violations violations;
    std::vector<FillRecord> fills;
    LatencyLog latency;
    uint64_t orders = 0, cancels = 0, fills_received = 0;
    bool stalled = false;
};

// The price the workload centres on: a slow, deterministic swing, the same in
// every thread without any coordination between them.
int64_t midPrice(int64_t elapsed_ns) {
    const double seconds = static_cast<double>(elapsed_ns) / 1e9;
    constexpr double kTwoPi = 6.283185307179586;
    return 10000 + static_cast<int64_t>(std::lround(20.0 * std::sin(seconds * kTwoPi / 20.0)));
}

class Worker {
public:
    Worker(const Options& o, int index, std::vector<int> fds, ThreadResult& result)
        : o_(o), result_(result), rng_(o.seed * 1000003u + static_cast<uint64_t>(index)) {
        trackers_.reserve(fds.size());
        for (int fd : fds) {
            trackers_.emplace_back(result_.violations, result_.fills, result_.latency);
            Session session;
            session.fd = fd;
            sessions_.push_back(std::move(session));
        }
        for (std::size_t i = 0; i < sessions_.size(); ++i) sessions_[i].tracker = &trackers_[i];
        interval_ns_ = 1e9 * o.threads / o.rate;
    }

    void run(int64_t start_ns) {
        epoll_fd_ = epoll_create1(EPOLL_CLOEXEC);
        for (std::size_t i = 0; i < sessions_.size(); ++i) {
            setNonBlocking(sessions_[i].fd);
            epoll_event ev{};
            ev.events = EPOLLIN;
            ev.data.u64 = i;
            epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, sessions_[i].fd, &ev);
        }
        start_ns_ = start_ns;
        result_.latency.measure_from_ns = start_ns + static_cast<int64_t>(o_.warmup * 1e9);
        const int64_t stop_sending_ns = start_ns + static_cast<int64_t>(o_.duration * 1e9);
        const int64_t stall_ns = static_cast<int64_t>(o_.stall_timeout * 1e9);
        double next_send = static_cast<double>(start_ns);
        int64_t last_progress_check = start_ns;

        while (nowNs() < start_ns) {}  // all threads begin together

        for (;;) {
            const int64_t now = nowNs();
            const bool sending = now < stop_sending_ns;
            if (sending) {
                // Catch up on everything scheduled so far, keeping each request's
                // scheduled time even if it goes out late.
                while (next_send <= static_cast<double>(now) && next_send < static_cast<double>(stop_sending_ns)) {
                    sendNext(static_cast<int64_t>(next_send));
                    next_send += interval_ns_;
                }
                flushAll();
            }
            poll(sending ? 0 : 1);

            if (now - last_progress_check > 100'000'000) {
                last_progress_check = now;
                if (stalled(now, stall_ns)) break;
            }
            if (!sending) {
                if (awaiting() == 0) {
                    // Everything answered: wait a moment for fills still in flight
                    // to other sessions, then finish.
                    if (quiet_since_ == 0) quiet_since_ = now;
                    if (now - quiet_since_ > 200'000'000) break;
                } else {
                    quiet_since_ = 0;
                }
                if (now - stop_sending_ns > stall_ns) break;
            }
        }

        for (Session& s : sessions_) {
            s.tracker->finish();
            result_.orders += s.tracker->ordersSent();
            result_.cancels += s.tracker->cancelsSent();
            result_.fills_received += s.tracker->fillsReceived();
            close(s.fd);
        }
        close(epoll_fd_);
    }

private:
    std::size_t awaiting() const {
        std::size_t n = 0;
        for (const Session& s : sessions_) n += s.tracker->awaitingReplies();
        return n;
    }

    bool stalled(int64_t now, int64_t stall_ns) {
        for (const Session& s : sessions_) {
            const int64_t oldest = s.tracker->oldestAwaitingNs();
            if (s.tracker->awaitingReplies() > 0 && now - oldest > stall_ns) {
                result_.violations.add("exchange stopped answering",
                                       "a request went unanswered for " + std::to_string(o_.stall_timeout) + "s");
                result_.stalled = true;
                return true;
            }
        }
        return false;
    }

    void sendNext(int64_t scheduled_ns) {
        Session& s = sessions_[next_session_];
        next_session_ = (next_session_ + 1) % sessions_.size();
        if (s.closed) return;
        Tracker& t = *s.tracker;

        // Mix: about a fifth cancels; of new orders, 30% priced to cross the
        // middle (they trade) and the rest passive (they rest and get traded
        // against or cancelled). Cancels also keep each session's book bounded.
        std::uniform_real_distribution<double> unit(0.0, 1.0);
        const bool cancel = t.restingCount() > 500 || (t.restingCount() > 0 && unit(rng_) < 0.2);
        if (cancel) {
            const uint64_t order_id = t.cancelCandidate();
            if (order_id != 0) {
                Cancel msg{};
                msg.header = makeHeader(CANCEL);
                msg.order_id = order_id;
                t.sentCancel(order_id, scheduled_ns, nowNs());
                append(s, &msg, sizeof(msg));
                return;
            }
        }
        const int64_t mid = midPrice(scheduled_ns - start_ns_);
        const bool buy = unit(rng_) < 0.5;
        const bool aggressive = unit(rng_) < 0.3;
        const int64_t offset = aggressive ? std::uniform_int_distribution<int>(0, 3)(rng_)
                                          : std::uniform_int_distribution<int>(1, 10)(rng_);
        NewOrder msg{};
        msg.header = makeHeader(NEW_ORDER);
        msg.side = buy ? BUY : SELL;
        msg.price = aggressive ? (buy ? mid + offset : mid - offset) : (buy ? mid - offset : mid + offset);
        msg.quantity = static_cast<uint32_t>(std::uniform_int_distribution<int>(1, 100)(rng_));
        msg.order_id = t.sentNewOrder(msg.side, msg.price, msg.quantity, scheduled_ns, nowNs());
        append(s, &msg, sizeof(msg));
    }

    static void append(Session& s, const void* msg, std::size_t len) {
        const auto* p = static_cast<const uint8_t*>(msg);
        s.out.insert(s.out.end(), p, p + len);
    }

    void flushAll() {
        for (std::size_t i = 0; i < sessions_.size(); ++i) {
            Session& s = sessions_[i];
            while (!s.closed && s.out_start < s.out.size()) {
                const ssize_t n = send(s.fd, s.out.data() + s.out_start, s.out.size() - s.out_start, MSG_NOSIGNAL);
                if (n > 0) { s.out_start += static_cast<std::size_t>(n); continue; }
                if (n < 0 && errno == EINTR) continue;
                if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;  // retried next pass
                lost(s, "send failed");
            }
            if (s.out_start == s.out.size()) { s.out.clear(); s.out_start = 0; }
        }
    }

    void poll(int timeout_ms) {
        epoll_event events[64];
        const int n = epoll_wait(epoll_fd_, events, 64, timeout_ms);
        for (int i = 0; i < n; ++i) readFrom(sessions_[events[i].data.u64]);
    }

    void readFrom(Session& s) {
        if (s.closed) return;
        uint8_t chunk[64 * 1024];
        const ssize_t n = recv(s.fd, chunk, sizeof(chunk), 0);
        const int64_t now = nowNs();
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) return;
        if (n <= 0) return lost(s, n == 0 ? "exchange closed the connection" : std::strerror(errno));
        s.in.insert(s.in.end(), chunk, chunk + n);

        while (s.in.size() - s.in_start >= sizeof(Header)) {
            const uint8_t* p = s.in.data() + s.in_start;
            Header h;
            std::memcpy(&h, p, sizeof(h));
            const bool known = h.type == ACK || h.type == CANCELLED || h.type == FILL || h.type == REJECT;
            if (!known || h.version != kVersion || h.length != messageLength(h.type)) {
                result_.violations.add("malformed message",
                                       "type " + std::to_string(h.type) + " version " + std::to_string(h.version) +
                                           " length " + std::to_string(h.length));
                return lost(s, nullptr);
            }
            if (s.in.size() - s.in_start < h.length) break;
            s.tracker->received(p, now);
            s.in_start += h.length;
        }
        if (s.in_start == s.in.size()) { s.in.clear(); s.in_start = 0; }
    }

    void lost(Session& s, const char* why) {
        if (s.closed) return;
        s.closed = true;
        if (why) result_.violations.add("connection lost", why);
        epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, s.fd, nullptr);
    }

    const Options& o_;
    ThreadResult& result_;
    std::mt19937_64 rng_;
    std::vector<Tracker> trackers_;
    std::vector<Session> sessions_;
    std::size_t next_session_ = 0;
    double interval_ns_ = 0;
    int epoll_fd_ = -1;
    int64_t start_ns_ = 0;
    int64_t quiet_since_ = 0;
};

// Each trade must be reported to exactly two orders (maker and taker) with the
// same price and quantity, and trade ids must run 1, 2, 3, ... without gaps.
void checkTrades(std::vector<FillRecord>& fills, Violations& violations, uint64_t& trades) {
    std::sort(fills.begin(), fills.end(),
              [](const FillRecord& a, const FillRecord& b) { return a.trade_id < b.trade_id; });
    trades = 0;
    uint64_t expected_id = 1;
    for (std::size_t i = 0; i < fills.size();) {
        std::size_t j = i;
        while (j < fills.size() && fills[j].trade_id == fills[i].trade_id) ++j;
        const FillRecord& first = fills[i];
        const std::string trade = "trade " + std::to_string(first.trade_id);
        if (j - i != 2) {
            violations.add("trade not reported to exactly two orders",
                           trade + " seen " + std::to_string(j - i) + " times");
        } else if (fills[i + 1].price != first.price || fills[i + 1].quantity != first.quantity) {
            violations.add("the two sides of a trade disagree", trade);
        }
        if (first.trade_id != expected_id) {
            violations.add("trade ids not consecutive from 1",
                           "expected " + std::to_string(expected_id) + ", got " + std::to_string(first.trade_id));
        }
        expected_id = first.trade_id + 1;
        ++trades;
        i = j;
    }
}

double percentileUs(std::vector<int64_t>& values, double p) {
    if (values.empty()) return 0;
    // Nearest rank: the smallest value with at least p of the samples at or below it.
    const auto n = static_cast<double>(values.size());
    const std::size_t rank = static_cast<std::size_t>(std::max(1.0, std::ceil(p * n))) - 1;
    std::nth_element(values.begin(), values.begin() + static_cast<std::ptrdiff_t>(rank), values.end());
    return static_cast<double>(values[rank]) / 1000.0;
}

std::string latencyJson(std::vector<int64_t>& values) {
    char buf[256];
    std::snprintf(buf, sizeof(buf),
                  "{\"count\": %zu, \"p50_us\": %.1f, \"p90_us\": %.1f, \"p99_us\": %.1f, \"p999_us\": %.1f, \"max_us\": %.1f}",
                  values.size(), percentileUs(values, 0.50), percentileUs(values, 0.90),
                  percentileUs(values, 0.99), percentileUs(values, 0.999), percentileUs(values, 1.0));
    return buf;
}

std::string jsonString(const std::string& s) {
    std::string out = "\"";
    for (char c : s) {
        if (c == '"' || c == '\\') { out += '\\'; out += c; }
        else if (static_cast<unsigned char>(c) < 0x20) { char b[8]; std::snprintf(b, sizeof(b), "\\u%04x", c); out += b; }
        else out += c;
    }
    return out + "\"";
}

}  // namespace

int main(int argc, char** argv) {
    std::setvbuf(stdout, nullptr, _IOLBF, 0);
    Options o;
    std::string problem;
    if (!parse(argc, argv, o, problem)) return usage(problem.c_str());

    // Connect every session before the clock starts.
    std::vector<std::vector<int>> fds_by_thread(static_cast<std::size_t>(o.threads));
    const int64_t connect_deadline = nowNs() + static_cast<int64_t>(o.connect_timeout * 1e9);
    for (int i = 0; i < o.sessions; ++i) {
        std::string error;
        const int fd = connectTo(o, connect_deadline, error);
        if (fd < 0) {
            std::fprintf(stderr, "loadgen: %s\n", error.c_str());
            return 2;
        }
        fds_by_thread[static_cast<std::size_t>(i % o.threads)].push_back(fd);
    }

    std::vector<ThreadResult> results(static_cast<std::size_t>(o.threads));
    std::vector<std::thread> threads;
    const int64_t start_ns = nowNs() + 50'000'000;  // a common start, after every thread is up
    for (int i = 0; i < o.threads; ++i) {
        threads.emplace_back([&, i] {
            Worker worker(o, i, fds_by_thread[static_cast<std::size_t>(i)], results[static_cast<std::size_t>(i)]);
            worker.run(start_ns);
        });
    }
    for (std::thread& t : threads) t.join();
    const int64_t end_ns = nowNs();

    // Merge.
    Violations violations;
    std::vector<FillRecord> fills;
    LatencyLog latency;
    uint64_t orders = 0, cancels = 0, fills_received = 0;
    for (ThreadResult& r : results) {
        violations.merge(r.violations);
        fills.insert(fills.end(), r.fills.begin(), r.fills.end());
        latency.order.insert(latency.order.end(), r.latency.order.begin(), r.latency.order.end());
        latency.order_service.insert(latency.order_service.end(), r.latency.order_service.begin(), r.latency.order_service.end());
        latency.cancel.insert(latency.cancel.end(), r.latency.cancel.begin(), r.latency.cancel.end());
        latency.send_lag.insert(latency.send_lag.end(), r.latency.send_lag.begin(), r.latency.send_lag.end());
        orders += r.orders;
        cancels += r.cancels;
        fills_received += r.fills_received;
    }
    uint64_t trades = 0;
    checkTrades(fills, violations, trades);

    const double measured_s = o.duration - o.warmup;
    const double achieved_rate = static_cast<double>(latency.order.size() + latency.cancel.size()) / measured_s;
    const bool passed = violations.total() == 0;

    std::string json = "{\n";
    json += "  \"passed\": " + std::string(passed ? "true" : "false") + ",\n";
    char buf[512];
    std::snprintf(buf, sizeof(buf),
                  "  \"config\": {\"host\": %s, \"port\": %u, \"sessions\": %d, \"threads\": %d, \"target_rate\": %.0f, "
                  "\"duration_s\": %.1f, \"warmup_s\": %.1f, \"seed\": %llu},\n",
                  jsonString(o.host).c_str(), static_cast<unsigned>(o.port), o.sessions, o.threads, o.rate,
                  o.duration, o.warmup, static_cast<unsigned long long>(o.seed));
    json += buf;
    std::snprintf(buf, sizeof(buf),
                  "  \"counts\": {\"orders\": %llu, \"cancels\": %llu, \"trades\": %llu, \"fills\": %llu},\n"
                  "  \"measured_rate\": %.0f,\n"
                  "  \"run_time_s\": %.2f,\n",
                  static_cast<unsigned long long>(orders), static_cast<unsigned long long>(cancels),
                  static_cast<unsigned long long>(trades), static_cast<unsigned long long>(fills_received),
                  achieved_rate, static_cast<double>(end_ns - start_ns) / 1e9);
    json += buf;
    json += "  \"order_latency\": " + latencyJson(latency.order) + ",\n";
    json += "  \"order_service_latency\": " + latencyJson(latency.order_service) + ",\n";
    json += "  \"cancel_latency\": " + latencyJson(latency.cancel) + ",\n";
    json += "  \"send_lag\": " + latencyJson(latency.send_lag) + ",\n";
    json += "  \"violations\": {";
    bool first = true;
    for (const auto& entry : violations.counts) {
        json += (first ? "" : ", ") + jsonString(entry.first) + ": " + std::to_string(entry.second);
        first = false;
    }
    json += "},\n  \"violation_examples\": [";
    for (std::size_t i = 0; i < violations.examples.size(); ++i) {
        json += (i ? ", " : "") + jsonString(violations.examples[i]);
    }
    json += "]\n}\n";

    std::fputs(json.c_str(), stdout);
    if (!o.json_path.empty()) {
        FILE* f = std::fopen(o.json_path.c_str(), "w");
        if (!f || std::fputs(json.c_str(), f) < 0 || std::fclose(f) != 0) {
            std::fprintf(stderr, "loadgen: cannot write %s\n", o.json_path.c_str());
        }
    }
    std::fprintf(stderr, "loadgen: %s: %llu orders, %llu cancels, %llu trades; order latency p50 %.1fus p99 %.1fus; %llu violations\n",
                 passed ? "PASSED" : "FAILED", static_cast<unsigned long long>(orders),
                 static_cast<unsigned long long>(cancels), static_cast<unsigned long long>(trades),
                 percentileUs(latency.order, 0.5), percentileUs(latency.order, 0.99),
                 static_cast<unsigned long long>(violations.total()));
    return passed ? 0 : 1;
}
