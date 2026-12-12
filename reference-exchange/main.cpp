// The platform's reference exchange: the protocol in README.md, over TCP.
//
//   reference-exchange [--port N]   serve on port N (default 9000; 0 picks a free port)
//   reference-exchange --version
//
// Prints "listening on port N" once it accepts connections. Exits 0 after
// SIGTERM or SIGINT, 1 if it cannot listen, and 2 on bad arguments.
#include <sys/signalfd.h>
#include <unistd.h>

#include <cerrno>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#include "Server.h"

namespace {

constexpr const char* kVersion = "reference-exchange 0.1 (protocol version 1)";

int usage() {
    std::fprintf(stderr, "usage: reference-exchange [--port N] | --version\n");
    return 2;
}

bool parsePort(const char* text, uint16_t& port) {
    char* end = nullptr;
    errno = 0;
    const long value = std::strtol(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' || value < 0 || value > 65535) return false;
    port = static_cast<uint16_t>(value);
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    // Line-buffered even when stdout is a pipe (docker logs, a test harness), so
    // each line appears when it is written, not when a 4 KiB buffer fills.
    std::setvbuf(stdout, nullptr, _IOLBF, 0);

    uint16_t port = protocol::kPort;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--version") == 0) {
            std::printf("%s\n", kVersion);
            return 0;
        }
        if (std::strcmp(argv[i], "--port") == 0 && i + 1 < argc) {
            if (!parsePort(argv[++i], port)) return usage();
            continue;
        }
        return usage();
    }

    // Take SIGTERM and SIGINT as readable events in the server's epoll loop
    // instead of interrupting it, so a stop can never fall between two checks.
    sigset_t stop_signals;
    sigemptyset(&stop_signals);
    sigaddset(&stop_signals, SIGTERM);
    sigaddset(&stop_signals, SIGINT);
    if (sigprocmask(SIG_BLOCK, &stop_signals, nullptr) < 0) {
        std::perror("sigprocmask");
        return 1;
    }
    const int stop_fd = signalfd(-1, &stop_signals, SFD_CLOEXEC);
    if (stop_fd < 0) {
        std::perror("signalfd");
        return 1;
    }

    Server server;
    std::string error;
    if (!server.listen(port, error)) {
        std::fprintf(stderr, "reference-exchange: %s\n", error.c_str());
        return 1;
    }
    std::printf("%s listening on port %u\n", kVersion, static_cast<unsigned>(server.port()));

    const bool clean = server.run(stop_fd);
    close(stop_fd);

    const Server::Stats& stats = server.stats();
    std::printf("stopped: %llu sessions, %llu messages, %llu trades, %zu orders resting, "
                "%llu replies to closed sessions dropped, %llu sessions closed for malformed "
                "messages, %llu for not reading\n",
                static_cast<unsigned long long>(stats.sessions_opened),
                static_cast<unsigned long long>(stats.messages_received),
                static_cast<unsigned long long>(server.book().tradesExecuted()),
                server.book().restingOrders(),
                static_cast<unsigned long long>(stats.replies_dropped),
                static_cast<unsigned long long>(stats.sessions_dropped_malformed),
                static_cast<unsigned long long>(stats.sessions_dropped_slow));
    return clean ? 0 : 1;
}
