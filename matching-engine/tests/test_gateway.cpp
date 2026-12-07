// Regression tests for the WebSocket gateway's connection handling.
//
// Until a client finishes its HTTP upgrade headers, the gateway buffers whatever
// it sends. It used to buffer without limit, so a client that never sent the
// terminating blank line could grow the gateway's memory indefinitely.
//
// Starts a real TCPServer on a spare port (the engine itself is not started;
// orders just queue). Build and run:
//   g++ -std=c++17 -pthread -I matching-engine matching-engine/tests/test_gateway.cpp matching-engine/networking/TCPServer.cpp matching-engine/MatchingEngine.cpp matching-engine/Order.cpp -o /tmp/test_gateway
//   /tmp/test_gateway

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <cassert>
#include <cerrno>
#include <chrono>
#include <iostream>
#include <string>
#include <thread>

#include "../MatchingEngine.h"
#include "../networking/TCPServer.h"

namespace {

constexpr int kPort = 18080;

int connectToGateway() {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    assert(fd >= 0);
    timeval timeout{2, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(kPort);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    int rc = connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    assert(rc == 0 && "gateway is not accepting connections");
    return fd;
}

// True if the server has closed the connection; false if it is still open and
// simply has nothing to say (the receive timed out).
bool serverClosed(int fd) {
    char buf[256];
    for (;;) {
        ssize_t n = recv(fd, buf, sizeof(buf), 0);
        if (n == 0) return true;
        if (n < 0) return errno == ECONNRESET;
        // Discard anything the server sent and keep waiting for the close.
    }
}

void unterminatedHeadersAreCutOff() {
    int fd = connectToGateway();
    // Keep sending plausible header lines but never the blank line that ends them.
    std::string line = "X-Padding: " + std::string(100, 'a') + "\r\n";
    std::string request = "GET / HTTP/1.1\r\n";
    while (request.size() < 64 * 1024) request += line;

    // The server may hang up part-way through; a failed send is expected then.
    send(fd, request.data(), request.size(), MSG_NOSIGNAL);

    assert(serverClosed(fd) && "gateway kept buffering headers past the cap");
    close(fd);
}

void normalHandshakeStillUpgrades() {
    int fd = connectToGateway();
    const std::string request =
        "GET / HTTP/1.1\r\n"
        "Host: localhost\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
        "Sec-WebSocket-Version: 13\r\n\r\n";

    // Split across packets so the partial-header path is exercised too.
    for (size_t i = 0; i < request.size(); i += 16) {
        send(fd, request.data() + i, std::min<size_t>(16, request.size() - i), MSG_NOSIGNAL);
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

    std::string response;
    char buf[512];
    while (response.find("\r\n\r\n") == std::string::npos) {
        ssize_t n = recv(fd, buf, sizeof(buf), 0);
        assert(n > 0 && "no upgrade response");
        response.append(buf, static_cast<size_t>(n));
    }
    assert(response.find(" 101 ") != std::string::npos);
    // RFC 6455 section 1.3 worked example for this key.
    assert(response.find("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=") != std::string::npos);
    close(fd);
}

}  // namespace

int main() {
    MatchingEngine engine;
    TCPServer server(kPort, engine);
    server.start();

    unterminatedHeadersAreCutOff();
    normalHandshakeStillUpgrades();

    server.stop();
    std::cout << "gateway connection handling: all tests passed\n";
    return 0;
}
