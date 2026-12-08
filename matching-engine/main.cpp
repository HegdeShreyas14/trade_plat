#include <cstdio>
#include <iostream>
#include <thread>
#include <chrono>

#include "MatchingEngine.h"
#include "networking/TCPServer.h"

int main() {
    // stdout is fully buffered when it is not a terminal, which under docker it
    // never is: the metrics printed every second sat in a 4 KiB buffer and reached
    // `docker logs` minutes late, or never if the engine was killed. std::cout
    // writes through stdout, so line-buffering it fixes both.
    std::setvbuf(stdout, nullptr, _IOLBF, 0);

    std::cout << "Starting Trading Benchmark Evaluator Runtime...\n";

    MatchingEngine engine;
    engine.start();

    // Start TCP Epoll Gateway 
    // Passes reference to engine for bot connections
    TCPServer server(8080, engine);
    server.start();

    std::cout << "==========================================\n";
    std::cout << "TCP Server accepting connections on port 8080\n";
    std::cout << "Order string format sent by bots: <ID> <B/S> <QTY> <PRICE>\n";
    std::cout << "Example: 1 B 100 105.0\n";
    std::cout << "Engine is running in headless daemon mode.\n";
    std::cout << "==========================================\n";

    // Run daemonized, loop infinitely
    while(true) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }
}
