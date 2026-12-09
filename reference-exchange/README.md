# Reference exchange

A complete exchange that implements [`contract/PROTOCOL.md`](../contract/PROTOCOL.md). The platform uses it in two ways:

- **As the correctness reference.** A submission's replies to a fixed sequence of orders are compared byte for byte with this exchange's replies to the same sequence.
- **As starter code.** You can fork it and make it faster. It is written to be easy to read and obviously correct, not to be fast.

## Build, run, test

From the repository root:

```bash
make -C reference-exchange                         # builds reference-exchange/build/reference-exchange
reference-exchange/build/reference-exchange        # serves on port 9000; --port N to change, 0 for any free port
make -C reference-exchange test                    # both test suites; the server tests need python3 and pytest
```

In Docker:

```bash
docker build -f reference-exchange/Dockerfile -t reference-exchange .
docker run --rm -p 9000:9000 reference-exchange
```

It prints `listening on port N` once it accepts connections. It exits 0 on SIGTERM or SIGINT after printing a summary, and exits 1 if it cannot listen. `--version` prints the version.

## How it is put together

| File | What it does |
|---|---|
| `OrderBook.h`, `OrderBook.cpp` | Matching, with no I/O. Validates an order, matches it, rests what is left, and hands each reply to a `ReplySink` in the order the protocol requires |
| `Server.h`, `Server.cpp` | One thread and one epoll loop. Accepts connections, cuts each byte stream into messages, calls the book, and writes the replies back |
| `main.cpp` | Arguments, signals and logging |
| `tests/test_order_book.cpp` | The matching rules, checked reply by reply |
| `tests/test_server.py` | The built binary over real TCP |

The book keeps one sorted map of price levels per side. Each level is a FIFO list of resting orders. An index maps (session, order id) to the order's position in its list, so a fill from the front of a level and a cancel from the middle are both O(1). Prices are `int64` ticks throughout.

Every connection is a session with a number from a counter, never a reused one. Order ids are looked up per session, so two clients can both use id 1.

## Behaviour beyond the protocol

PROTOCOL.md leaves these open. This exchange:

- disconnects a client that sends a malformed message, after sending the replies to its earlier valid messages;
- when a client shuts down its sending side, sends everything still owed to it, then closes. So a client can send all its orders and read until EOF;
- disconnects a client that leaves more than 64 MiB of replies unread;
- delivers nothing for fills of orders whose session has closed. The orders themselves stay in the book, as the protocol requires.

## Performance

Measured with one client on loopback, one order in flight at a time, the round trip from sending a NEW_ORDER to receiving its last reply takes about 30 µs at p50 and 43 µs at p99 over 100,000 orders. Most of that is the kernel: the TCP loopback path and waking the processes. One order sweeping 200,000 resting orders takes about 0.06 s.

Places a faster exchange might start:

- `std::map` and `std::list` allocate on every new price level and order. A pool, or arrays indexed by price, avoids that.
- Each loop pass makes one `read` per readable client and one `send` per client with replies. Busy-polling instead of sleeping in `epoll_wait` removes the wake-up cost, at the price of a whole core.
- Replies are copied into per-session buffers. They could be built directly in place.

Whatever you change, `make test` has to keep passing. Matching that is fast but wrong scores nothing.
