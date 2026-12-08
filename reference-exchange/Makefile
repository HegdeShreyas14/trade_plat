CXX      ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -pedantic
CPPFLAGS += -I../contract -I.
BUILD    := build

.PHONY: all test clean

SOURCES  := main.cpp Server.cpp OrderBook.cpp
HEADERS  := Server.h OrderBook.h ../contract/exchange_protocol.h

all: $(BUILD)/reference-exchange

$(BUILD):
	mkdir -p $(BUILD)

$(BUILD)/reference-exchange: $(SOURCES) $(HEADERS) | $(BUILD)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(SOURCES) -o $@

$(BUILD)/test_order_book: tests/test_order_book.cpp OrderBook.cpp OrderBook.h ../contract/exchange_protocol.h | $(BUILD)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) tests/test_order_book.cpp OrderBook.cpp -o $@

# The server tests start the built binary and talk to it with contract/protocol.py.
test: $(BUILD)/test_order_book $(BUILD)/reference-exchange
	./$(BUILD)/test_order_book
	python3 -m pytest -q tests

clean:
	rm -rf $(BUILD)
