CXX      ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -pedantic
CPPFLAGS += -I../contract -I.
BUILD    := build

.PHONY: test clean

$(BUILD):
	mkdir -p $(BUILD)

$(BUILD)/test_order_book: tests/test_order_book.cpp OrderBook.cpp OrderBook.h ../contract/exchange_protocol.h | $(BUILD)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) tests/test_order_book.cpp OrderBook.cpp -o $@

test: $(BUILD)/test_order_book
	./$(BUILD)/test_order_book

clean:
	rm -rf $(BUILD)
