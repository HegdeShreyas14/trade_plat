CXX      ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -pedantic
CPPFLAGS += -I../contract -I.
LDLIBS   += -pthread
BUILD    := build

.PHONY: all test clean

all: $(BUILD)/loadgen

$(BUILD):
	mkdir -p $(BUILD)

$(BUILD)/loadgen: loadgen.cpp Tracker.cpp Tracker.h ../contract/exchange_protocol.h | $(BUILD)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) loadgen.cpp Tracker.cpp -o $@ $(LDLIBS)

$(BUILD)/test_tracker: tests/test_tracker.cpp Tracker.cpp Tracker.h ../contract/exchange_protocol.h | $(BUILD)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) tests/test_tracker.cpp Tracker.cpp -o $@

# The end-to-end tests run the load generator against the reference exchange and
# against deliberately broken fakes; they build the reference exchange too.
test: $(BUILD)/test_tracker $(BUILD)/loadgen
	./$(BUILD)/test_tracker
	$(MAKE) -C ../reference-exchange all
	python3 -m pytest -q tests

clean:
	rm -rf $(BUILD)
