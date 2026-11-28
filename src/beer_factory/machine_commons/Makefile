CC ?= cc
CPPFLAGS += -D_POSIX_C_SOURCE=200809L -I.
CFLAGS ?= -std=c11 -Wall -Wextra -Wpedantic -Werror -O2

.PHONY: test
test: build/test-simulation-clock
	./build/test-simulation-clock

build/test-simulation-clock: tests/test_simulation_clock.c simulation_clock.h
	mkdir -p build
	$(CC) $(CPPFLAGS) $(CFLAGS) -UNDEBUG $< -o $@
