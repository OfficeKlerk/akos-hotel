CC ?= cc
CFLAGS ?= -std=c11 -O2 -Wall -Wextra -pedantic
PROGS = hotel_server hotel_client hotel_observer

all: $(PROGS)

hotel_%: hotel_%.c common.c net.c hotel.h
	$(CC) $(CFLAGS) $< common.c net.c -o $@

test: all
	./tests/run_tests.sh

clean:
	rm -f $(PROGS)
	rm -rf tests/out

.PHONY: all test clean
