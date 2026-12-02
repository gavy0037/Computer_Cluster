# -iquote (not -I) so include/time.h never shadows the system <time.h>
CC      ?= cc
CFLAGS  ?= -std=c11 -Wall -Wextra -Wpedantic -O2 -g
CPPFLAGS = -D_GNU_SOURCE -iquote include
LDLIBS   = -pthread

COMMON    = $(wildcard src/common/*.c)
SCHEDULER = $(wildcard src/scheduler/*.c) src/client/parser.c
WORKER    = $(wildcard src/worker/*.c)
CLIENT    = $(wildcard src/client/*.c)

# make            -> all three executables
# make scheduler  -> only the scheduler (same for worker / client)
all: scheduler worker client

scheduler: $(COMMON) $(SCHEDULER) $(wildcard include/*.h src/scheduler/*.h src/client/*.h)
	$(CC) $(CPPFLAGS) $(CFLAGS) -o $@ $(COMMON) $(SCHEDULER) $(LDLIBS)

worker: $(COMMON) $(WORKER) $(wildcard include/*.h src/worker/*.h)
	$(CC) $(CPPFLAGS) $(CFLAGS) -o $@ $(COMMON) $(WORKER) $(LDLIBS)

client: $(COMMON) $(CLIENT) $(wildcard include/*.h src/client/*.h)
	$(CC) $(CPPFLAGS) $(CFLAGS) -o $@ $(COMMON) $(CLIENT) $(LDLIBS)

clean:
	rm -f scheduler worker client

.PHONY: all clean
