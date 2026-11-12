#ifndef CLUSTER_TIME_H
#define CLUSTER_TIME_H

#include <stdint.h>
#include "errors.h"

Err monotonic_now(uint64_t *out);
uint64_t deadline_after(uint64_t now, uint64_t duration);
int deadline_poll_ms(uint64_t now, uint64_t deadline, int ceiling_ms);

#endif
