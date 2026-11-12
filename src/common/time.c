/* STEP A-M1.1-C1 */
#include "../../include/time.h"
#include "../../include/constant.h"
#include "../../include/errors.h"
#include <limits.h>
#include <stdint.h>
#include <time.h>

Err monotonic_now(uint64_t *out){
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t) < 0) {
        return IO_ERROR;
    }
    if ((uint64_t)t.tv_sec > UINT64_MAX / NS_PER_SECOND) {
        return LIMIT_ERROR;
    }
    *out = (uint64_t)t.tv_sec * NS_PER_SECOND + (uint64_t)t.tv_nsec;
    return OK;
}

uint64_t deadline_after(uint64_t now, uint64_t duration){
    return duration > UINT64_MAX - now ? UINT64_MAX : now + duration;
}

int deadline_poll_ms(uint64_t now, uint64_t deadline, int ceiling_ms){
    if (deadline <= now) {
        return 0;
    }
    uint64_t delta = deadline - now;
    uint64_t ms = delta / NS_PER_MS + (delta % NS_PER_MS != 0); // the last thing is for rounding up
    if(ms > (uint64_t)ceiling_ms){
        ms = (uint64_t)ceiling_ms;
    }
    return (int)ms;
}