#include "platform.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

Err platform_hardware(HardwareInfo *out)
{
    long cores = sysconf(_SC_NPROCESSORS_ONLN);
    long pages = sysconf(_SC_PHYS_PAGES), size = sysconf(_SC_PAGESIZE);
    if (cores <= 0 || pages <= 0 || size <= 0 || (uint64_t)pages > UINT64_MAX / (uint64_t)size) {
        return IO_ERROR;
    }
    out->cores = (uint32_t)cores;
    out->ram_bytes = (uint64_t)pages * (uint64_t)size;
    return OK;
}

uint32_t platform_cpu_load(uint32_t cores)
{
    double load = 0;
    if (!cores || getloadavg(&load, 1) != 1) {
        return 10000;
    }
    double value = load * 10000.0 / cores;
    if (value < 0) {
        value = 0;
    }
    if (value > 10000) {
        value = 10000;
    }
    return (uint32_t)value;
}



