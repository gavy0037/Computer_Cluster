#ifndef CLUSTER_PLATFORM_H
#define CLUSTER_PLATFORM_H
#include "types.h"
#include <sys/resource.h>
typedef struct {
    uint32_t cores;     // CPU-core count detected from the host operating system
    uint64_t ram_bytes; // Physical RAM detected on the host, measured in bytes
} HardwareInfo;
Err platform_hardware(HardwareInfo *out);
Err platform_sample(pid_t pid, Telemetry *out);
Err platform_normalize_usage(const struct rusage *raw, Telemetry *out);
uint32_t platform_cpu_load(uint32_t real_cores);
uint32_t platform_group_size(pid_t group);
#endif
