#include "platform.h"
#include <libproc.h>
#include <mach/mach_time.h>
#include <sys/proc_info.h>
#include <sys/sysctl.h>
#include <unistd.h>
#include <stdlib.h>

Err platform_hardware(HardwareInfo *out){
    long cores = sysconf(_SC_NPROCESSORS_ONLN);
    uint64_t ram = 0;
    size_t n = sizeof ram;
    int mib[2] = {CTL_HW, HW_MEMSIZE};
    if (cores <= 0 || sysctl(mib, 2, &ram, &n, NULL, 0) < 0 || !ram) {
        return IO_ERROR;
    }
    out->cores = (uint32_t)cores;
    out->ram_bytes = ram;
    return OK;
}

uint32_t platform_cpu_load(uint32_t cores){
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

Err platform_sample(pid_t pid, Telemetry *out){
    struct proc_taskinfo t;
    int got = proc_pidinfo(pid, PROC_PIDTASKINFO, 0, &t, sizeof t);
    if (got != (int)sizeof t) {
        return IO_ERROR;
    }
    mach_timebase_info_data_t scale;
    if (mach_timebase_info(&scale) != KERN_SUCCESS || !scale.denom) {
        return IO_ERROR;
    }
   
    long double ticks = (long double)t.pti_total_user + t.pti_total_system;
    long double us = ticks * scale.numer / scale.denom / 1000.0L;
    if (us < 0 || us > (long double)UINT64_MAX) {
        return LIMIT_ERROR;
    }
    out->rss_bytes = t.pti_resident_size;
    if (out->rss_bytes > out->peak_rss_bytes) {
        out->peak_rss_bytes = out->rss_bytes;
    }
    out->cpu_us = (uint64_t)us;
    out->faults = t.pti_faults < 0 ? 0 : (uint64_t)t.pti_faults;
    out->valid_mask = VALID_RSS | VALID_PEAK | VALID_CPU | VALID_FAULTS;
    out->sample_seq++;
    return OK;
}

Err platform_normalize_usage(const struct rusage *r, Telemetry *out)
{
    if (r->ru_maxrss < 0) {
        return LIMIT_ERROR;
    }
    uint64_t peak = (uint64_t)r->ru_maxrss;
    if (peak > out->peak_rss_bytes) {
        out->peak_rss_bytes = peak;
    }
    out->cpu_us = (uint64_t)r->ru_utime.tv_sec * 1000000 + r->ru_utime.tv_usec +(uint64_t)r->ru_stime.tv_sec * 1000000 + r->ru_stime.tv_usec;
    out->faults = (uint64_t)r->ru_minflt + (uint64_t)r->ru_majflt;
    out->valid_mask |= VALID_PEAK | VALID_CPU | VALID_FAULTS;
    return OK;
}

