#include "platform.h"
#include <dirent.h>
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

Err platform_sample(pid_t pid, Telemetry *out)
{
    char path[128], line[8192];
    snprintf(path, sizeof path, "/proc/%ld/stat", (long)pid);
    FILE *f = fopen(path, "r");
    if (!f) {
        return IO_ERROR;
    }
    bool read_ok = fgets(line, sizeof line, f) != NULL;
    fclose(f);
    if (!read_ok) {
        return IO_ERROR;
    }
    char *close_paren = strrchr(line, ')');
    if (!close_paren || close_paren[1] != ' ') {
        return IO_ERROR;
    }
    char *save = NULL, *token = strtok_r(close_paren + 2, " ", &save);
    uint64_t minor = 0, major = 0, user = 0, system = 0;
    unsigned field = 3;
    for (; token;  field++) {
        if (field == 10) {
            minor = strtoull(token, NULL, 10);
        }
        if (field == 12) {
            major = strtoull(token, NULL, 10);
        }
        if (field == 14) {
            user = strtoull(token, NULL, 10);
        }
        if (field == 15) {
            system = strtoull(token, NULL, 10);
        }
        if (field == 15) {
            break;
        }
        token = strtok_r(NULL, " ", &save);
    }
    if (field < 15) {
        return IO_ERROR;
    }
    long ticks = sysconf(_SC_CLK_TCK), page = sysconf(_SC_PAGESIZE);
    if (ticks <= 0 || page <= 0) {
        return IO_ERROR;
    }
    snprintf(path, sizeof path, "/proc/%ld/statm", (long)pid);
    f = fopen(path, "r");
    if (!f) {
        return IO_ERROR;
    }
    unsigned long long virtual_pages = 0, resident_pages = 0;
    int rc = fscanf(f, "%llu %llu", &virtual_pages, &resident_pages);
    fclose(f);
    if (rc != 2) {
        return IO_ERROR;
    }
    if (resident_pages > UINT64_MAX / (uint64_t)page) {
        return LIMIT_ERROR;
    }
    out->rss_bytes = (uint64_t)resident_pages * (uint64_t)page;
    if (out->rss_bytes > out->peak_rss_bytes) {
        out->peak_rss_bytes = out->rss_bytes;
    }
    out->faults = minor + major;
    uint64_t cpu = user + system;
    out->cpu_us =
        (cpu / (uint64_t)ticks) * 1000000 + (cpu % (uint64_t)ticks) * 1000000 / (uint64_t)ticks;
    out->valid_mask = VALID_RSS | VALID_PEAK | VALID_FAULTS | VALID_CPU;

    return OK;
}

Err platform_normalize_usage(const struct rusage *r, Telemetry *out)
{
    if (r->ru_maxrss < 0 || (uint64_t)r->ru_maxrss > UINT64_MAX / 1024) {
        return LIMIT_ERROR;
    }
    uint64_t peak = (uint64_t)r->ru_maxrss * 1024;
    if (peak > out->peak_rss_bytes) {
        out->peak_rss_bytes = peak;
    }
    out->cpu_us = (uint64_t)r->ru_utime.tv_sec * 1000000 + r->ru_utime.tv_usec +
                  (uint64_t)r->ru_stime.tv_sec * 1000000 + r->ru_stime.tv_usec;
    out->faults = (uint64_t)r->ru_minflt + (uint64_t)r->ru_majflt;
    out->valid_mask |= VALID_PEAK | VALID_CPU | VALID_FAULTS;
    return OK;
}

// counts the live processes whose process group is group (a job and everything it forked)
uint32_t platform_group_size(pid_t group){
    DIR *d = opendir("/proc");
    if(!d) return 0;
    uint32_t n = 0;
    struct dirent *e;
    while((e = readdir(d))){
        if(e->d_name[0] < '0' || e->d_name[0] > '9') continue;
        char path[300], buf[512];
        snprintf(path, sizeof path, "/proc/%s/stat", e->d_name);
        FILE *f = fopen(path, "r");
        if(!f) continue;
        size_t len = fread(buf, 1, sizeof buf - 1, f);
        fclose(f);
        buf[len] = 0;
        char *p = strrchr(buf, ')'); // the name can contain spaces, fields start after the last ')'
        char state;
        int ppid, pgrp;
        if(p && sscanf(p + 1, " %c %d %d", &state, &ppid, &pgrp) == 3 && pgrp == group && state != 'Z') n++;
    }
    closedir(d);
    return n;
}


