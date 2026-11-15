#include "internal.h"
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

enum SubmitFlag {

    FLAG_CORES = 1u << 0,        // CPU cores the scheduler must reserve
    FLAG_RAM = 1u << 1,          // Max memory in MB (worker kills the job if it goes over)
    FLAG_TIME = 1u << 2,         // Max wall-clock time in seconds before it gets killed
    FLAG_PRIORITY = 1u << 3,     // Queue priority from 1 (highest) to 3 (lowest)
    FLAG_GPU = 1u << 4,          // Number of GPUs needed (defaults to 0)
    FLAG_DEPENDENCIES = 1u << 5, // Wait for these specific jobs to finish before queuing this one
    FLAG_GROUP = 1u << 6,        // Put this job in a group so future jobs can depend on it
    FLAG_PREEMPTIBLE = 1u << 7,  // Can be temporarily killed to make room for a Priority 1 job
    FLAG_EVERY = 1u << 8,        // Makes this a recurring cron template instead of a normal job
};

static Err natural(const char *s, uint64_t max, bool positive, uint64_t *out){
    if (!s[0] || s[0] == '-') {
        return INVALID_ARGUMENT;
    }
    for (char *p = s; *p; p++) {
        if (*p < '0' || *p > '9') {
            return INVALID_ARGUMENT;
        }
    }
    errno = 0;
    char *end;
    unsigned long long n = strtoull(s, &end, 10);
    if (errno || *end || n > max || (positive && !n)) {
        return INVALID_ARGUMENT;
    }
    *out = n;
    return OK;
}

bool username_valid(const char *s){
    size_t n = strlen(s);
    if (n < 1 || n >= USERNAME_BYTES) {
        return false;
    }
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)s[i];
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
              c == '_' || c == '-' || c == '.')) {
            return false;
        }
    }
    return true;
}
static void tokens_free(char **v, size_t n){
    for (size_t i = 0; i < n; i++) {
        free(v[i]);
    }
    free(v);
}
static Err tokens(const char *line, char ***out, size_t *count)
{
    char **v = NULL;
    size_t n = 0;
    const char *p = line;
    while (*p) {
        while (*p == ' ' || *p == '\t') {
            p++;
        }
        if (!*p) {
            break;
        }
        Buffer word = {0};
        char quote = 0;
        bool began = false;
        while (*p && (quote || (*p != ' ' && *p != '\t'))) {
            char c = *p++;
            began = true;
            if (c == '\'' || c == '"') {
                if (!quote) {
                    quote = c;
                } else if (quote == c) {
                    quote = 0;
                } else if (buffer_append(&word, &c, 1) != OK) {
                    goto memory;
                }
            } else if (c == '\\' && *p && quote != '\'') {
                c = *p++;
                if (buffer_append(&word, &c, 1) != OK) {
                    goto memory;
                }
            } else if (buffer_append(&word, &c, 1) != OK) {
                goto memory;
            }
        }
        if (quote || !began || word.len >= MAX_PATH_BYTES) {
            buffer_free(&word);
            tokens_free(v, n);
            return INVALID_ARGUMENT;
        }
        char zero = 0;
        if (buffer_append(&word, &zero, 1) != OK) {
            goto memory;
        }
        if (n >= 128) {
            buffer_free(&word);
            tokens_free(v, n);
            return LIMIT_ERROR;
        }
        void *next = realloc(v, (n + 1) * sizeof *v);
        if (!next) {
            goto memory;
        }
        v = next;
        v[n++] = (char *)word.data;
        continue;
    memory:
        buffer_free(&word);
        tokens_free(v, n);
        return IO_ERROR;
    }
    *out = v;
    *count = n;
    return OK;
}
static Err dependencies(char *text, SubmitRequest *r)
{
    if (!text[0] || text[0] == ',' || text[strlen(text) - 1] == ',' || strstr(text, ",,")) {
        return INVALID_ARGUMENT;
    }
    char *save = NULL;
    for (char *p = strtok_r(text, ",", &save); p; p = strtok_r(NULL, ",", &save)) {
        DependencyKind kind = DEP_JOB;
        if (*p == 'g') {
            kind = DEP_GROUP;
            p++;
        }
        uint64_t id;
        if (natural(p, UINT64_MAX, true, &id) != OK || r->dependency_count >= PENDING_CAPACITY) {
            return INVALID_ARGUMENT;
        }
        for (size_t i = 0; i < r->dependency_count; i++) {
            if (r->dependencies[i].kind == kind && r->dependencies[i].id == id) {
                return INVALID_ARGUMENT;
            }
        }
        r->dependencies[r->dependency_count++] = (DependencyRef){kind, id};
    }
    return OK;
}

Err validate_submit(const SubmitRequest *r, ErrorDetail *why)
{
    if (r->dependency_count || r->group_id || r->preemptible || r->every_seconds) {
        why->code = BAD_STATE;
        snprintf(why->text, sizeof why->text, "This option is added in M3");
        return BAD_STATE;
    }
    if (!r->binary || !r->binary[0] || !r->resources.cores || !r->resources.ram_bytes ||
        !r->time_seconds || r->priority < 1 || r->priority > 3 ||
        (r->every_seconds && r->dependency_count)) {
        why->code = INVALID_ARGUMENT;
        snprintf(
            why->text, sizeof why->text, "invalid resources/priority or every with dependencies");
        return INVALID_ARGUMENT;
    }
    return OK;
}
Err parse_submit(const char *line, SubmitRequest *out, ErrorDetail *why)
{
    char **v = NULL;
    size_t n = 0;
    SubmitRequest r = {0};
    unsigned seen = 0;
    Err e = tokens(line, &v, &n);
    if (e != OK) {
        return e;
    }
    if (n < 2 || strcmp(v[0], "submit") != 0) {
        e = INVALID_ARGUMENT;
        goto done;
    }
    r.binary = strdup(v[1]);
    if (!r.binary) {
        e = IO_ERROR;
        goto done;
    }
    for (size_t i = 2; i < n; i++) {
        const char *flag = v[i];
        unsigned bit = 0;
        uint64_t value = 0;
        if (!strcmp(flag, "-cores")) {
            bit = FLAG_CORES;
        } else if (!strcmp(flag, "-ram")) {
            bit = FLAG_RAM;
        } else if (!strcmp(flag, "-time")) {
            bit = FLAG_TIME;
        } else if (!strcmp(flag, "-prio")) {
            bit = FLAG_PRIORITY;
        } else if (!strcmp(flag, "-gpu")) {
            bit = FLAG_GPU;
        } else if (!strcmp(flag, "-depends-on")) {
            bit = FLAG_DEPENDENCIES;
        } else if (!strcmp(flag, "-group")) {
            bit = FLAG_GROUP;
        } else if (!strcmp(flag, "-preemptible")) {
            bit = FLAG_PREEMPTIBLE;
        } else if (!strcmp(flag, "-every")) {
            bit = FLAG_EVERY;
        } else {
            e = INVALID_ARGUMENT;
            goto done;
        }
        if (seen & bit) {
            e = INVALID_ARGUMENT;
            goto done;
        }
        seen |= bit;
        if (bit == FLAG_PREEMPTIBLE) {
            r.preemptible = true;
            continue;
        }
        if (++i >= n) {
            e = INVALID_ARGUMENT;
            goto done;
        }
        if (bit == FLAG_DEPENDENCIES) {
            e = dependencies(v[i], &r);
            if (e != OK) {
                goto done;
            }
            continue;
        }
        e = natural(v[i], bit == FLAG_GROUP ? UINT64_MAX : UINT32_MAX, bit != FLAG_GPU, &value);
        if (e != OK) {
            goto done;
        }
        switch (bit) {
        case FLAG_CORES:
            r.resources.cores = (uint32_t)value;
            break;
        case FLAG_RAM:
            r.resources.ram_bytes = value * BYTES_PER_MIB;
            break;
        case FLAG_TIME:
            r.time_seconds = (uint32_t)value;
            break;
        case FLAG_PRIORITY:
            if (value > 3) {
                e = INVALID_ARGUMENT;
                goto done;
            }
            r.priority = (uint8_t)value;
            break;
        case FLAG_GPU:
            r.resources.gpus = (uint32_t)value;
            break;
        case FLAG_GROUP:
            r.group_id = value;
            break;
        case FLAG_EVERY:
            r.every_seconds = (uint32_t)value;
            break;
        }
    }
    const unsigned required = FLAG_CORES | FLAG_RAM | FLAG_TIME | FLAG_PRIORITY;
    if ((seen & required) != required) {
        e = INVALID_ARGUMENT;
        goto done;
    }
    e = validate_submit(&r, why);
    if (e == OK) {
        *out = r;
        r = (SubmitRequest){0};
    }
done:
    submit_request_free(&r);
    tokens_free(v, n);
    if (e != OK) {
        why->code = e;
        snprintf(why->text, sizeof why->text, "invalid submit; require -cores -ram -time -prio");
    }
    return e;
}

void command_free(Command *c)
{
    submit_request_free(&c->submit);
    *c = (Command){0};
}

Err parse_command(const char *line, Command *out, ErrorDetail *why)
{
    char **v = NULL;
    size_t n = 0;
    Err e = tokens(line, &v, &n);
    if (e != OK) {
        return e;
    }
    Command c = {0};
    if (!n) {
        tokens_free(v, n);
        return INVALID_ARGUMENT;
    }
    if (!strcmp(v[0], "submit")) {
        c.kind = CMD_SUBMIT;
        e = parse_submit(line, &c.submit, why);
    } else if (n == 1 && !strcmp(v[0], "nodes")) {
        c.kind = CMD_NODES;
    } else if (n == 1 && !strcmp(v[0], "crons")) {
        c.kind = CMD_CRONS;
    } else if (n == 1 && !strcmp(v[0], "exit")) {
        c.kind = CMD_EXIT;
    } else if (n >= 2) {
        e = natural(v[1], UINT64_MAX, true, &c.id);
        if (!strcmp(v[0], "status") && n == 2) {
            c.kind = CMD_STATUS;
        } else if (!strcmp(v[0], "cancel") && n == 2) {
            c.kind = CMD_CANCEL;
        } else if (!strcmp(v[0], "migrate") && n == 2) {
            c.kind = CMD_MIGRATE;
        } else if (!strcmp(v[0], "cancel-cron") && n == 2) {
            c.kind = CMD_CANCEL_CRON;
        } else if (!strcmp(v[0], "logs") && (n == 2 || (n == 3 && !strcmp(v[2], "-f")))) {
            c.kind = CMD_LOGS;
            c.follow = n == 3;
        } else {
            e = INVALID_ARGUMENT;
        }
    } else {
        e = INVALID_ARGUMENT;
    }
    tokens_free(v, n);
    if (e == OK) {
        *out = c;
    } else {
        command_free(&c);
    }
    return e;
}
