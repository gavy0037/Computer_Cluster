#include "internal.h"
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

static Err natural(const char *s, uint64_t max, bool positive, uint64_t *out){
    if (!s[0] || s[0] == '-') {
        return INVALID_ARGUMENT;
    }
    for (const char *p = s; *p; p++) {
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
// shared by the client and the scheduler,which never trusts the client
Err validate_submit(const SubmitRequest *r, ErrorDetail *why)
{
    const char *text = NULL;
    if (!r->binary || !r->binary[0] || strlen(r->binary) >= MAX_PATH_BYTES) {
        text = "submit requires an executable path (at most 4095 bytes).";
    } else if (!r->resources.cores || !r->resources.ram_bytes || !r->time_seconds ||
               r->priority < 1 || r->priority > 3) {
        text = "Required: -cores N -ram MB -time SEC -prio 1|2|3 (positive integers).";
    } else if (r->every_seconds && r->dependency_count) {
        text = "-every cannot be combined with -depends-on.";
    } else if (r->dependency_count > PENDING_CAPACITY) {
        text = "Invalid dependency list.";
    }
    if (!text) {
        return OK;
    }
    why->code = INVALID_ARGUMENT;
    snprintf(why->text, sizeof why->text, "%s", text);
    return INVALID_ARGUMENT;
}

// parses 1,2,g3 into job and group references
static Err parse_dependencies(const char *list, SubmitRequest *r)
{
    const char *p = list;
    while (*p) {
        DependencyKind kind = DEP_JOB;
        if (*p == 'g') {
            kind = DEP_GROUP;
            p++;
        }
        char digits[24];
        size_t n = strcspn(p, ",");
        if (!n || n >= sizeof digits || r->dependency_count >= PENDING_CAPACITY) {
            return INVALID_ARGUMENT;
        }
        memcpy(digits, p, n);
        digits[n] = 0;
        uint64_t id;
        if (natural(digits, UINT64_MAX, true, &id) != OK) {
            return INVALID_ARGUMENT;
        }
        r->dependencies[r->dependency_count++] = (DependencyRef){kind, id};
        p += n;
        if (*p == ',' && !*++p) {
            return INVALID_ARGUMENT;
        }
    }
    return r->dependency_count ? OK : INVALID_ARGUMENT;
}

static Err parse_submit_tokens(char **v, size_t n, SubmitRequest *out, ErrorDetail *why)
{
    static const char *const flags[] = {"-cores", "-ram", "-time", "-prio", "-gpu",
                                        "-group", "-every", "-depends-on", "-preemptible"};
    SubmitRequest r = {0};
    unsigned seen = 0;
    Err e = INVALID_ARGUMENT;
    why->text[0] = 0;
    if (n < 2 || strcmp(v[0], "submit") != 0) {
        snprintf(why->text, sizeof why->text, "submit requires an executable path (at most 4095 bytes).");
        goto done;
    }
    r.binary = strdup(v[1]);
    if (!r.binary) {
        e = IO_ERROR;
        goto done;
    }
    for (size_t i = 2; i < n; i++) {
        size_t f = 0;
        while (f < 9 && strcmp(v[i], flags[f])) {
            f++;
        }
        if (f == 9) {
            snprintf(why->text, sizeof why->text, "Unknown submit flag '%.64s'.", v[i]);
            goto done;
        }
        if (seen & (1u << f)) {
            snprintf(why->text, sizeof why->text, "Duplicate flag '%s'.", flags[f]);
            goto done;
        }
        seen |= 1u << f;
        if (f == 8) {
            r.preemptible = true;
            continue;
        }
        if (++i >= n) {
            snprintf(why->text, sizeof why->text, "Missing flag value.");
            goto done;
        }
        if (f == 7) {
            if (parse_dependencies(v[i], &r) != OK) {
                snprintf(why->text, sizeof why->text, "Invalid dependency list.");
                goto done;
            }
            continue;
        }
        uint64_t value = 0;
        uint64_t max = f == 1 ? UINT64_MAX / BYTES_PER_MIB : f == 5 ? UINT64_MAX : UINT32_MAX;
        if (natural(v[i], max, f != 4, &value) != OK || (f == 3 && value > 3)) {
            snprintf(why->text, sizeof why->text, "Invalid numeric flag value '%.64s'.", v[i]);
            goto done;
        }
        switch (f) {
        case 0: r.resources.cores = (uint32_t)value; break;
        case 1: r.resources.ram_bytes = value * BYTES_PER_MIB; break;
        case 2: r.time_seconds = (uint32_t)value; break;
        case 3: r.priority = (uint8_t)value; break;
        case 4: r.resources.gpus = (uint32_t)value; break;
        case 5: r.group_id = value; break;
        case 6: r.every_seconds = (uint32_t)value; break;
        }
    }
    e = validate_submit(&r, why);
    if (e == OK) {
        *out = r;
        r = (SubmitRequest){0};
    }
done:
    submit_request_free(&r);
    if (e != OK) {
        why->code = e;
    }
    return e;
}

Err parse_submit(const char *line, SubmitRequest *out, ErrorDetail *why)
{
    char **v = NULL;
    size_t n = 0;
    Err e = tokens(line, &v, &n);
    if (e == OK) {
        e = parse_submit_tokens(v, n, out, why);
        tokens_free(v, n);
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
    why->text[0] = 0;
    if (!strcmp(v[0], "submit")) {
        c.kind = CMD_SUBMIT;
        e = parse_submit_tokens(v, n, &c.submit, why);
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
