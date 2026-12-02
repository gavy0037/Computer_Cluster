#include "internal.h"
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

// printf into a growing buffer, this is how we build the multi line replies (nodes, status)
static void add(Buffer *b, const char *format, ...) {
    char line[1024];
    va_list args;
    va_start(args, format);
    int n = vsnprintf(line, sizeof line, format, args);
    va_end(args);
    if (n > 0) {
        buffer_append(b, line, (size_t)n < sizeof line ? (size_t)n : sizeof line - 1);
    }
}

// sends the whole built up text as 1 reply. we put a 0 at the end so its a proper c string, and free the buffer
static Err send_buffer(Peer *p, uint16_t type, Buffer *b) {
    char zero = 0;
    Err error = buffer_append(b, &zero, 1);
    if (error == OK) {
        error = send_text(&p->io, type, (char *)b->data);
    }
    buffer_free(b);
    if (error != OK) {
        connection_close(&p->io, error);
    }
    return error;
}

// puts one normal job from the template into the queue,the first one goes in right away and then every N seconds (overlap is fine)
static Err inject(Scheduler *s, CronTemplate *t, uint64_t now) {
    ErrorDetail why = {0};
    JobId id;
    SubmitRequest copy = t->request;
    copy.every_seconds = 0;
    Err error = admission_begin(s, t->owner, &copy, now, &why, &id);
    // queue full = try again next tick,we dont move next_due so it stays in the past
    if (error == QUEUE_FULL) {
        return error;
    }
    t->next_due = deadline_after(now, (uint64_t)t->request.every_seconds * NS_PER_SECOND);
    if (error != OK) {
        return error;
    }
    t->runs++;
    job_find(s, id)->template_id = t->id;
    log_line(&s->log, "SCHEDULER", 0, "Cron %llu injected Job %llu (run #%llu) for %s", (unsigned long long)t->id,
             (unsigned long long)id, (unsigned long long)t->runs, t->owner);
    owner_event(s, t->owner, "Cron %llu injected Job %llu (run #%llu).", (unsigned long long)t->id,
                (unsigned long long)id, (unsigned long long)t->runs);
    return OK;
}

// called from the main loop every turn,injects for every template that is due
void cron_tick(Scheduler *s, uint64_t now) {
    for (size_t i = 0; i < s->cron_count; i++) {
        CronTemplate *t = s->crons[i];
        if (!t->cancelled && now >= t->next_due) {
            inject(s, t, now);
        }
    }
}

// "submit": admission_begin does all the checking (queue full? bad flags?) and fills "why" if it says no
static Err submit(Peer *p, const SubmitRequest *request, uint64_t now) {
    Scheduler *s = p->scheduler;
    ErrorDetail why = {0};
    // -every means "make a template",no job is created here
    if (request->every_seconds) {
        Err error = validate_submit(request, &why);
        if (error != OK) {
            return reply_error(p, error, ST_NONE, 0, "%s", why.text);
        }
        CronTemplate *t = calloc(1, sizeof *t);
        void *next = s->crons;
        if (!t || store_pointer(s->crons, &s->cron_count, &s->cron_cap, t, &next) != OK) {
            free(t);
            return reply_error(p, IO_ERROR, ST_NONE, 0, "Could not register the template.");
        }
        s->crons = next;
        t->id = ++s->next_template;
        snprintf(t->owner, sizeof t->owner, "%s", p->user);
        t->request = *request;
        t->request.binary = strdup(request->binary); // the caller frees its own copy,so the template needs one of its own
        log_line(&s->log, "SCHEDULER", 0, "Cron template %llu registered by %s (every %us)", (unsigned long long)t->id,
                 p->user, t->request.every_seconds);
        error = reply(p, SUBMIT_REPLY, "Cron template registered. Template ID: %llu; interval %us.",
                      (unsigned long long)t->id, t->request.every_seconds);
        inject(s, t, now);
        return error;
    }
    JobId id;
    Err error = admission_begin(s, p->user, request, now, &why, &id);
    if (error != OK) {
        return reply_error(p, error, ST_NONE, 0, "%s", why.text);
    }
    Job *j = job_find(s, id);
    if (j->state != WAITING) {
        return reply(p, SUBMIT_REPLY, "Job submitted.\nJob ID assigned: %llu", (unsigned long long)id);
    }
    // waiting ones also tell which jobs they are waiting on
    Buffer b = {0};
    add(&b, "Job submitted (WAITING on Job ");
    for (size_t i = 0; i < j->spec.dependency_ids.len; i++) {
        add(&b, "%s%llu", i ? ", " : "", (unsigned long long)j->spec.dependency_ids.data[i]);
    }
    add(&b, ").\nJob ID assigned: %llu", (unsigned long long)id);
    return send_buffer(p, SUBMIT_REPLY, &b);
}

// "nodes": a table of all the workers with free/total cores, ram and gpus. dead workers and ones that left after draining are hidden
static Err nodes(Peer *p) {
    Scheduler *s = p->scheduler;
    Buffer b = {0};
    add(&b, "--- Cluster Status ---\n%-6s %-10s %-20s %-20s %-18s %-5s %s\n", "ID", "Status", "Cores (Free/Total)",
        "RAM MB (Free/Total)", "GPU (Free/Total)", "Jobs", "CPU");
    for (size_t i = 0; i < s->worker_count; i++) {
        WorkerRecord *w = s->workers[i];
        if (w->departed || w->health == DEAD) {
            continue;
        }
        // these are in the same order as the WorkerState enum, thats why "?" is first
        static const char *names[] = {"?", "ALIVE", "SUSPECTED", "DEAD", "DRAINING"};
        Resource f = worker_free(w);
        char cores[32], ram[32], gpu[32];
        snprintf(cores, sizeof cores, "%u / %u", f.cores, w->capacity.cores);
        snprintf(ram, sizeof ram, "%llu / %llu", (unsigned long long)(f.ram_bytes / BYTES_PER_MIB),
                 (unsigned long long)(w->capacity.ram_bytes / BYTES_PER_MIB));
        snprintf(gpu, sizeof gpu, "%u / %u", f.gpus, w->capacity.gpus);
        // cpu_load is percent x100, so /100 gives the normal percent
        add(&b, "%-6llu %-10s %-20s %-20s %-18s %-5u %u%%\n", (unsigned long long)w->id, names[w->health], cores, ram,
            gpu, w->running, w->cpu_load / 100);
    }
    add(&b, "----------------------");
    return send_buffer(p, NODES_REPLY, &b);
}

// "status N": prints everything about one job. what shows up depends on the state (ram only while its running etc)
static Err status(Peer *p, Job *j) {
    Scheduler *s = p->scheduler;
    uint64_t now = 0;
    monotonic_now(&now);
    // t = the last numbers the worker sent us (ram, page faults, cpu time)
    Telemetry *t = &j->telemetry;
    Buffer b = {0};
    add(&b, "Job %llu [%s]\n  User: %s\n  Command: %s\n", (unsigned long long)j->id, job_state_name(j->state),
        j->owner, j->spec.original_command);
    add(&b, "  Resources: %u cores, %lluMB RAM, %u GPU; time %us; priority %u\n", j->spec.resources.cores,
        (unsigned long long)(j->spec.resources.ram_bytes / BYTES_PER_MIB), j->spec.resources.gpus,
        j->spec.time_seconds, j->spec.base_priority);
    add(&b, "  Attempt: %u/%u\n", j->attempt, MAX_ATTEMPTS);
    // live ram only makes sense while its running
    if (j->state == RUNNING && (t->valid_mask & VALID_RSS)) {
        add(&b, "  - Current RAM: %.1fMB / %lluMB Limit\n", t->rss_bytes / 1048576.0,
            (unsigned long long)(j->spec.resources.ram_bytes / BYTES_PER_MIB));
    }
    // valid_mask says wich of these numbers we actualy got
    if (t->valid_mask & VALID_PEAK) {
        add(&b, "  - Peak RAM: %.1fMB\n", t->peak_rss_bytes / 1048576.0);
    }
    if (t->valid_mask & VALID_FAULTS) {
        add(&b, "  - Page Faults: %llu\n", (unsigned long long)t->faults);
    }
    if (t->valid_mask & VALID_CPU) {
        add(&b, "  - CPU Time: %.1fs\n", t->cpu_us / 1e6);
    }
    add(&b, "  Group: %llu; Preemptible: %s\n", (unsigned long long)j->spec.group_id, j->spec.preemptible ? "yes" : "no");
    add(&b, "  Diagnosis: %s\n", j->diagnosis[0] ? j->diagnosis : "None");
    // checkpoint = saved progress of the job (only if it makes them, M4). age = how long ago it got saved
    if (j->checkpoint_seq) {
        add(&b, "  Checkpoint: #%llu, %zu bytes, age %.1fs\n", (unsigned long long)j->checkpoint_seq,
            j->checkpoint.len, (now - j->checkpoint_at) / 1e9);
    } else {
        add(&b, "  Checkpoint: None\n");
    }
    // only shows up if the job is waiting on other jobs (M3)
    if (j->spec.dependency_ids.len) {
        add(&b, "  Depends on:");
        for (size_t i = 0; i < j->spec.dependency_ids.len; i++) {
            Job *d = job_find(s, j->spec.dependency_ids.data[i]);
            add(&b, " %llu(%s)", (unsigned long long)d->id, job_state_name(d->state));
        }
        add(&b, "\n");
    }
    // last line says wich worker has the job, or "None" while its just sitting in the queue
    if (j->worker) {
        add(&b, "[Job %llu] Assigned to: Worker %llu", (unsigned long long)j->id, (unsigned long long)j->worker->id);
    } else {
        add(&b, "[Job %llu] Assigned to: None", (unsigned long long)j->id);
    }
    return send_buffer(p, STATUS_REPLY, &b);
}

// "migrate N": only a running job that isnt already being stopped. the worker sends SIGTERM and then SIGKILL,and the job goes back to the queue (no retry charged) away from this worker
static Err migrate(Peer *p, Job *j) {
    if (j->state != RUNNING || j->stop_reason != STOP_NONE || !j->worker || !j->worker->peer) {
        return reply_error(p, BAD_STATE, ST_NONE, 0, "Job %llu is not RUNNING or is already stopping.",
                           (unsigned long long)j->id);
    }
    log_line(&p->scheduler->log, "SCHEDULER", 0, "Client '%s' requested migration of Job %llu off Worker %llu", p->user,
             (unsigned long long)j->id, (unsigned long long)j->worker->id);
    send_stop(j, MIGRATE);
    return reply(p, MIGRATE_REPLY, "Migrating Job %llu off Worker %llu. It will resume from checkpoint #%llu.",
                 (unsigned long long)j->id, (unsigned long long)j->worker->id, (unsigned long long)j->checkpoint_seq);
}

// "crons": one line for every template,cancelled ones are listed too
static Err crons(Scheduler *s, Peer *p) {
    Buffer b = {0};
    add(&b, "--- Cron templates: ID Interval Runs User Command State ---\n");
    for (size_t i = 0; i < s->cron_count; i++) {
        CronTemplate *t = s->crons[i];
        add(&b, "%llu %us %llu %s %s %s\n", (unsigned long long)t->id, t->request.every_seconds,
            (unsigned long long)t->runs, t->owner, t->request.binary, t->cancelled ? "CANCELLED" : "ACTIVE");
    }
    if (!s->cron_count) {
        add(&b, "(none)");
    }
    return send_buffer(p, CRONS_REPLY, &b);
}

// "cancel-cron N": no more copies,the ones already queued or running are left alone
static Err cancel_cron(Scheduler *s, Peer *p, TemplateId id) {
    CronTemplate *t = id <= s->cron_count ? s->crons[id - 1] : NULL; // ids start at 1 and never get removed
    if (!t) {
        return reply_error(p, NOT_FOUND, ST_NONE, 0, "Unknown cron template %llu.", (unsigned long long)id);
    }
    if (t->cancelled) {
        return reply_error(p, CANCELLED_TEMPLATE, ST_NONE, 0, "Cron %llu is already cancelled.", (unsigned long long)id);
    }
    t->cancelled = true;
    log_line(&s->log, "SCHEDULER", 0, "Client '%s' cancelled cron template %llu", p->user, (unsigned long long)id);
    return reply(p, CANCEL_CRON_REPLY, "Cron %llu cancelled. Existing jobs continue.", (unsigned long long)id);
}

static Err logs(Peer *p, Job *j, bool follow) {
    Err error = logs_send(p->scheduler, p, j->id, follow);
    if (error == BUSY) {
        return reply_error(p, BUSY, ST_NONE, 0, "Already following a job.");
    }
    if (error == OK && follow && p->following == j->id) {
        log_line(&p->scheduler->log,
                 "SCHEDULER",
                 0,
                 "Client '%s' following Job %llu logs",
                 p->user,
                 (unsigned long long)j->id);
    }
    return error;
}

// "cancel N": a job that is still waiting is cancelled right away. a running one gets a STOP and only becomes CANCELLED later, when the worker says the process is really dead (the resources come back after that, not before)
static Err cancel(Peer *p, Job *j, uint64_t now) {
    // already over, or somebody asked for the cancel before us = nothing left to do
    if (job_terminal(j->state) || j->stop_reason == STOP_CANCEL) {
        return reply_error(p, ALREADY_TERMINAL, ST_NONE, 0, "Job %llu is already finished or being cancelled.",
                           (unsigned long long)j->id);
    }
    // write down who asked, the diagnosis and the owners event both show this name
    snprintf(j->requester, sizeof j->requester, "%s", p->user);
    snprintf(j->diagnosis, sizeof j->diagnosis, "Cancellation requested by %s", p->user);
    Err error = reply(p, CANCEL_REPLY, "Cancellation requested for Job %llu by %s.", (unsigned long long)j->id, p->user);
    // reservation = a worker has it already (or its on its way), so the worker has to kill it
    if (j->reservation) {
        log_line(&p->scheduler->log, "SCHEDULER", 0, "Job %llu %s -> CANCELLED (kill sent, requested by %s)",
                 (unsigned long long)j->id, job_state_name(j->state), p->user);
        send_stop(j, STOP_CANCEL);
    } else {
        job_transition(p->scheduler, j, CANCELLED, j->diagnosis, now);
    }
    return error;
}

static Err lookup_job(Peer *p, uint64_t id, Job **out) {
    if (!id) {
        return reply_error(p, INVALID_ARGUMENT, ST_NONE, 0, "Job ID must be positive.");
    }
    Job *j = job_find(p->scheduler, id);
    if (!j) {
        return reply_error(p, NOT_FOUND, ST_NONE, 0, "Unknown Job %llu.", (unsigned long long)id);
    }
    *out = j;
    return OK;
}

Err handle_command(Peer *p, const Frame *frame, uint64_t now) {
    Scheduler *s = p->scheduler;
    Reader r = {.data = frame->payload.data, .len = frame->payload.len};

    switch (frame->type) {
    case SUBMIT_REQ: {
        SubmitRequest request = {0};
        Err error = get_submit(&r, &request);
        if (error != OK) {
            return error;
        }
        log_line(&s->log, "SCHEDULER", 0, "Client '%s' command: submit %s", p->user, request.binary);
        error = submit(p, &request, now);
        submit_request_free(&request);
        return error;
    }
    case NODES_REQ:
        if (reader_done(&r) != OK) {
            return PROTOCOL_ERROR;
        }
        log_line(&s->log, "SCHEDULER", 0, "Client '%s' command: nodes", p->user);
        return nodes(p);
    case CRONS_REQ:
        if (reader_done(&r) != OK) {
            return PROTOCOL_ERROR;
        }
        log_line(&s->log, "SCHEDULER", 0, "Client '%s' command: crons", p->user);
        return crons(s, p);
    case CANCEL_CRON_REQ: {
        uint64_t id = get_u64(&r);
        if (reader_done(&r) != OK) {
            return PROTOCOL_ERROR;
        }
        log_line(&s->log,
                 "SCHEDULER",
                 0,
                 "Client '%s' command: cancel-cron %llu",
                 p->user,
                 (unsigned long long)id);
        if (!id) {
            return reply_error(p, INVALID_ARGUMENT, ST_NONE, 0, "Cron template ID must be positive.");
        }
        return cancel_cron(s, p, id);
    }
    case UNFOLLOW_REQ: {
        if (reader_done(&r) != OK) {
            return PROTOCOL_ERROR;
        }
        if (p->following) {
            log_line(&s->log,
                     "SCHEDULER",
                     0,
                     "Client '%s' stopped following Job %llu",
                     p->user,
                     (unsigned long long)p->following);
        }
        Err error = logs_unfollow(p);
        return error == OK_ALREADY ? OK : error;
    }
    case STATUS_REQ: {
        uint64_t id = get_u64(&r);
        if (reader_done(&r) != OK) {
            return PROTOCOL_ERROR;
        }
        log_line(&s->log,
                 "SCHEDULER",
                 0,
                 "Client '%s' command: status %llu",
                 p->user,
                 (unsigned long long)id);
        Job *j = NULL;
        Err error = lookup_job(p, id, &j);
        return j ? status(p, j) : error; // no job = lookup_job already sent the error reply
    }
    case LOGS_REQ: {
        uint64_t id = get_u64(&r);
        uint8_t follow = get_u8(&r);
        if (reader_done(&r) != OK || (follow != 0 && follow != 1)) {
            return PROTOCOL_ERROR;
        }
        log_line(&s->log,
                 "SCHEDULER",
                 0,
                 "Client '%s' command: logs %llu%s",
                 p->user,
                 (unsigned long long)id,
                 follow ? " -f" : "");
        Job *j = NULL;
        Err error = lookup_job(p, id, &j);
        return j ? logs(p, j, follow != 0) : error;
    }
    case CANCEL_REQ: {
        uint64_t id = get_u64(&r);
        if (reader_done(&r) != OK) {
            return PROTOCOL_ERROR;
        }
        log_line(&s->log,
                 "SCHEDULER",
                 0,
                 "Client '%s' command: cancel %llu",
                 p->user,
                 (unsigned long long)id);
        Job *j = NULL;
        Err error = lookup_job(p, id, &j);
        return j ? cancel(p, j, now) : error;
    }
    case MIGRATE_REQ: {
        uint64_t id = get_u64(&r);
        if (reader_done(&r) != OK) {
            return PROTOCOL_ERROR;
        }
        log_line(&s->log,
                 "SCHEDULER",
                 0,
                 "Client '%s' command: migrate %llu",
                 p->user,
                 (unsigned long long)id);
        Job *j = NULL;
        Err error = lookup_job(p, id, &j);
        return j ? migrate(p, j) : error;
    }
    default:
        return PROTOCOL_ERROR;
    }
}
