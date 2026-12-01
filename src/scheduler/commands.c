#include "internal.h"
#include <stdio.h>
#include <stdlib.h>

static Err submit(Peer *p, const SubmitRequest *request, uint64_t now) {
    (void)request;
    (void)now;
    return reply_error(p, BAD_STATE, ST_NONE, 0, "submit is not yet implemented.");
}

static Err nodes(Peer *p) {
    return reply_error(p, BAD_STATE, ST_NONE, 0, "nodes is not yet implemented.");
}

static Err status(Peer *p, Job *j) {
    (void)j;
    return reply_error(p, BAD_STATE, ST_NONE, 0, "status is not yet implemented.");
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
        return reply_error(p, BAD_STATE, ST_NONE, 0, "crons is not yet implemented.");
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
        return reply_error(p, BAD_STATE, ST_NONE, 0, "cancel-cron is not yet implemented.");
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
        return error != OK ? error : status(p, j);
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
        return error != OK ? error : logs(p, j, follow != 0);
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
        return error != OK ? error
                           : reply_error(p, BAD_STATE, ST_NONE, 0, "cancel is not yet implemented.");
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
        return error != OK ? error
                           : reply_error(p, BAD_STATE, ST_NONE, 0, "migrate is not yet implemented.");
    }
    default:
        return PROTOCOL_ERROR;
    }
}
