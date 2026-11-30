#include "internal.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

// queues a log frame,disconnects a slow client instead of silently losing its output
static Err send_log(Peer *p, uint16_t type, JobId id, const void *bytes, size_t n){
    Message m = {.type = type};
    Err e = put_u64(&m.payload, id);
    if(e == OK) e = put_bytes(&m.payload, bytes, n);
    if(e == OK) e = net_enqueue(&p->io, &m, type == LOG_DATA ? TX_DATA : TX_CONTROL);
    frame_free(&m);
    if(e != OK){
        p->following = 0;
        connection_close(&p->io, e);
    }
    return e;
}

// splits output so even a full retained history fits the frame size limit
static Err send_chunks(Peer *p, JobId id, const uint8_t *bytes, size_t n){
    while(n){
        size_t chunk = n > TRANSFER_CHUNK_BYTES ? TRANSFER_CHUNK_BYTES : n;
        Err e = send_log(p, LOG_DATA, id, bytes, chunk);
        if(e != OK) return e;
        bytes += chunk;
        n -= chunk;
    }
    return OK;
}

// sends the footer and returns this client to normal command mode
static Err end_follow(Peer *p, JobId id, const char *reason){
    p->following = 0;
    return send_log(p, LOGS_END, id, reason, strlen(reason));
}

// keeps the last 64 kb and forwards new output to clients following this job
Err output_append(Scheduler *s, RunKey run, uint64_t offset, const uint8_t *bytes, size_t n){
    Job *j = job_find(s, run.job_id);
    if(!j || !j->reservation || !run_equal(j->run, run)) return STALE_RUN;
    if(offset != j->received_run_output || (n && !bytes)) return PROTOCOL_ERROR;
    if(n > UINT64_MAX - offset) return LIMIT_ERROR;
    if(!n) return OK;
    Buffer *tail = &j->output;
    if(!tail->data){
        tail->data = malloc(OUTPUT_TAIL_BYTES);
        if(!tail->data) return IO_ERROR;
        tail->cap = OUTPUT_TAIL_BYTES;
    }
    size_t added = n > OUTPUT_TAIL_BYTES ? OUTPUT_TAIL_BYTES : n;
    size_t kept = tail->len > OUTPUT_TAIL_BYTES - added ? OUTPUT_TAIL_BYTES - added : tail->len;
    memmove(tail->data, tail->data + tail->len - kept, kept);
    memcpy(tail->data + kept, bytes + n - added, added);
    tail->len = kept + added;
    j->received_run_output += n;
    for(Peer *p = s->clients; p; p = p->next){
        if(p->following == j->id) send_chunks(p, j->id, bytes, n);
    }
    return OK;
}

// sends retained output and optionally starts following in the same scheduler turn
Err logs_send(Scheduler *s, Peer *p, JobId id, bool follow){
    Job *j = job_find(s, id);
    if(!j) return NOT_FOUND;
    if(p->following) return BUSY;
    Err e = send_log(p, LOGS_BEGIN, id, NULL, 0);
    if(e == OK) e = send_chunks(p, id, j->output.data, j->output.len);
    if(e != OK) return e;
    if(follow && !job_terminal(j->state)){
        p->following = id;
        return OK;
    }
    char footer[128];
    snprintf(footer, sizeof footer, "-- Job %llu %s (%s) --\n", (unsigned long long)id,
             follow ? "finished" : "retained output", job_state_name(j->state));
    return end_follow(p, id, footer);
}

// stops following when the client presses ctrl+c
Err logs_unfollow(Peer *p){
    if(!p->following) return OK_ALREADY;
    return end_follow(p, p->following, "-- Follow stopped --\n");
}

// ends followers only on terminal states,retries keep following the same job
void logs_end_followers(Scheduler *s, Job *j){
    char footer[128];
    snprintf(footer, sizeof footer, "-- Job %llu finished (%s) --\n",
             (unsigned long long)j->id, job_state_name(j->state));
    for(Peer *p = s->clients; p; p = p->next){
        if(p->following == j->id) end_follow(p, j->id, footer);
    }
}

// checkpoint storage will be added with migration
Err checkpoint_accept(Scheduler *s, RunKey run, uint64_t seq, const uint8_t *bytes, size_t n, uint64_t now){
    (void)s;
    (void)run;
    (void)seq;
    (void)bytes;
    (void)n;
    (void)now;
    return BAD_STATE;
}
