#include "internal.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

Err output_append(Scheduler *s, RunKey run, uint64_t offset, const uint8_t *bytes, size_t n)
{
    Job *j = job_find(s, run.job_id);
    if (!j || !j->reservation || !run_equal(j->run, run)) {
        return STALE_RUN;
    }
    if (j->have_data_end || offset != j->received_run_output) {
        return PROTOCOL_ERROR;
    }
    if (n > UINT64_MAX - j->received_run_output || n > UINT64_MAX - j->output.end) {
        return LIMIT_ERROR;
    }
    OutputTail *t = &j->output;
    if (!t->bytes) {
        t->bytes = malloc(OUTPUT_TAIL_BYTES);
        if (!t->bytes) {
            return IO_ERROR;
        }
    }
    for (size_t i = 0; i < n; i++) {
        size_t at = (t->start + t->length) % OUTPUT_TAIL_BYTES;
        if (t->length == OUTPUT_TAIL_BYTES) {
            t->start = (t->start + 1) % OUTPUT_TAIL_BYTES;
            t->begin++;
        } else {
            t->length++;
        }
        t->bytes[at] = bytes[i];
        t->end++;
    }
    j->received_run_output += n;
    return OK;
}

Err checkpoint_accept(
    Scheduler *s, RunKey run, uint64_t seq, const uint8_t *bytes, size_t n, uint64_t now)
{
    (void)s;
    (void)run;
    (void)seq;
    (void)bytes;
    (void)n;
    (void)now;
    return BAD_STATE;
}

static size_t tail_copy(const OutputTail *t, uint64_t offset, uint8_t *out, size_t cap){
    if(offset < t->begin || offset >= t->end){
        return 0;
    }

    uint64_t available = t->end - offset;
    size_t n = cap;
    if(available < n){
        n = (size_t)available;
    }
    size_t at = (t->start + (size_t)(offset - t->begin)) % OUTPUT_TAIL_BYTES;
    for(size_t i = 0; i < n; i++){
        out[i] = t->bytes[(at + i) % OUTPUT_TAIL_BYTES];
    }
    return n;
}

Err subscribe_logs(Scheduler *s, ClientKey who, JobId id, RequestId request, StreamId *out){
    Peer *p = client_peer(s, who);
    Job *j = job_find(s, id);
    if(p == NULL || j == NULL){
        return NOT_FOUND;
    }
    for(size_t i = 0; i < s->subscription_count; i++){
        Subscription *sub = &s->subscriptions[i];
        if(sub->peer == p && !sub->done){
            return BUSY;
        }
    }
    if(s->next_stream == UINT64_MAX){
        return LIMIT_ERROR;
    }

    if(s->subscription_count == s->subscription_cap){
        size_t cap = s->subscription_cap;
        if(cap > SIZE_MAX / sizeof(Subscription) / 2){
            return LIMIT_ERROR;
        }
        cap = cap ? cap * 2 : 16;
        Subscription *next = realloc(s->subscriptions, cap * sizeof(*next));
        if(next == NULL){
            return IO_ERROR;
        }
        s->subscriptions = next;
        s->subscription_cap = cap;
    }

    const OutputTail *tail = &j->output;
    Subscription sub = {
        .peer = p,
        .job = id,
        .request = request,
        .follow = true,
        .cursor = tail->begin,
        .end = tail->end,
        .snapshot_start = tail->begin,
        .initial_state = j->state,
        .run_seen = j->run.run_id
    };
    if(tail->length != 0){
        sub.snapshot.data = malloc(tail->length);
        if(sub.snapshot.data == NULL){
            return IO_ERROR;
        }
        sub.snapshot.cap = tail->length;
        sub.snapshot.len = tail_copy(tail, sub.cursor, sub.snapshot.data, sub.snapshot.cap);
    }

    sub.stream = ++s->next_stream;
    s->subscriptions[s->subscription_count++] = sub;
    *out = sub.stream;
    return OK;
}

Err unsubscribe_logs(Scheduler *s, ClientKey who, StreamId stream){
    Peer *p = client_peer(s, who);
    if(p == NULL){
        return NOT_FOUND;
    }
    for(size_t i = 0; i < s->subscription_count; i++){
        Subscription *sub = &s->subscriptions[i];
        if(sub->peer == p && sub->stream == stream && !sub->done){
            sub->closing = true;
            strcpy(sub->footer, "unfollowed");
            return OK;
        }
    }
    return NOT_FOUND;
}

void subscriptions_remove_peer(Scheduler *s, Peer *p){
    for(size_t i = 0; i < s->subscription_count; i++){
        if(s->subscriptions[i].peer == p){
            s->subscriptions[i].done = true;
        }
    }
}

static Err stream_send(Subscription *sub, uint16_t type, RequestId request, Buffer *b){
    Connection *io = &sub->peer->io;
    if(io->closed){
        return DISCONNECTED;
    }
    // Keep room in the queue for command replies and events.
    if(io->queued_bytes >= io->limit || io->limit - io->queued_bytes <= MAX_FRAME_BYTES){
        return WOULD_BLOCK;
    }
    return scheduler_send(sub->peer, type, request, sub->stream, b);
}
