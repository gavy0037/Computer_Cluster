#include "protocol.h"
#include <stdlib.h>
#include <string.h>

Err buffer_append(Buffer *b, const void *p, size_t n){
    if (n > SIZE_MAX - b->len) {
        return LIMIT_ERROR;
    }
    size_t need = b->len + n;
    if(need > b->cap){
        size_t cap = b->cap ? b->cap : 64;
        while (cap < need) {
            if (cap > SIZE_MAX/2) {
                cap = need;
                break;
            }
            cap *= 2;
        }
        void *next = realloc(b->data, cap);
        if(!next){
            return IO_ERROR;
        }
        b->data = next;
        b->cap = cap;
    }
    if(n){
        memcpy(b->data + b->len, p, n);
    }
    b->len = need;
    return OK;
}

void buffer_free(Buffer *b){
    free(b->data);
    *b = (Buffer){0};
}

Err ids_push(IdVector *v, uint64_t x){
    if (v->len == v->cap){
        size_t new_size = SIZE_MAX/2;
        if (v->cap > new_size/sizeof(uint64_t)){
            return LIMIT_ERROR;
        }
        size_t cap = v->cap ? v->cap * 2 : 8;
        void *p = realloc(v->data, cap * sizeof(uint64_t));
        if(!p){
            return IO_ERROR;
        }
        v->data = p;
        v->cap = cap;
    }
    v->data[v->len++] = x;
    return OK;
}

void ids_free(IdVector *v){
    free(v->data);
    *v = (IdVector){0};
}

void submit_request_free(SubmitRequest *r){
    free(r->binary);
    *r = (SubmitRequest){0};
}

Err put_u8(Buffer *b, uint8_t x){
    return buffer_append(b, &x, 1);
}
Err put_u16(Buffer *b, uint16_t x){
    uint8_t p[2] = {(uint8_t)(x >> 8), (uint8_t)x};
    return buffer_append(b, p, 2);
}
Err put_u32(Buffer *b, uint32_t x){
    uint8_t p[4];
    for (unsigned i = 0; i < 4; i++) {
        p[3 - i] = (uint8_t)(x >> (8 * i));
    }
    return buffer_append(b, p, 4);
}
Err put_u64(Buffer *b, uint64_t x){
    uint8_t p[8];
    for (unsigned i = 0; i < 8; i++) {
        p[7 - i] = (uint8_t)(x >> (8 * i));
    }
    return buffer_append(b, p, 8);
}
Err put_raw(Buffer *b, const void *p, size_t n){
    return buffer_append(b, p, n);
}
Err put_bytes(Buffer *b, const void *p, size_t n){
    if (n > UINT32_MAX) {
        return LIMIT_ERROR;
    }
    Err e = put_u32(b, (uint32_t)n);
    
    return e == OK ? put_raw(b, p, n) : e;
}
Err put_string(Buffer *b, const char *s){
    return put_bytes(b, s, strlen(s));
}

Err get_raw(Reader *r, void *out, size_t n){
    if (r->error != OK) {
        return r->error;
    }
    if (r->pos > r->len || n > r->len - r->pos) {
        return r->error = PROTOCOL_ERROR;
    }
    if (n) {
        memcpy(out, r->data + r->pos, n);
    }
    r->pos += n;
    return OK;
}

uint8_t get_u8(Reader *r){
    uint8_t x = 0;
    get_raw(r, &x, 1);
    return x;
}

uint16_t get_u16(Reader *r){
    uint8_t p[2] = {0};
    get_raw(r, p, 2);
    return (uint16_t)((uint16_t)p[0] << 8 | p[1]);
}
uint32_t get_u32(Reader *r){
    uint8_t p[4] = {0};
    get_raw(r, p, 4);
    uint32_t x = 0;
    for (int i = 0; i < 4; i++) {
        x = (x << 8) | p[i];
    }
    return x;
}
uint64_t get_u64(Reader *r){
    uint8_t p[8] = {0};
    get_raw(r, p, 8);
    uint64_t x = 0;
    for (int i = 0; i < 8; i++) {
        x = (x << 8) | p[i];
    }
    return x;
}
Err get_string(Reader *r, char **out, size_t max){
    uint32_t n = get_u32(r);
    if (r->error != OK || n > max || n > r->len - r->pos) {
        return r->error = PROTOCOL_ERROR;
    }
    char *s = malloc((size_t)n + 1);
    if (!s) {
        return r->error = IO_ERROR;
    }
    get_raw(r, s, n);
    s[n] = '\0';
    if (memchr(s, 0, n)) {
        free(s);
        return r->error = PROTOCOL_ERROR;
    }
    *out = s;
    return OK;
}

Err get_bytes(Reader *r, Buffer *out, size_t max){
    uint32_t n = get_u32(r);
    if (r->error != OK || n > max || n > r->len - r->pos) {
        return r->error = PROTOCOL_ERROR;
    }
    Err e = buffer_append(out, r->data + r->pos, n);
    if (e != OK) {
        return r->error = e;
    }
    r->pos += n;
    return OK;
}
Err reader_done(Reader *r){
    return r->error != OK ? r->error : (r->pos == r->len ? OK : PROTOCOL_ERROR);
}
void frame_free(Frame *f){
    buffer_free(&f->payload);
    *f = (Frame){0};
}
void decoder_free(FrameDecoder *d){
    frame_free(&d->pending);
    *d = (FrameDecoder){0};
}

Err put_status(Buffer *b, Err code, ErrorStage stage, int saved, const char *text){
    Err error = put_u16(b, code);
    if (error != OK) {
        return error;
    }
    error = put_u16(b, stage);
    if (error != OK) {
        return error;
    }
    error = put_u32(b, (uint32_t)saved);
    if (error != OK) {
        return error;
    }
    return put_string(b, text);
}

Err get_status(Reader *r, ErrorDetail *out){
    char *text = NULL;
    out->code = (Err)get_u16(r);
    out->stage = (ErrorStage)get_u16(r);
    out->os_errno = (int32_t)get_u32(r);
    Err error = get_string(r, &text, sizeof out->text - 1);
    if (error != OK) {
        return error;
    }
    memcpy(out->text, text, strlen(text) + 1);
    free(text);
    return r->error;
}

Err frame_encode(const Message *m, Buffer *out){ // builds the header for the message to be sent over tcp
    if (m->payload.len > MAX_FRAME_BYTES) { return LIMIT_ERROR; }
    Buffer h = {0};
    Err e = put_u32(&h, (uint32_t)m->payload.len);
    if (e == OK) e = put_u32(&h, m->type);
    if (e == OK) e = put_raw(&h, m->payload.data, m->payload.len);
    if (e != OK) { 
        buffer_free(&h);
        return e;
    }
    *out = h;
    return OK;
}

Err frame_decode(FrameDecoder *decoder, const uint8_t *input_bytes, size_t input_length, size_t *bytes_consumed, Frame *output_frame){
    *bytes_consumed = 0;
    if (decoder->header_used < 8) {
        size_t take = 8 - decoder->header_used;
        if (take > input_length) {
            take = input_length;
        }
        memcpy(decoder->header + decoder->header_used, input_bytes, take);
        decoder->header_used += take;
        input_bytes += take;
        input_length -= take;
        *bytes_consumed += take;
        if (decoder->header_used < 8) {
            return WOULD_BLOCK;
        }
        Reader r = {0};
        r.data = decoder->header;
        r.len = 8;
        decoder->expected = get_u32(&r);
        uint32_t type = get_u32(&r);
        if(type > UINT16_MAX || decoder->expected > MAX_FRAME_BYTES){
            return PROTOCOL_ERROR;
        }
        decoder->pending.type = (uint16_t)type;
    }
    size_t take = decoder->expected - decoder->body_used;
    if (take > input_length) {
        take = input_length;
    }
    Err e = buffer_append(&decoder->pending.payload, input_bytes, take);
    if (e != OK) {
        return e;
    }
    decoder->body_used += take;
    *bytes_consumed += take;
    if (decoder->body_used < decoder->expected) {
        return WOULD_BLOCK;
    }
    *output_frame = decoder->pending;
    *decoder = (FrameDecoder){0};
    return OK;
}

bool run_equal(RunKey a, RunKey b){
    return a.job_id == b.job_id && a.run_id == b.run_id;
}

bool digest_equal(Digest a, Digest b){
    return memcmp(a.bytes, b.bytes, 32) == 0;
}

bool job_terminal(JobState s){
    return s == COMPLETED || s == FAILED || s == CANCELLED || s == FAILED_PERMANENT;
}

const char *job_state_name(JobState s){
    static const char *const names[] = {"INVALID","WAITING","QUEUED","RUNNING","COMPLETED","FAILED","CANCELLED","LOST","FAILED_PERMANENT"};

    return s >= WAITING && s <= FAILED_PERMANENT ? names[s] : "INVALID";
}

void job_spec_free(JobSpec *s){
    free(s->original_command);
    ids_free(&s->dependency_ids);
    *s = (JobSpec){0};
}

Err clone_spec(const JobSpec *src, JobSpec *dst){
    JobSpec x = *src;
    x.original_command = NULL;
    x.dependency_ids = (IdVector){0};
    x.original_command = strdup(src->original_command);
    if (!x.original_command) {
        return IO_ERROR;
    }
    for (size_t i = 0; i < src->dependency_ids.len; i++) {
        if (ids_push(&x.dependency_ids, src->dependency_ids.data[i]) != OK) {
            job_spec_free(&x);
            return IO_ERROR;
        }
    }
    *dst = x;
    return OK;
}

Err put_resource(Buffer *b, Resource x){
    Err e = put_u32(b, x.cores);
    if(e == OK) e = put_u64(b, x.ram_bytes);
    return e == OK ? put_u32(b, x.gpus) : e;
}

Resource get_resource(Reader *r){
    Resource x = {0};
    x.cores = get_u32(r);
    x.ram_bytes = get_u64(r);
    x.gpus = get_u32(r);
    return x;
}

Err put_run(Buffer *b, RunKey x){
    Err e = put_u64(b, x.job_id);
    return e == OK ? put_u64(b, x.run_id) : e;
}

RunKey get_run(Reader *r)
{
    RunKey x;
    x.job_id = get_u64(r);
    x.run_id = get_u64(r);
    return x;
}

Err put_artifact(Buffer *b, const ArtifactRef *a){
    Err e = put_raw(b, a->digest.bytes, sizeof a->digest.bytes);
    if(e == OK) e = put_u64(b, a->size);
    return e == OK ? put_string(b, a->safe_basename) : e;
}

Err get_artifact(Reader *r, ArtifactRef *a){
    get_raw(r, a->digest.bytes, sizeof a->digest.bytes);
    a->size = get_u64(r);
    char *name;
    Err e = get_string(r, &name, sizeof a->safe_basename - 1);
    if(e != OK){
        return e;
    }
    if(!*name || strchr(name, '/') || !strcmp(name, ".") || !strcmp(name, "..")){
        e = r->error = PROTOCOL_ERROR;
    }else{
        strcpy(a->safe_basename, name);
    }
    free(name);
    return e;
}

// sends the settings needed to start a job on the worker
Err put_spec(Buffer *b, const JobSpec *s){
    Err e = put_string(b, s->original_command);
    if(e == OK) e = put_u16(b, s->mode);
    if(e == OK) e = put_u64(b, s->resources.ram_bytes);
    if(e == OK) e = put_u32(b, s->time_seconds);
    if(e == OK && s->mode == MODE_FILE) e = put_artifact(b, &s->artifact);
    return e;
}

// reads the startup settings including the executable details for a file job
Err get_spec(Reader *r, JobSpec *s){
    JobSpec x = {0};
    Err e = get_string(r, &x.original_command, MAX_PATH_BYTES - 1);
    if(e != OK){
        return e;
    }
    x.mode = (ExecutionMode)get_u16(r);
    x.resources.ram_bytes = get_u64(r);
    x.time_seconds = get_u32(r);
    if(!*x.original_command || !x.resources.ram_bytes || !x.time_seconds ||
       (x.mode != MODE_FILE && x.mode != MODE_DIRECT)){
        r->error = PROTOCOL_ERROR;
    }
    if(r->error == OK && x.mode == MODE_FILE){
        get_artifact(r, &x.artifact);
    }
    if(r->error != OK){
        job_spec_free(&x);
        return r->error;
    }
    *s = x;
    return OK;
}

Err put_telemetry(Buffer *b, const Telemetry *t){
    Err e = put_run(b, t->run);
    if(e == OK) e = put_u32(b, t->valid_mask);
    if(e == OK) e = put_u64(b, t->rss_bytes);
    if(e == OK) e = put_u64(b, t->peak_rss_bytes);
    if(e == OK) e = put_u64(b, t->faults);
    return e == OK ? put_u64(b, t->cpu_us) : e;
}

Telemetry get_telemetry(Reader *r)
{
    Telemetry x = {0};
    x.run = get_run(r);
    x.valid_mask = get_u32(r);
    x.rss_bytes = get_u64(r);
    x.peak_rss_bytes = get_u64(r);
    x.faults = get_u64(r);
    x.cpu_us = get_u64(r);
    if (x.valid_mask & ~15u) {
        r->error = PROTOCOL_ERROR;
    }
    return x;
}

// sends the outcome after all the output for this run
Err put_result(Buffer *b, const RunResult *x){
    Err e = put_run(b, x->run);
    if(e == OK) e = put_u16(b, x->intent);
    if(e == OK) e = put_u16(b, x->exit_kind);
    if(e == OK) e = put_u32(b, (uint32_t)x->exit_code);
    if(e == OK) e = put_u32(b, (uint32_t)x->signal);
    if(e == OK) e = put_u16(b, x->setup_stage);
    if(e == OK) e = put_u32(b, (uint32_t)x->os_errno);
    Telemetry usage = x->final_usage;
    usage.run = x->run;
    return e == OK ? put_telemetry(b, &usage) : e;
}

RunResult get_result(Reader *r){
    RunResult x = {0};
    x.run = get_run(r);
    x.intent = (StopReason)get_u16(r);
    x.exit_kind = (ExitKind)get_u16(r);
    x.exit_code = (int32_t)get_u32(r);
    x.signal = (int32_t)get_u32(r);
    x.setup_stage = get_u16(r);
    x.os_errno = (int32_t)get_u32(r);
    x.final_usage = get_telemetry(r);
    if (x.intent < STOP_NONE || x.intent > RESOURCE_LIMIT || x.exit_kind < EXIT_NORMAL || x.exit_kind > EXIT_SETUP ||
        !run_equal(x.run, x.final_usage.run)) {
        r->error = PROTOCOL_ERROR;
    }
    return x;
}

// encodes every submit field so the scheduler can validate it again
Err put_submit(Buffer *b, const SubmitRequest *r){
    Err e = put_string(b, r->binary);
    if(e == OK) e = put_resource(b, r->resources);
    if(e == OK) e = put_u32(b, r->time_seconds);
    if(e == OK) e = put_u32(b, r->every_seconds);
    if(e == OK) e = put_u8(b, r->priority);
    if(e == OK) e = put_u8(b, r->preemptible);
    if(e == OK) e = put_u64(b, r->group_id);
    if(e == OK) e = put_u32(b, (uint32_t)r->dependency_count);
    for(size_t i = 0; e == OK && i < r->dependency_count; i++){
        e = put_u8(b, (uint8_t)r->dependencies[i].kind);
        if(e == OK) e = put_u64(b, r->dependencies[i].id);
    }
    return e;
}

Err get_submit(Reader *r, SubmitRequest *out){
    SubmitRequest x = {0};
    Err e = get_string(r, &x.binary, MAX_PATH_BYTES - 1);
    if(e != OK) return e;
    x.resources = get_resource(r);
    x.time_seconds = get_u32(r);
    x.every_seconds = get_u32(r);
    x.priority = get_u8(r);
    x.preemptible = get_u8(r) != 0;
    x.group_id = get_u64(r);
    uint32_t n = get_u32(r);
    if(n > PENDING_CAPACITY) r->error = PROTOCOL_ERROR;
    for(uint32_t i = 0; r->error == OK && i < n; i++){
        x.dependencies[i].kind = (DependencyKind)get_u8(r);
        x.dependencies[i].id = get_u64(r);
        if(x.dependencies[i].kind != DEP_JOB && x.dependencies[i].kind != DEP_GROUP) r->error = PROTOCOL_ERROR;
    }
    x.dependency_count = n;
    if(reader_done(r) != OK){
        submit_request_free(&x);
        return PROTOCOL_ERROR;
    }
    *out = x;
    return OK;
}