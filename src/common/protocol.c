#include "../../include/protocol.h"
#include <stdlib.h>
#include <string.h>
#include <limits.h>
#include "protocol.h"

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

Err put_status(Buffer *b, Err code, ErrorStage stage, int saved, char *text){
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

Err frame_encode(Message *m, Buffer *out){ // builds the header for the message to be sent over tcp
    if (m->payload.len > MAX_FRAME_BYTES) { return LIMIT_ERROR; }
    Buffer h = {0};
    Err e = put_raw(&h, "OSN1", 4);
    if (e == OK) e = put_u16(&h, 1);
    if (e == OK) e = put_u16(&h, m->type);
    if (e == OK) e = put_u32(&h, 0);
    if (e == OK) e = put_u32(&h, (uint32_t)m->payload.len);
    if (e == OK) e = put_u64(&h, m->request_id);
    if (e == OK) e = put_u64(&h, m->stream_id);
    if (e == OK) e = put_raw(&h, m->payload.data, m->payload.len);
    if (e != OK) { 
        buffer_free(&h);
        return e;
    }
    *out = h;
    return OK;
}

Err frame_decode(FrameDecoder *decoder, uint8_t *input_bytes, size_t input_length, size_t *bytes_consumed, Frame *output_frame){
    *bytes_consumed = 0;
    if (decoder->header_used < 32) {
        size_t take = 32 - decoder->header_used;
        if (take > input_length) {
            take = input_length;
        }
        memcpy(decoder->header + decoder->header_used, input_bytes, take);
        decoder->header_used += take;
        input_bytes += take;
        input_length -= take;
        *bytes_consumed += take;
        if (decoder->header_used < 32) {
            return WOULD_BLOCK;
        }
        Reader r = {0};
        r.data = decoder->header;
        r.len = 32;
        uint8_t magic[4];
        get_raw(&r, magic, 4);
        uint16_t version = get_u16(&r);
        decoder->pending.type = get_u16(&r);
        uint32_t flags = get_u32(&r);
        decoder->expected = get_u32(&r);
        decoder->pending.request_id = get_u64(&r);
        decoder->pending.stream_id = get_u64(&r);
        if (memcmp(magic, "OSN1", 4) || flags || decoder->expected > MAX_FRAME_BYTES) {
            return PROTOCOL_ERROR;
        }
        if (version != 1) {
            return VERSION_MISMATCH;
        }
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
    
        Err error = put_u32(b, x.cores);
        if (error != OK) {
            return error;
        }
    
    
        error = put_u64(b, x.ram_bytes);
        if (error != OK) {
            return error;
        }
    
    return put_u32(b, x.gpus);
}
Resource get_resource(Reader *r){
    Resource x = {0};
    x.cores = get_u32(r);
    x.ram_bytes = get_u64(r);
    x.gpus = get_u32(r);
    return x;
}

Err put_run(Buffer *b, RunKey x){
    
        Err error = put_u64(b, x.job_id);
        if (error != OK) {
            return error;
        }
    
    return put_u64(b, x.run_id);
}

RunKey get_run(Reader *r)
{
    RunKey x;
    x.job_id = get_u64(r);
    x.run_id = get_u64(r);
    return x;
}

Err put_artifact(Buffer *b, const ArtifactRef *a){
    
    Err error = put_raw(b, a->digest.bytes, 32);
    if (error != OK) {
        return error;
    }
    
    error = put_u64(b, a->size);
    if (error != OK) {
        return error;
    }
    
    return put_string(b, a->safe_basename);
}

Err get_artifact(Reader *r, ArtifactRef *a){
    char *name = NULL;
    
    Err error = get_raw(r, a->digest.bytes, 32);
    if (error != OK) {
        return error;
    }
    
    a->size = get_u64(r);
    
    error = get_string(r, &name, 255);
    if (error != OK) {
        return error;
    }
    
    memcpy(a->safe_basename, name, strlen(name) + 1);
    free(name);
    return r->error;
}

Err put_spec(Buffer *b, const JobSpec *s)
{
    Err error = put_string(b, s->original_command);
    if (error != OK) {
        return error;
    }
    
    error = put_u16(b, s->mode);
    if (error != OK) {
        return error;
    }
    
    error = put_u8(b, s->has_artifact);
    if (error != OK) {
        return error;
    }
    
    if (s->has_artifact) {
        Err error = put_artifact(b, &s->artifact);
        if (error != OK) {
            return error;
        }
    }
    error = put_resource(b, s->resources);
    if (error != OK) {
        return error;
    }
   
    error = put_u32(b, s->time_seconds);
    if (error != OK) {
        return error;
    }
    
    error = put_u8(b, s->base_priority);
    if (error != OK) {
        return error;
    }
    
    error = put_u8(b, s->preemptible);
    if (error != OK) {
        return error;
    }
    
    error = put_u64(b, s->group_id);
    if (error != OK) {
        return error;
    }
    
    if (s->dependency_ids.len > PENDING_CAPACITY) {
        return LIMIT_ERROR;
    }
    error = put_u32(b, (uint32_t)s->dependency_ids.len);
    if (error != OK) {
        return error;
    }
    
    for (size_t i = 0; i < s->dependency_ids.len; i++) {
        error = put_u64(b, s->dependency_ids.data[i]);
        if (error != OK) {
            return error;
        }
    }
    return OK;
}

Err get_spec(Reader *r, JobSpec *s)
{
    JobSpec x = {0};
    uint8_t present = 0, preemptible = 0;
    Err e = get_string(r, &x.original_command, MAX_PATH_BYTES - 1);
    if (e != OK) {
        return e;
    }
    x.mode = (ExecutionMode)get_u16(r);
    present = get_u8(r);
    if (present > 1) {
        r->error = PROTOCOL_ERROR;
    }
    x.has_artifact = present != 0;
    if (x.has_artifact && get_artifact(r, &x.artifact) != OK) {
        goto bad;
    }
    x.resources = get_resource(r);
    x.time_seconds = get_u32(r);
    x.base_priority = get_u8(r);
    preemptible = get_u8(r);
    x.preemptible = preemptible != 0;
    x.group_id = get_u64(r);
    uint32_t n = get_u32(r);
    if (n > PENDING_CAPACITY || preemptible > 1 || (x.mode != MODE_FILE && x.mode != MODE_DIRECT) ||!x.resources.cores || !x.resources.ram_bytes || !x.time_seconds || x.base_priority < 1 ||
        x.base_priority > 3) {
        r->error = PROTOCOL_ERROR;
    }
    if (r->error != OK) {
        goto bad;
    }
    for (uint32_t i = 0; i < n; i++) {
        if (ids_push(&x.dependency_ids, get_u64(r)) != OK) {
            r->error = IO_ERROR;
            goto bad;
        }
    }
    if (r->error != OK) {
        goto bad;
    }
    *s = x;
    return OK;
bad:
    job_spec_free(&x);
    return r->error == OK ? PROTOCOL_ERROR : r->error;
}

Err put_telemetry(Buffer *b, const Telemetry *t)
{
    Err error = put_run(b, t->run);
    if (error != OK) {
        return error;
    }
    
    error = put_u32(b, t->valid_mask);
    if (error != OK) {
        return error;
    }
    
    error = put_u64(b, t->rss_bytes);
    if (error != OK) {
        return error;
    }
    
    error = put_u64(b, t->peak_rss_bytes);
    if (error != OK) {
        return error;
    }
    
    error = put_u64(b, t->faults);
    if (error != OK) {
        return error;
    }
    
    error = put_u64(b, t->cpu_us);
    if (error != OK) {
        return error;
    }
    
    return put_u64(b, t->sample_seq);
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
    x.sample_seq = get_u64(r);
    if (x.valid_mask & ~15u) {
        r->error = PROTOCOL_ERROR;
    }
    return x;
}

Err put_result(Buffer *b, const RunResult *x){
    Err error = put_run(b, x->run);
    if (error != OK) {
        return error;
    }
    
     error = put_u16(b, x->intent);
    if (error != OK) {
        return error;
    }
    
     error = put_u16(b, x->exit_kind);
    if (error != OK) {
        return error;
    }
    
     error = put_u32(b, (uint32_t)x->exit_code);
    if (error != OK) {
        return error;
    }
    
     error = put_u32(b, (uint32_t)x->signal);
    if (error != OK) {
        return error;
    }
    
     error = put_u16(b, x->setup_stage);
    if (error != OK) {
        return error;
    }
    
     error = put_u32(b, (uint32_t)x->os_errno);
    if (error != OK) {
        return error;
    }
    
     error = put_telemetry(b, &x->final_usage);
    if (error != OK) {
        return error;
    }
    
     error = put_u64(b, x->final_output_offset);
    if (error != OK) {
        return error;
    }
    
    return put_u64(b, x->final_checkpoint_seq);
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
    x.final_output_offset = get_u64(r);
    x.final_checkpoint_seq = get_u64(r);
    if (x.intent > SHUTDOWN || x.exit_kind < EXIT_NORMAL || x.exit_kind > EXIT_SETUP ||
        !run_equal(x.run, x.final_usage.run)) {
        r->error = PROTOCOL_ERROR;
    }
    return x;
}