#include "internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

// sends one file (the exe) to the worker in pieces: a BEGIN frame, then chunks of 8KB, then an END frame with the hash so the worker can check it got everythng right
static Err send_blob(Connection *c, StreamId stream, uint16_t kind, RunKey run, const ArtifactRef *ref, const uint8_t *bytes){
    Message m = {.type = BLOB_BEGIN};
    Err e = put_u64(&m.payload, stream);
    if(e == OK) e = put_u16(&m.payload, kind);
    if(e == OK) e = put_run(&m.payload, run);
    if(e == OK) e = put_artifact(&m.payload, ref);
    if(e == OK) e = net_enqueue(c, &m, TX_DATA);
    frame_free(&m);
    for(uint64_t off = 0; e == OK && off < ref->size; off += TRANSFER_CHUNK_BYTES){
        size_t n = ref->size - off < TRANSFER_CHUNK_BYTES ? (size_t)(ref->size - off) : TRANSFER_CHUNK_BYTES;
        m = (Message){.type = BLOB_CHUNK};
        e = put_u64(&m.payload, stream);
        if(e == OK) e = put_u64(&m.payload, off);
        if(e == OK) e = put_bytes(&m.payload, bytes + off, n);
        if(e == OK) e = net_enqueue(c, &m, TX_DATA);
        frame_free(&m);
    }
    m = (Message){.type = BLOB_END};
    if(e == OK) e = put_u64(&m.payload, stream);
    if(e == OK) e = put_u64(&m.payload, ref->size);
    if(e == OK) e = put_raw(&m.payload, ref->digest.bytes, DIGEST_BYTES);
    if(e == OK) e = net_enqueue(c, &m, TX_DATA);
    frame_free(&m);
    return e;
}

// writes down that this worker now has this file, so next time we dont send it again
static void remember_cached(WorkerRecord *w, Digest d){
    if(worker_has(w, d)) return;
    Digest *next = realloc(w->cached, (w->cached_count + 1) * sizeof *next);
    if(!next) return;
    w->cached = next;
    w->cached[w->cached_count++] = d;
}

// does the actual sending for one job: first the exe (or skips it if the worker has it alredy), then ASSIGN = "ok go run this". checkpoints will go before the exe later (M4)
static Err send_run(Scheduler *s, Job *j, WorkerRecord *w, bool force_binary){
    Connection *c = &w->peer->io;
    Err e = OK;
    char hex[65];
    // MODE_FILE = the path had a slash so we read the file and ship it. otherwise its just a command name like "ls"
    if(e == OK && j->spec.mode == MODE_FILE){
        digest_hex(j->spec.artifact.digest, hex);
        // worker has it alredy -> dont resend it. (force_binary is for when the worker lost the file)
        if(!force_binary && worker_has(w, j->spec.artifact.digest)){
            log_line(&s->log, "SCHEDULER", 0, "Job %llu: %s already cached (sha256 %s) on Worker %llu, not sending",
                     (unsigned long long)j->id, j->spec.original_command, hex, (unsigned long long)w->id);
        }else{
            // worker doesnt have it yet, send the whole file
            e = send_blob(c, ++s->next_stream, 1, j->run, &j->spec.artifact, j->run_program->bytes.data);
            log_line(&s->log, "SCHEDULER", 0, "Job %llu: sent %s (%llu bytes, sha256 %s) -> Worker %llu",
                     (unsigned long long)j->id, j->spec.original_command,
                     (unsigned long long)j->spec.artifact.size, hex, (unsigned long long)w->id);
            remember_cached(w, j->spec.artifact.digest);
        }
    }else if(e == OK){ // just a command name, the worker finds it in its PATH
        log_line(&s->log, "SCHEDULER", 0, "Job %llu: run by path %s on Worker %llu",
                 (unsigned long long)j->id, j->spec.original_command, (unsigned long long)w->id);
    }
    // ASSIGN has the run id + the spec (command, ram, time limit...)
    Message m = {.type = ASSIGN};
    if(e == OK) e = put_run(&m.payload, j->run);
    if(e == OK) e = put_spec(&m.payload, &j->spec);
    if(e == OK) e = net_enqueue(c, &m, TX_CONTROL);
    frame_free(&m);
    return e;
}

// grabs the resources on the worker for this job and then sends the job. if sending fails we undo the grab and put the job back in the queue
Err send_assignment(Scheduler *s, Job *j, WorkerRecord *w, uint64_t now){
    RunKey run;
    Err e = reserve_job_on_worker(s, j, w, now, &run);
    if(e != OK) return e;
    j->avoid = 0; // it got placed, so forget the "dont use that worker" thing
    e = send_run(s, j, w, false);
    if(e != OK){
        release_run(s, j);
        admission_return(s, j, "assignment could not be sent", now);
        connection_close(&w->peer->io, e); // send queue was full = the worker isnt reading anything, so just cut it off
    }
    return e;
}

// a worker says hi. we give it an id (1001 first, then 1002...), remember its cores/ram/gpu and tell it the id
Err worker_register(Scheduler *s, Peer *p, Frame *f, uint64_t now){
    Reader r = {.data = f->payload.data, .len = f->payload.len};
    Resource capacity = get_resource(&r);
    if(reader_done(&r) != OK || !capacity.cores || !capacity.ram_bytes) return PROTOCOL_ERROR;
    WorkerRecord *w = calloc(1, sizeof *w);
    void *next = s->workers;
    if(!w || store_pointer(s->workers, &s->worker_count, &s->worker_cap, w, &next) != OK){
        free(w);
        return IO_ERROR;
    }
    s->workers = next;
    w->id = s->next_worker ? ++s->next_worker : (s->next_worker = 1001);
    w->capacity = capacity;
    // starts as ALIVE + attached. heartbeats keep it that way (M2)
    w->health = ALIVE;
    w->attached = true;
    w->peer = p;
    w->last_heartbeat = now;
    // from now on this connection is known as a worker
    p->worker = w;
    log_line(&s->log, "SCHEDULER", 0, "Worker %llu connected. Cores: %u, RAM: %lluMB, GPU: %u",
             (unsigned long long)w->id, capacity.cores, (unsigned long long)(capacity.ram_bytes / BYTES_PER_MIB), capacity.gpus);
    schedule_request(s);
    return send_u64(&p->io, REGISTER_OK, w->id);
}

// the workers connection closed. it cant get new jobs anymore, but we dont mark it dead right here, thats the heartbeat timers job (M2)
void worker_detach(Scheduler *s, WorkerRecord *w){
    w->attached = false;
    w->peer = NULL;
    if(w->departed){
        log_line(&s->log, "SCHEDULER", 0, "Worker %llu finished draining and left the cluster (no jobs to rescue)",
                 (unsigned long long)w->id);
    }
    schedule_request(s);
}

// everything a registered worker can send us
Err worker_message(Scheduler *s, Peer *p, Frame *f, uint64_t now){
    WorkerRecord *w = p->worker;
    Reader r = {.data = f->payload.data, .len = f->payload.len};
    switch(f->type){
    case STARTED: {
        RunKey run = get_run(&r);
        if(reader_done(&r) != OK) return PROTOCOL_ERROR;
        // the child process really started (exec worked), so the job turns into RUNNING
        job_started(s, w->id, run, now);
        return OK;
    }
    case OUTPUT: {
        RunKey run = get_run(&r);
        uint64_t offset = get_u64(&r);
        Buffer bytes = {0};
        Err e = get_bytes(&r, &bytes, MAX_FRAME_BYTES);
        if(e == OK) e = reader_done(&r);
        // a piece of the jobs stdout/stderr. it goes in the 64KB tail and to anybody following the job
        if(e == OK) output_append(s, run, offset, bytes.data, bytes.len);
        buffer_free(&bytes);
        return e;
    }
    case RESULT: {
        RunResult result = get_result(&r);
        if(reader_done(&r) != OK) return PROTOCOL_ERROR;
        // job ended, we get the exit code/signal + usage. frees the resources and sets the final state
        job_result(s, w->id, &result, now);
        return OK;
    }
    // anything else (heartbeats etc) isnt handled yet, so we just drop the connection
    default:
        return PROTOCOL_ERROR;
    }
}
