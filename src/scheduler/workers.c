#include "internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "sha256.h"

#define SUSPECT_AFTER (2300 * NS_PER_MS) // 1 heartbeat missed
#define DEAD_AFTER (6300 * NS_PER_MS) // 3 heartbeats missed in a row

// gives the name of a worker state, only used for logs and warnings
static const char *worker_state_name(WorkerState state){
    static const char *names[] = {"?", "ALIVE", "SUSPECTED", "DEAD", "DRAINING"}; // same order as the WorkerState enum
    if(state > DRAINING){
        return "?";
    }
    return names[state];
}

// changes the state of a worker and logs it. for SUSPECTED and DEAD every user that has a job on that worker also gets a warning (1 per client session, not 1 per job)
static void worker_transition(Scheduler *s, WorkerRecord *w, WorkerState state, const char *reason){
    if(w->health == state){
        return;
    }
    log_line(&s->log, "SCHEDULER", 0, "Worker %llu -> %s (%s)", (unsigned long long)w->id, worker_state_name(state), reason);
    w->health = state;
    if(state != SUSPECTED && state != DEAD){
        return;
    }
    for(Peer *p = s->clients; p; p = p->next){
        // no user name = its a worker or somebody who didnt login yet, skip it
        if(!p->user[0]){
            continue;
        }
        for(size_t i = 0; i < s->job_count; i++){
            Job *j = s->jobs[i];
            if(j->reservation && j->worker == w && !strcmp(j->owner, p->user)){
                char text[160];
                if(state == DEAD) snprintf(text, sizeof text, "WARNING: Worker %llu DEAD.", (unsigned long long)w->id);
                else snprintf(text, sizeof text, "WARNING: Worker %llu %s (%s).", (unsigned long long)w->id,
                              worker_state_name(state), reason);
                send_text(&p->io, EVENT, text);
                break; // 1 warning is enough for this client
            }
        }
    }
    schedule_request(s);
}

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
    // checkpoint goes first on every restart (migrate,preempt,dead worker),so the job can pick up where it stopped
    if(j->checkpoint.len){
        Sha256 h;
        sha256_init(&h);
        sha256_update(&h, j->checkpoint.data, j->checkpoint.len);
        ArtifactRef ref = {.digest = sha256_finish(&h), .size = j->checkpoint.len};
        strcpy(ref.safe_basename, "state");
        e = send_blob(c, ++s->next_stream, 2, j->run, &ref, j->checkpoint.data);
    }
    char hex[65];
    // MODE_FILE = the path had a slash so we read the file and ship it. otherwise its just a command name like "ls"
    if(e == OK && j->spec.mode == MODE_FILE){
        digest_hex(j->spec.artifact.digest, hex);
        if(!force_binary && worker_has(w, j->spec.artifact.digest)){
            log_line(&s->log, "SCHEDULER", 0, "Job %llu: %s already cached (sha256 %s) on Worker %llu, not sending",
                     (unsigned long long)j->id, j->spec.original_command, hex, (unsigned long long)w->id);
        }else{
            e = send_blob(c, ++s->next_stream, 1, j->run, &j->spec.artifact, j->run_program->bytes.data);
            log_line(&s->log, "SCHEDULER", 0, "Job %llu: sent %s (%llu bytes, sha256 %s) -> Worker %llu",(unsigned long long)j->id, j->spec.original_command, (unsigned long long)j->spec.artifact.size, hex, (unsigned long long)w->id);
            remember_cached(w, j->spec.artifact.digest);
        }
    }else if(e == OK){ // just a command name, the worker finds it in its PATH
        log_line(&s->log, "SCHEDULER", 0, "Job %llu: run by path %s on Worker %llu",
                 (unsigned long long)j->id, j->spec.original_command, (unsigned long long)w->id);
    }
    // ASSIGN has the run id + the spec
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

// asks the worker to stop a run (cancel, preempt or migrate). we write the request on the job FIRST, even if the worker is gone, so if it dies later the rescue code still knows what the user wanted
Err send_stop(Job *j, StopReason reason){
    // a cancel is allowed to replace an older stop request, nothing else is
    if(j->stop_reason == STOP_NONE || reason == STOP_CANCEL){
        j->stop_reason = reason;
    }
    if(!j->worker || !j->worker->peer){
        return DISCONNECTED;
    }
    Message m = {.type = STOP};
    Err e = put_run(&m.payload, j->run);
    if(e == OK){
        e = put_u16(&m.payload, reason);
    }
    if(e == OK){
        e = net_enqueue(&j->worker->peer->io, &m, TX_CONTROL);
    }
    frame_free(&m);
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

// the worker is dead so every job that was reserved on it needs a new plan. a cancel the user asked for is respected, preempt/migrate go back in the queue for free, and a real failure costs 1 attempt (3 attempts and its FAILED_PERMANENT)
static void rescue_jobs(Scheduler *s, WorkerRecord *w, uint64_t now){
    for(size_t i = 0; i < s->job_count; i++){
        Job *j = s->jobs[i];
        if(!j->reservation || j->worker != w){
            continue;
        }
        // remember these first, release_run wipes the reservation
        StopReason stop = j->stop_reason;
        bool ran = j->counted_running;
        release_run(s, j);
        if(stop == STOP_CANCEL){
            job_transition(s, j, CANCELLED, j->diagnosis[0] ? j->diagnosis : "cancelled", now);
        }else if(stop == PREEMPT || stop == MIGRATE || !ran){
            if(stop == MIGRATE){
                j->avoid = w->id;
            }
            admission_return(s, j, "Worker lost before the run finished; no retry charged", now);
        }else{
            job_transition(s, j, LOST, "Worker declared DEAD", now);
            if(j->attempt >= MAX_ATTEMPTS){
                snprintf(j->diagnosis, sizeof j->diagnosis, "Retry limit exceeded after %u attempts", MAX_ATTEMPTS);
                job_transition(s, j, FAILED_PERMANENT, j->diagnosis, now);
            }else{
                j->attempt++;
                char why[96];
                snprintf(why, sizeof why, "Retry after worker failure (attempt %u); latest checkpoint retained", j->attempt);
                admission_return(s, j, why, now);
            }
        }
    }
}

// runs on every loop turn. a worker that was quiet too long becomes SUSPECTED, and if it stays quiet it becomes DEAD and its jobs get rescued
void worker_timers(Scheduler *s, uint64_t now){
    for(size_t i = 0; i < s->worker_count; i++){
        WorkerRecord *w = s->workers[i];
        // dead is final, and a worker that left nicely (drain) is not a failure, so we dont look at those
        if(w->health == DEAD || w->departed){
            continue;
        }
        uint64_t silent = now > w->last_heartbeat ? now - w->last_heartbeat : 0;
        if(silent >= DEAD_AFTER){
            worker_transition(s, w, DEAD, "3 missed heartbeats");
            // cut the connection too, anything it still sends is ignored anyway
            if(w->peer){
                connection_close(&w->peer->io, DISCONNECTED);
            }
            rescue_jobs(s, w, now);
        }else if(silent >= SUSPECT_AFTER){
            worker_transition(s, w, SUSPECTED, "missed heartbeat");
        }
    }
}

// a heartbeat from the worker: cpu load, how many jobs, then 1 telemetry record (ram, faults, cpu time) per running job. a good heartbeat resets the dead timer
static Err heartbeat(Scheduler *s, WorkerRecord *w, Reader *r, uint64_t now){
    uint32_t cpu = get_u32(r);
    uint32_t count = get_u32(r);
    // cpu is percent x100 so 10000 is the max. count cant be more than what the bytes left could hold (52 bytes each), or a bad count would make us loop for ages
    if(r->error != OK || cpu > 10000 || count > (r->len - r->pos) / 52){
        return PROTOCOL_ERROR;
    }
    for(uint32_t i = 0; i < count; i++){
        Telemetry t = get_telemetry(r);
        Job *j = job_find(s, t.run.job_id);
        // only believe it if its for the run this worker really has right now (old runs send late stuff sometimes)
        if(r->error == OK && j && j->reservation && j->worker == w && run_equal(j->run, t.run)){
            uint64_t peak = j->telemetry.peak_rss_bytes;
            j->telemetry = t;
            // the peak can only go up
            if(peak > t.peak_rss_bytes){
                j->telemetry.peak_rss_bytes = peak;
            }
        }
    }
    if(reader_done(r) != OK){
        return PROTOCOL_ERROR;
    }
    w->last_heartbeat = now;
    w->cpu_load = cpu;
    // it came back so its not suspected anymore (a draining worker goes back to DRAINING and not ALIVE, so it still gets no jobs)
    if(w->health == SUSPECTED){
        worker_transition(s, w, w->draining ? DRAINING : ALIVE, "heartbeat received");
    }
    return OK;
}

// the worker sends its full list of cached hashes (after it registers and after every eviction),this replaces what we thought it had
static Err cache_items(WorkerRecord *w, Reader *r){
    uint32_t n = get_u32(r);
    if(r->error != OK || n > (r->len - r->pos) / DIGEST_BYTES) return PROTOCOL_ERROR;
    Digest *list = n ? calloc(n, sizeof *list) : NULL;
    if(n && !list) return IO_ERROR;
    for(uint32_t i = 0; i < n; i++) get_raw(r, list[i].bytes, DIGEST_BYTES);
    if(reader_done(r) != OK){
        free(list);
        return PROTOCOL_ERROR;
    }
    free(w->cached);
    w->cached = list;
    w->cached_count = n;
    return OK;
}

// the worker lost a cached file,so forget it and send the exe again for the same run (no retry is charged)
static Err cache_miss(Scheduler *s, WorkerRecord *w, Reader *r){
    RunKey run = get_run(r);
    if(reader_done(r) != OK) return PROTOCOL_ERROR;
    Job *j = job_find(s, run.job_id);
    if(!j || !j->reservation || j->worker != w || !run_equal(j->run, run) || j->spec.mode != MODE_FILE) return OK;
    for(size_t i = 0; i < w->cached_count; i++){
        if(digest_equal(w->cached[i], j->spec.artifact.digest)) w->cached[i] = w->cached[--w->cached_count];
    }
    log_line(&s->log, "SCHEDULER", 0, "Job %llu: cache missing on Worker %llu; retransferring without charging a retry",
             (unsigned long long)j->id, (unsigned long long)w->id);
    return send_run(s, j, w, true);
}

// checkpoint uploads come in as blob kind 2,the old one is only replaced once the new one is complete and its hash matches
static Err checkpoint_blob(Scheduler *s, WorkerRecord *w, Frame *f, Reader *r, uint64_t now){
    StreamId stream = get_u64(r);
    if(f->type == BLOB_BEGIN){
        uint16_t kind = get_u16(r);
        RunKey run = get_run(r);
        ArtifactRef ref;
        if(get_artifact(r, &ref) != OK || reader_done(r) != OK || kind != 2) return PROTOCOL_ERROR;
        Job *j = job_find(s, run.job_id);
        if(!j || !j->reservation || j->worker != w || !run_equal(j->run, run)) return OK; // not the current run,just ignore it
        buffer_free(&j->incoming);
        j->incoming_stream = stream;
        return OK;
    }
    Job *j = NULL;
    for(size_t i = 0; i < s->job_count && !j; i++){
        if(s->jobs[i]->incoming_stream == stream && s->jobs[i]->worker == w) j = s->jobs[i];
    }
    if(f->type == BLOB_CHUNK){
        uint64_t offset = get_u64(r);
        Buffer bytes = {0};
        Err e = get_bytes(r, &bytes, TRANSFER_CHUNK_BYTES);
        if(e == OK) e = reader_done(r);
        if(e == OK && j && offset == j->incoming.len && j->incoming.len + bytes.len <= 1024u * 1024u){
            e = buffer_append(&j->incoming, bytes.data, bytes.len);
        }
        buffer_free(&bytes);
        return e;
    }
    uint64_t total = get_u64(r);
    Digest d;
    get_raw(r, d.bytes, DIGEST_BYTES);
    if(reader_done(r) != OK) return PROTOCOL_ERROR;
    if(!j) return OK;
    j->incoming_stream = 0;
    Sha256 h;
    sha256_init(&h);
    if(j->incoming.len) sha256_update(&h, j->incoming.data, j->incoming.len);
    if(total != j->incoming.len || !digest_equal(sha256_finish(&h), d)){
        buffer_free(&j->incoming); // half or broken upload,keep the old checkpoint
        return OK;
    }
    buffer_free(&j->checkpoint);
    j->checkpoint = j->incoming;
    j->incoming = (Buffer){0};
    j->checkpoint_seq++;
    j->checkpoint_at = now;
    log_line(&s->log, "SCHEDULER", 0, "Job %llu checkpoint #%llu received (%zu bytes)", (unsigned long long)j->id,
             (unsigned long long)j->checkpoint_seq, j->checkpoint.len);
    return OK;
}

// everything a registered worker can send us
Err worker_message(Scheduler *s, Peer *p, Frame *f, uint64_t now){
    WorkerRecord *w = p->worker;
    // dead is final, so anything a dead worker still sends is ignored (returning an error closes the connection)
    if(w->health == DEAD){
        return DISCONNECTED;
    }
    Reader r = {.data = f->payload.data, .len = f->payload.len};
    switch(f->type){
    // every 2 sec, this is what keeps the worker alive
    case HEARTBEAT:
        return heartbeat(s, w, &r, now);
    case CACHE_ITEMS:
        return cache_items(w, &r);
    case CACHE_MISS:
        return cache_miss(s, w, &r);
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
    case BLOB_BEGIN:
    case BLOB_CHUNK:
    case BLOB_END:
        return checkpoint_blob(s, w, f, &r, now);
    // anything else (heartbeats etc) isnt handled yet, so we just drop the connection
    // the worker wants to leave. it gets no new jobs from now on, but the ones it has keep running normally
    case DRAIN_BEGIN:
        if(reader_done(&r) != OK){
            return PROTOCOL_ERROR;
        }
        w->draining = true;
        worker_transition(s, w, DRAINING, "requested locally");
        return OK;
    // all its jobs are finished and it is about to disconnect. leaving like this is NOT a failure, so the timers skip it and nothing gets rescued
    case DRAIN_DONE:
        if(reader_done(&r) != OK){
            return PROTOCOL_ERROR;
        }
        w->departed = true;
        return OK;
    default:
        return PROTOCOL_ERROR;
    }
}
