#include "internal.h"
#include <stdlib.h>
#include <string.h>

Err store_pointer(void *items, size_t *len, size_t *cap, void *item, void **out){
    void **values = items;
    if(*len == *cap){
        if((*cap)*sizeof(void*) > SIZE_MAX/2){
            return LIMIT_ERROR;
        }
        size_t next = *cap ? (*cap )*2 : 16;
        void *p = realloc(values, next*sizeof(void*));
        if(!p){
            return IO_ERROR;
        }
        values = p;
        *cap = next;
    }
    values[(*len)++] = item;
    *out = values;
    return OK;
}

Job *job_find(const Scheduler *s, JobId id){
    if(!id || id > s->job_count){
        return NULL;
    }
    Job *j = s->jobs[id - 1];
    return j->id == id ? j : NULL;
}

WorkerRecord *worker_find(const Scheduler *s, WorkerId id){
    for(size_t i = 0; i < s->worker_count; i++){
        if(s->workers[i]->id == id){
            return s->workers[i];
        }
    }
    return NULL;
}

Err store_job(Scheduler *s, Job *j){
    void *next = s->jobs;
    Err e = store_pointer(s->jobs, &s->job_count, &s->job_cap, j, &next);
    if(e == OK){
        s->jobs = next;
    }
    return e;
}

bool resources_fit(Resource free, Resource need){
    return free.cores >= need.cores && free.ram_bytes >= need.ram_bytes && free.gpus >= need.gpus;
}

Resource worker_free(const WorkerRecord *w){
    if(!resources_fit(w->capacity, w->held)){
        return (Resource){0};
    }
    return (Resource){w->capacity.cores - w->held.cores, w->capacity.ram_bytes - w->held.ram_bytes, w->capacity.gpus - w->held.gpus};
}

bool worker_cached(const WorkerRecord *w, Digest digest){
    // caching is added later so no worker has a cached binary yet
    (void)w;
    (void)digest;
    // this void is so that this thing can compile for now
    return false;
}

Err worker_cache_add(WorkerRecord *w, Digest digest){
    if(worker_cached(w, digest)){
        return OK;
    }
    if(w->cache_count >= SIZE_MAX / sizeof(Digest) - 1){
        return LIMIT_ERROR;
    }
    void *p = realloc(w->cache, (w->cache_count + 1) * sizeof(Digest));
    if(!p){
        return IO_ERROR;
    }
    w->cache = p;
    w->cache[w->cache_count++] = digest;
    return OK;
}

void worker_cache_remove(WorkerRecord *w, Digest digest){
    for(size_t i = 0; i < w->cache_count; i++){
        if(digest_equal(w->cache[i], digest)){
            memmove(w->cache + i, w->cache + i + 1, (w->cache_count - i - 1) * sizeof(Digest));
            w->cache_count--;
            return;
        }
    }
}

RunReceipt *receipt_find(Scheduler *s, WorkerId worker, RunKey key){
    for(RunReceipt *r = s->receipts; r; r = r->next){
        if(r->worker->id == worker && run_equal(r->run, key)){
            return r;
        }
    }
    return NULL;
}

//unblocks the preempted jobs once the trigger job ends,then asks for the running again
void release_holds(Scheduler *s, JobId trigger){
    for(size_t i = 0; i < s->job_count; i++){
        if(s->jobs[i]->hold_trigger == trigger){
            s->jobs[i]->hold_trigger = 0;
        }
    }
    schedule_request(s, CAUSE_RESULT);
}

//cancels an active preemption claim on a worker, and unblocks the current preempted jobs due to this job
void claim_abort(Scheduler *s, WorkerRecord *w){
    if(!w->claim_trigger){
        return;
    }
    JobId trigger = w->claim_trigger;
    Job *j = job_find(s, trigger);
    w->held.cores -= w->claim_held.cores;
    w->held.ram_bytes -= w->claim_held.ram_bytes;
    w->held.gpus -= w->claim_held.gpus;
    w->claim_held = (Resource){0};
    w->claim_trigger = 0;
    if(j){
        j->claim_pending = false;
    }
    release_holds(s, trigger);
}

//fills the required feilds for the worker and modifies the worker's resources to make them hold
Err reserve_run(Scheduler *s, JobId id, WorkerId worker, uint64_t now, RunKey *out){
    Job *j = job_find(s, id);
    WorkerRecord *w = worker_find(s, worker);
    if(!j || !w){
        return NOT_FOUND;
    }
    if(j->state != QUEUED || j->phase != PH_NONE || j->reservation || j->claim_pending || w->health != ALIVE || w->draining || w->departed || !w->attached || !w->inventory_ready){
        return BAD_STATE;
    }
    if(!resources_fit(worker_free(w), j->spec.resources)){
        return BUSY;
    }
    if(s->next_run >= UINT64_MAX){
        return LIMIT_ERROR;
    }
    RunReceipt *receipt = calloc(1, sizeof *receipt);
    if(!receipt){
        return IO_ERROR;
    }
    if(j->artifact_id){
        Err e = artifact_retain(s->artifacts, j->artifact_id);
        if(e != OK){
            free(receipt);
            return e;
        }
    }
    void *active = w->active;
    Err added = store_pointer(w->active, &w->active_count, &w->active_cap, j, &active);
    if(added != OK){
        if(j->artifact_id){
            artifact_release(s->artifacts, j->artifact_id);
        }
        free(receipt);
        return added;
    }
    w->active = active;
    j->run_owns_artifact = j->artifact_id != 0;
    Resource r = j->spec.resources;
    w->held.cores += r.cores;
    w->held.ram_bytes += r.ram_bytes;
    w->held.gpus += r.gpus;
    j->queued_total += now - j->queued_since;
    j->worker = w;
    j->reservation = true;
    j->phase = PREPARING;
    j->run = (RunKey){
        j->id,
        ++s->next_run
    };
    j->telemetry = (Telemetry){
        .run = j->run
    };
    j->diagnosis[0] = 0;
    receipt->run = j->run;
    receipt->worker = w;
    receipt->next = s->receipts;
    s->receipts = receipt;
    j->receipt = receipt;
    j->received_run_output = j->received_checkpoint_seq = 0;
    j->run_base = j->output.end;
    j->have_result = j->have_data_end = false;
    j->prepare_sent = j->accepted = j->prepared_received = j->start_sent = false;
    j->stop_pending = j->stop_sent = false;
    j->stop_reason = STOP_NONE;
    j->force_program = false;
    j->input_stage = 0;
    j->counted_running = false;
    buffer_free(&j->tx.memory);
    buffer_free(&j->tx.chunk);
    j->tx = (ProgramTx){0};
    admission_release(s, j);
    *out = j->run;
    return OK;
}

// returns that resources from this worker, returns min of needed and released
static Resource claim_piece(Resource released, Resource need, Resource held){
    Resource high_priority_needs = { 
        need.cores - held.cores, 
        need.ram_bytes - held.ram_bytes, 
        need.gpus - held.gpus
    };
    return (Resource){
        released.cores < high_priority_needs.cores ? released.cores : high_priority_needs.cores, 
        released.ram_bytes < high_priority_needs.ram_bytes ? released.ram_bytes : high_priority_needs.ram_bytes, 
        released.gpus < high_priority_needs.gpus ? released.gpus : high_priority_needs.gpus
    };
}

// just releases the resources on the worker for job j and if there was a high priority job then assings it those resources
void release_run(Scheduler *s, Job *j){
    if(!j->reservation){
        return;
    }
    WorkerRecord *w = j->worker;
    Resource r = j->spec.resources;
    w->held.cores -= r.cores;
    w->held.ram_bytes -= r.ram_bytes;
    w->held.gpus -= r.gpus;
    if(j->counted_running && w->running){
        w->running--;
    }
    j->counted_running = false;
    j->reservation = false;
    j->phase = DONE;
    for(size_t i = 0; i < w->active_count; i++){
        if(w->active[i] == j){
            memmove(w->active + i, w->active + i + 1, (w->active_count-i-1)*sizeof(Job *));
            w->active_count--;
            break;
        }
    }
    if(w->claim_trigger && w->health == ALIVE && !w->draining){ // so that if there is a high priority job, then other low priority job do not claim these resources again
        Job *trigger = job_find(s, w->claim_trigger);
        if(trigger && trigger->state == QUEUED && !trigger->cancel_requested){
            Resource add = claim_piece(r, trigger->spec.resources, w->claim_held);
            w->held.cores += add.cores;
            w->held.ram_bytes += add.ram_bytes;
            w->held.gpus += add.gpus;
            w->claim_held.cores += add.cores;
            w->claim_held.ram_bytes += add.ram_bytes;
            w->claim_held.gpus += add.gpus;
        }else{
            claim_abort(s, w);
        }
    }
    if(j->run_owns_artifact){
        artifact_release(s->artifacts, j->artifact_id);
        j->run_owns_artifact = false;
    }
    buffer_free(&j->tx.memory);
    buffer_free(&j->tx.chunk);
    j->tx = (ProgramTx){0};
}
