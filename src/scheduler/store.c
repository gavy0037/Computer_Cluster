#include "internal.h"
#include <stdlib.h>

Err store_pointer(void *items, size_t *len, size_t *cap, void *item, void **out){
    void **values = items;
    if(*len == *cap){
        if(*cap > SIZE_MAX / sizeof(*values) / 2){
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

Err reserve_run(Scheduler *s, JobId id, WorkerId worker, uint64_t now, RunKey *out){
    Job *j = job_find(s, id);
    WorkerRecord *w = worker_find(s, worker);
    if(!j || !w){
        return NOT_FOUND;
    }
    if(j->state != QUEUED || j->reservation || w->health != ALIVE ||
       w->draining || w->departed || !w->attached){
        return BAD_STATE;
    }
    if(!resources_fit(worker_free(w), j->spec.resources)){
        return BUSY;
    }
    if(s->next_run >= UINT64_MAX){
        return LIMIT_ERROR;
    }
    if(j->artifact_id){
        Err e = artifact_retain(s->artifacts, j->artifact_id);
        if(e != OK){
            return e;
        }
    }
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
    j->stop_reason = STOP_NONE;
    j->counted_running = false;
    admission_release(s, j);
    *out = j->run;
    return OK;
}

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
    if(j->run_owns_artifact){
        artifact_release(s->artifacts, j->artifact_id);
        j->run_owns_artifact = false;
    }
}
