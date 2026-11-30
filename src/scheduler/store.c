#include "internal.h"
#include <stdlib.h>

// adds item to the pointer array,grows it if needed and gives the updated array back in out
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

// uses the job id to look up its place in the scheduler job array
Job *job_find(const Scheduler *s, JobId id){
    if(!id || id > s->job_count){
        return NULL;
    }
    Job *j = s->jobs[id - 1];
    return j->id == id ? j : NULL;
}

// goes through the workers to find the one with this id
WorkerRecord *worker_find(const Scheduler *s, WorkerId id){
    for(size_t i = 0; i < s->worker_count; i++){
        if(s->workers[i]->id == id){
            return s->workers[i];
        }
    }
    return NULL;
}

// adds the job to the scheduler and saves the updated job array
Err store_job(Scheduler *s, Job *j){
    void *next = s->jobs;
    Err e = store_pointer(s->jobs, &s->job_count, &s->job_cap, j, &next);
    if(e == OK){
        s->jobs = next;
    }
    return e;
}

// checks if the free cores,ram and gpus are enough for what the job needs
bool resources_fit(Resource free, Resource need){
    return free.cores >= need.cores && free.ram_bytes >= need.ram_bytes && free.gpus >= need.gpus;
}

// returns whats still free on the worker after subtracting the resources already held
Resource worker_free(const WorkerRecord *w){
    if(!resources_fit(w->capacity, w->held)){
        return (Resource){0};
    }
    return (Resource){w->capacity.cores - w->held.cores, w->capacity.ram_bytes - w->held.ram_bytes, w->capacity.gpus - w->held.gpus};
}

// holds resources for job id on this worker and puts the new run key in out
Err reserve_run(Scheduler *s, JobId id, WorkerId worker, uint64_t now, RunKey *out){
    Job *j = job_find(s, id);
    WorkerRecord *w = worker_find(s, worker);
    if(!j || !w){
        return NOT_FOUND;
    }
    return reserve_job_on_worker(s, j, w, now, out);
}

// holds resources for an already found job and worker before sending its assignment
Err reserve_job_on_worker(Scheduler *s, Job *j, WorkerRecord *w, uint64_t now, RunKey *out){
    if(j->state != QUEUED || !j->program_ready || j->reservation || w->health != ALIVE ||
       w->draining || w->departed || !w->attached){
        return BAD_STATE;
    }
    if(!resources_fit(worker_free(w), j->spec.resources)){
        return BUSY;
    }
    if(s->next_run >= UINT64_MAX){
        return LIMIT_ERROR;
    }
    Err e = artifact_retain(j->program);
    if(e != OK) return e;
    j->run_program = j->program;
    Resource r = j->spec.resources;
    w->held.cores += r.cores;
    w->held.ram_bytes += r.ram_bytes;
    w->held.gpus += r.gpus;
    if(now < j->queued_since) now = j->queued_since;
    j->queued_total = deadline_after(j->queued_total, now - j->queued_since);
    j->worker = w;
    j->reservation = true;
    j->phase = PREPARING;
    j->run = (RunKey){
        j->id,
        ++s->next_run
    };
    j->received_run_output = 0;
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

// gives back the resources held by the run and drops its executable reference once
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
    artifact_release(j->run_program);
    j->run_program = NULL;
    (void)s;
}
