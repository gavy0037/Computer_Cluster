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
