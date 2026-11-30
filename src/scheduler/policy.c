#include "internal.h"
#include <stdlib.h>

// works out priority from the time actually spent waiting,never goes below one
uint8_t job_priority(const Job *j, uint64_t now){
    uint64_t wait = j->queued_total;
    if(j->state == QUEUED && !j->reservation && now >= j->queued_since){
        wait = deadline_after(wait, now - j->queued_since);
    }
    uint64_t levels = wait / (10 * NS_PER_SECOND);
    return levels >= j->spec.base_priority ? 1 : (uint8_t)(j->spec.base_priority - levels);
}

// sorts by effective priority and then submission id,fifo gives every job priority one
static int ordered_jobs(const void *left, const void *right){
    const Job *a = *(Job *const *)left, *b = *(Job *const *)right;
    if(a->effective_priority != b->effective_priority) return a->effective_priority - b->effective_priority;
    return (a->id > b->id) - (a->id < b->id);
}

// asks for a fresh ordered pass after a change to jobs or workers
void schedule_request(Scheduler *s){
    free(s->ordered);
    s->ordered = NULL;
    s->scheduling_requested = true;
}

// builds one ordered list of queued jobs,the scheduler thread owns this temporary list
static Err order_queue(Scheduler *s, uint64_t now){
    s->order_count = s->order_next = s->worker_next = 0;
    for(size_t i = 0; i < s->job_count; i++){
        if(s->jobs[i]->state == QUEUED) s->order_count++;
    }
    if(s->order_count){
        if(s->order_count > SIZE_MAX / sizeof *s->ordered) return LIMIT_ERROR;
        s->ordered = malloc(s->order_count * sizeof *s->ordered);
        if(!s->ordered) return IO_ERROR;
        size_t n = 0;
        for(size_t i = 0; i < s->job_count; i++){
            Job *j = s->jobs[i];
            if(j->state != QUEUED) continue;
            j->effective_priority = s->priority ? job_priority(j, now) : 1;
            s->ordered[n++] = j;
        }
        qsort(s->ordered, s->order_count, sizeof *s->ordered, ordered_jobs);
    }
    s->scheduling_requested = false;
    return OK;
}

// tries a bounded number of matches and returns one assignment,zero run means idle
Err schedule_slice(Scheduler *s, uint64_t now, size_t max_work, WorkerId *worker, RunKey *run){
    *worker = 0;
    *run = (RunKey){0};
    if(!max_work) return INVALID_ARGUMENT;
    if(s->stopping) goto done;
    if(!s->ordered){
        if(!s->scheduling_requested) return OK;
        Err e = order_queue(s, now);
        if(e != OK) return e;
    }
    while(max_work && s->order_next < s->order_count){
        Job *j = s->ordered[s->order_next];
        if(j->state != QUEUED || (s->priority && j->reservation)){
            s->order_next++;
            s->worker_next = 0;
            max_work--;
            continue;
        }
        // fifo waits for its oldest job's file preparation and started confirmation
        if(j->reservation || !j->program_ready || s->worker_next >= s->worker_count){
            if(!s->priority) break;
            s->order_next++;
            s->worker_next = 0;
            max_work--;
            continue;
        }
        WorkerRecord *w = s->workers[s->worker_next++];
        max_work--;
        Err e = reserve_job_on_worker(s, j, w, now, run);
        if(e == BUSY || e == BAD_STATE) continue;
        if(e != OK){
            schedule_request(s);
            return e;
        }
        *worker = w->id;
        s->order_next++;
        s->worker_next = 0;
        log_line(&s->log, "SCHEDULER", 0, "Job %llu -> Worker %llu (first eligible worker with enough resources)",
                 (unsigned long long)j->id, (unsigned long long)w->id);
        if(s->priority) return OK;
        goto done;
    }
    if(!max_work && s->order_next < s->order_count) return WOULD_BLOCK;
done:
    free(s->ordered);
    s->ordered = NULL;
    return OK;
}
