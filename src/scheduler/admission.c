#include "internal.h"
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

//finds a available admission array index
Err admission_slot(Scheduler *s, size_t *out){
    if(s->stopping){
        return BAD_STATE;
    }
    size_t pending = 0;
    for(size_t i = 0; i < s->job_count; i++){
        if(s->jobs[i]->returned && !job_terminal(s->jobs[i]->state)){
            pending++;
        }
    }
    for(size_t i = 0; i < PENDING_CAPACITY; i++){
        if(s->admission_used[i]){
            pending++;
        }
    }
    if(pending >= PENDING_CAPACITY){
        return QUEUE_FULL;
    }
    for(size_t i = 0; i < PENDING_CAPACITY; i++){
        if(!s->admission_used[i]){
            s->admission_used[i] = true;
            *out = i;
            return OK;
        }
    }
    return QUEUE_FULL;
}

// frees an admission slot when job starts running or completes
void admission_release(Scheduler *s, Job *j){
    if(j->admission_slot < PENDING_CAPACITY){
        s->admission_used[j->admission_slot] = false;
        j->admission_slot = SIZE_MAX;
    }
    j->returned = false;
}

// requeues a job after internal failure like worker loss or preemption without counting as user failure
Err admission_return(Scheduler *s, JobId id, RequeueReason reason, uint64_t now){
    Job *j = job_find(s, id);
    if(!j){
        return NOT_FOUND;
    }
    if(job_terminal(j->state)){
        return ALREADY_TERMINAL;
    }
    if(j->reservation){
        return BAD_STATE;
    }
    j->phase = PH_NONE;
    j->worker = NULL;
    j->returned = true;
    j->queued_since = now;
    const char *why = "preparation deferred";
    if(reason == REQUEUE_LOSS){
        why = "worker lost";
    }else if(reason == REQUEUE_PREEMPT){
        why = "preempted";
    }else if(reason == REQUEUE_MIGRATE){
        why = "migrated";
    }
    job_transition(s, j, QUEUED, why, now);
    schedule_request(s, CAUSE_RESULT);
    return OK;
}
