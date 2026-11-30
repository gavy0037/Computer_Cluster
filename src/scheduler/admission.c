#include "internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

// takes the job out of the pending count if it still has a place in the queue
void admission_release(Scheduler *s, Job *j){
    if(j->pending){
        j->pending = false;
        s->pending_count--;
    }
}

// puts the job with this id back in the queue even if its full,reason says why it came back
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
    if(!j->pending){
        j->pending = true;
        s->pending_count++;
    }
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
    schedule_request(s);
    return OK;
}

// accepts one job,out gets its id while the file helper prepares its executable
Err admission_begin(Scheduler *s, const char *owner, const SubmitRequest *request, uint64_t now, JobId *out){
    if(s->stopping){
        return BAD_STATE;
    }
    if(s->pending_count >= PENDING_CAPACITY){
        return QUEUE_FULL;
    }
    ErrorDetail why = {0};
    Err e = validate_submit(request, &why);
    if(e != OK){
        return e;
    }
    if(s->next_job == UINT64_MAX){
        return LIMIT_ERROR;
    }
    char path[MAX_PATH_BYTES];
    int n = strchr(request->binary, '/') && request->binary[0] != '/' ?
        snprintf(path, sizeof path, "%s/%s", s->startup_cwd, request->binary) :
        snprintf(path, sizeof path, "%s", request->binary);
    if(n < 0 || n >= (int)sizeof path){
        return LIMIT_ERROR;
    }
    Job *j = calloc(1, sizeof *j);
    if(!j){
        return IO_ERROR;
    }
    j->spec.original_command = strdup(path);
    if(!j->spec.original_command){
        free(j);
        return IO_ERROR;
    }
    j->id = s->next_job + 1;
    j->attempt = 1;
    j->spec.resources = request->resources;
    j->spec.time_seconds = request->time_seconds;
    j->spec.base_priority = request->priority;
    j->state = QUEUED;
    j->queued_since = now;
    j->pending = true;
    snprintf(j->owner, sizeof j->owner, "%s", owner);
    e = store_job(s, j);
    if(e == OK){
        e = artifact_submit(s->artifacts, j->id, path);
        if(e != OK){
            s->jobs[--s->job_count] = NULL;
        }
    }
    if(e != OK){
        job_spec_free(&j->spec);
        free(j);
        return e;
    }
    s->next_job = j->id;
    s->pending_count++;
    *out = j->id;
    log_line(&s->log, "SCHEDULER", 0, "Job %llu SUBMITTED by %s",
             (unsigned long long)j->id, j->owner);
    return OK;
}

// applies one file result to its job and consumes the result's program reference
void admission_complete(Scheduler *s, ArtifactResult *result, uint64_t now){
    Job *j = job_find(s, result->job_id);
    if(!j || job_terminal(j->state) || j->program_ready){
        artifact_result_free(result);
        return;
    }
    if(s->stopping || result->error != OK){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Executable preparation failed (error %d,stage %d,errno %d)",
                 s->stopping ? BAD_STATE : result->error, result->stage, result->saved_errno);
        job_transition(s, j, FAILED, j->diagnosis, now);
    }else{
        j->program = result->program;
        result->program = NULL;
        j->spec.mode = j->program ? MODE_FILE : MODE_DIRECT;
        if(j->program) j->spec.artifact = j->program->ref;
        j->program_ready = true;
    }
    artifact_result_free(result);
    schedule_request(s);
}
