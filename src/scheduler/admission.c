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

// puts the job back in the queue even if its full,why is the reason shown in the log and owner event
Err admission_return(Scheduler *s, Job *j, const char *why, uint64_t now){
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
    job_transition(s, j, QUEUED, why, now);
    schedule_request(s);
    return OK;
}

// fills the error detail the client will print and returns the code
static Err refuse(ErrorDetail *why, Err code, const char *text, unsigned long long id){
    why->code = code;
    snprintf(why->text, sizeof why->text, text, id);
    return code;
}

// turns -depends-on into plain job ids,a g<id> becomes everyone in that group right now (later joiners dont count),unknown job or group = refused
static Err expand_dependencies(Scheduler *s, const SubmitRequest *r, IdVector *out, ErrorDetail *why){
    for(size_t i = 0; i < r->dependency_count; i++){
        DependencyRef d = r->dependencies[i];
        if(d.kind == DEP_JOB){
            if(!job_find(s, d.id)){
                return refuse(why, NOT_FOUND, "Unknown dependency Job %llu.", d.id);
            }
            if(ids_push(out, d.id) != OK){
                return IO_ERROR;
            }
            continue;
        }
        size_t before = out->len;
        for(size_t k = 0; k < s->job_count; k++){
            if(s->jobs[k]->spec.group_id == d.id && ids_push(out, s->jobs[k]->id) != OK){
                return IO_ERROR;
            }
        }
        if(out->len == before){
            return refuse(why, NOT_FOUND, "Unknown dependency group g%llu.", d.id);
        }
    }
    return OK;
}

// accepts one job,out gets its id while the file helper prepares its executable,why gets the reason it was refused
Err admission_begin(Scheduler *s, const char *owner, const SubmitRequest *request, uint64_t now, ErrorDetail *why, JobId *out){
    if(s->stopping){
        return refuse(why, BAD_STATE, "Scheduler is shutting down.", 0);
    }
    if(s->pending_count >= PENDING_CAPACITY){
        return refuse(why, QUEUE_FULL, "QUEUE_FULL: Job queue is full (capacity %llu). Try again later.", PENDING_CAPACITY);
    }
    Err e = validate_submit(request, why);
    if(e != OK){
        return e;
    }
    if(s->next_job == UINT64_MAX){
        return refuse(why, LIMIT_ERROR, "Could not accept the job.", 0);
    }
    char path[MAX_PATH_BYTES];
    int n = strchr(request->binary, '/') && request->binary[0] != '/' ?
        snprintf(path, sizeof path, "%s/%s", s->startup_cwd, request->binary) :
        snprintf(path, sizeof path, "%s", request->binary);
    if(n < 0 || n >= (int)sizeof path){
        return refuse(why, LIMIT_ERROR, "Could not accept the job.", 0);
    }
    Job *j = calloc(1, sizeof *j);
    if(!j){
        return refuse(why, IO_ERROR, "Could not accept the job.", 0);
    }
    j->spec.original_command = strdup(path);
    if(!j->spec.original_command){
        free(j);
        return refuse(why, IO_ERROR, "Could not accept the job.", 0);
    }
    j->id = s->next_job + 1;
    j->attempt = 1;
    j->spec.resources = request->resources;
    j->spec.time_seconds = request->time_seconds;
    j->spec.base_priority = request->priority;
    j->spec.preemptible = request->preemptible;
    j->spec.group_id = request->group_id;
    e = expand_dependencies(s, request, &j->spec.dependency_ids, why);
    if(e != OK){
        job_spec_free(&j->spec);
        free(j);
        return e;
    }
    j->state = j->spec.dependency_ids.len ? WAITING : QUEUED;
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
        return refuse(why, e, "Could not accept the job.", 0);
    }
    s->next_job = j->id;
    s->pending_count++;
    *out = j->id;
    log_line(&s->log, "SCHEDULER", 0, "Job %llu SUBMITTED by %s", (unsigned long long)j->id, j->owner);
    if(j->state == WAITING) log_line(&s->log, "SCHEDULER", 0, "Job %llu WAITING on %zu dependencies", (unsigned long long)j->id, j->spec.dependency_ids.len);
    resolve_dependencies(s, now);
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

// WAITING -> QUEUED once every dependency completed,CANCELLED as soon as one of them failed or got cancelled
void resolve_dependencies(Scheduler *s, uint64_t now){
    for(size_t i = 0; i < s->job_count; i++){
        Job *j = s->jobs[i];
        if(j->state != WAITING){
            continue;
        }
        bool done = true;
        JobId failed = 0;
        for(size_t k = 0; k < j->spec.dependency_ids.len && !failed; k++){
            Job *d = job_find(s, j->spec.dependency_ids.data[k]);
            if(d->state != COMPLETED){
                done = false;
            }
            if(job_terminal(d->state) && d->state != COMPLETED){
                failed = d->id;
            }
        }
        if(failed){
            char why[96];
            snprintf(why, sizeof why, "dependency Job %llu failed or was cancelled", (unsigned long long)failed);
            job_transition(s, j, CANCELLED, why, now);
        }else if(done){
            job_transition(s, j, QUEUED, "dependency satisfied", now);
        }
    }
}
