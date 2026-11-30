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
    schedule_request(s, CAUSE_RESULT);
    return OK;
}

// checks if theres room for the request and starts file work,out gets the ticket used to match the result
Err admission_begin(Scheduler *s, ClientKey client, const SubmitRequest *request,
                    uint64_t now, AdmissionTicket *out){
    (void)now;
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
    if(s->next_ticket == UINT64_MAX){
        return LIMIT_ERROR;
    }
    PendingAdmission *p = calloc(1, sizeof *p);
    if(!p){
        return IO_ERROR;
    }
    p->request = *request;
    p->request.binary = strdup(request->binary);
    p->client = client;
    if(!p->request.binary){
        e = IO_ERROR;
        goto bad;
    }
    int n;
    if(strchr(request->binary, '/') && request->binary[0] != '/'){
        n = snprintf(p->resolved, sizeof p->resolved, "%s/%s", s->startup_cwd, request->binary);
    }else{
        n = snprintf(p->resolved, sizeof p->resolved, "%s", request->binary);
    }
    if(n < 0 || n >= (int)sizeof p->resolved){
        e = LIMIT_ERROR;
        goto bad;
    }
    p->ticket = ++s->next_ticket;
    e = artifact_submit(s->artifacts, p->ticket, p->resolved);
    if(e != OK){
        goto bad;
    }
    p->next = s->pending;
    s->pending = p;
    s->pending_count++;
    *out = p->ticket;
    return PENDING;
bad:
    submit_request_free(&p->request);
    free(p);
    return e;
}

// makes a queued job from the pending request,takes ownership of spec and puts the new job in out
static Err submitted_job(Scheduler *s, PendingAdmission *p, JobSpec *spec,
                         ArtifactId artifact, uint64_t now, Job **out){
    if(s->next_job == UINT64_MAX){
        return LIMIT_ERROR;
    }
    Job *j = calloc(1, sizeof *j);
    if(!j){
        return IO_ERROR;
    }
    j->id = s->next_job + 1;
    j->attempt = 1;
    j->spec = *spec;
    j->artifact_id = artifact;
    j->owns_artifact = artifact != 0;
    j->state = QUEUED;
    j->queued_since = now;
    j->pending = true;
    memcpy(j->owner, p->client.username, USERNAME_BYTES);
    Err e = store_job(s, j);
    if(e != OK){
        free(j);
        return e;
    }
    *spec = (JobSpec){0};
    s->next_job++;
    *out = j;
    return OK;
}

// matches the file result to its ticket,queues the job on success and replies to the client
void admission_complete(Scheduler *s, AdmissionTicket ticket, const ArtifactResult *result,
                        uint64_t now){
    // the file worker returns results in submission order
    PendingAdmission **link = &s->pending;
    while(*link && (*link)->ticket != ticket){
        link = &(*link)->next;
    }
    if(!*link){
        if(result->artifact_id){
            artifact_release(s->artifacts, result->artifact_id);
        }
        return;
    }
    PendingAdmission *p = *link;
    *link = p->next;
    Err e = s->stopping ? BAD_STATE : result->error;
    JobSpec spec = {0};
    Job *job = NULL;
    if(e == OK){
        spec.original_command =
            strdup(result->mode == MODE_DIRECT ? p->resolved : p->request.binary);
        if(!spec.original_command){
            e = IO_ERROR;
        }
        spec.mode = result->mode;
        spec.has_artifact = result->mode == MODE_FILE;
        spec.artifact = result->ref;
        spec.resources = p->request.resources;
        spec.time_seconds = p->request.time_seconds;
        spec.base_priority = p->request.priority;
    }
    if(e == OK){
        e = submitted_job(s, p, &spec, result->artifact_id, now, &job);
    }
    if(e != OK){
        s->pending_count--;
        if(result->artifact_id){
            artifact_release(s->artifacts, result->artifact_id);
        }
        request_reply(s, p->client, SUBMIT_REPLY, e, result->stage,
                      e == FILE_CHANGED ? 0 : result->saved_errno,
                      "submission could not be committed", 0, 0, 0);
    }else{
        request_reply(s, p->client, SUBMIT_REPLY, OK, ST_NONE, 0,
                      "submitted", 1, job->id, job->state);
        log_line(&s->log, "SCHEDULER", 0, "Job %llu SUBMITTED by %s",
                 (unsigned long long)job->id, job->owner);
        if(result->mode == MODE_DIRECT && strchr(p->request.binary, '/')){
            log_line(&s->log,
                     "SCHEDULER",
                     0,
                     "Program for %s runs directly on worker; no transfer",
                     p->client.username);
        }
        schedule_request(s, CAUSE_SUBMIT);
    }
    job_spec_free(&spec);
    submit_request_free(&p->request);
    free(p);
}
