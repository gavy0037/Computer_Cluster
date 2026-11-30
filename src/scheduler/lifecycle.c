#include "internal.h"
#include <stdio.h>

// changes state once,cleans up finished jobs and sends the owner event
void job_transition(Scheduler *s, Job *j, JobState state, const char *reason, uint64_t now){
    JobState previous = j->state;
    if(previous == state || job_terminal(previous)) return;
    j->state = state;
    if(state == QUEUED) j->queued_since = now;
    if(job_terminal(state)){
        logs_end_followers(s, j);
        admission_release(s, j);
        artifact_release(j->program);
        j->program = NULL;
    }
    snprintf(j->last_reason, sizeof j->last_reason, "%s", reason);
    log_line(&s->log, "SCHEDULER", 0, "Job %llu %s -> %s (user %s; %s)",
             (unsigned long long)j->id, job_state_name(previous), job_state_name(state), j->owner, j->last_reason);
    scheduler_event(s, j, previous, j->last_reason);
    schedule_request(s);
}

// accepts reports only from the worker still holding this exact run
static Job *current_job(Scheduler *s, WorkerId worker, RunKey run){
    Job *j = job_find(s, run.job_id);
    return j && j->reservation && j->worker && j->worker->id == worker &&
           run_equal(j->run, run) && !job_terminal(j->state) ? j : NULL;
}

// counts the job as running only after its worker confirms that the child started
Err job_started(Scheduler *s, WorkerId worker, RunKey run, uint64_t now){
    Job *j = current_job(s, worker, run);
    if(!j) return STALE_RUN;
    if(j->counted_running) return OK_ALREADY;
    if(j->state != QUEUED || (j->phase != PREPARING && j->phase != STOPPING)) return BAD_STATE;
    j->phase = EXECUTING;
    j->counted_running = true;
    j->worker->running++;
    job_transition(s, j, RUNNING, "started on assigned worker", now);
    return OK;
}

// explains the result for status and owner events,cpu and wall timeouts stay distinct
static void describe_result(Job *j, const RunResult *r, StopReason reason){
    if(reason == WALL_TIMEOUT || reason == CPU_TIMEOUT){
        snprintf(j->diagnosis, sizeof j->diagnosis, "%s timeout exceeded (%us limit)",
                 reason == CPU_TIMEOUT ? "CPU time" : "Wall-clock", j->spec.time_seconds);
    }else if(reason == STOP_CANCEL){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Cancelled");
    }else if(reason == MEMORY_LIMIT){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Memory limit exceeded");
    }else if(r->exit_kind == EXIT_SETUP){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Could not start (stage %u, errno %d)", (unsigned)r->setup_stage, r->os_errno);
    }else if(reason != STOP_NONE){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Stopped (reason %d)", reason);
    }else if(r->exit_kind == EXIT_SIGNAL){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Terminated by signal %d", r->signal);
    }else{
        snprintf(j->diagnosis, sizeof j->diagnosis, "Exited with code %d", r->exit_code);
    }
}

// releases one finished run,cancel ends it while preemption and migration requeue it
Err job_result(Scheduler *s, WorkerId worker, const RunResult *r, uint64_t now){
    Job *j = current_job(s, worker, r->run);
    if(!j) return STALE_RUN;
    StopReason reason = j->stop_reason == STOP_NONE ? r->intent : j->stop_reason;
    bool success = reason == STOP_NONE && r->exit_kind == EXIT_NORMAL && r->exit_code == 0;
    if(success && !j->counted_running) return PROTOCOL_ERROR;
    describe_result(j, r, reason);
    if(r->final_usage.valid_mask) j->telemetry = r->final_usage;
    release_run(s, j);
    if(reason == PREEMPT || reason == MIGRATE){
        return admission_return(s, j->id, reason == PREEMPT ? REQUEUE_PREEMPT : REQUEUE_MIGRATE, now);
    }
    job_transition(s, j, reason == STOP_CANCEL ? CANCELLED : success ? COMPLETED : FAILED, j->diagnosis, now);
    return OK;
}
