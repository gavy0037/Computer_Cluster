#include "internal.h"
#include <stdio.h>

// changes the job state,cleans up if it finished and tells its owner
void job_transition(Scheduler *s, Job *j, JobState state, const char *reason, uint64_t now){
    JobState previous = j->state;
    if(previous == state || job_terminal(previous)){
        return;
    }
    j->state = state;
    if(state == QUEUED){
        j->queued_since = now;
    }
    if(job_terminal(state)){
        admission_release(s, j);
        if(j->owns_artifact){
            artifact_release(s->artifacts, j->artifact_id);
            j->owns_artifact = false;
        }
    }
    snprintf(j->last_reason, sizeof j->last_reason, "%s", reason);
    log_line(&s->log, "SCHEDULER", 0, "Job %llu %s -> %s (%s)", (unsigned long long)j->id, job_state_name(previous), job_state_name(state), j->last_reason);
    scheduler_event(s, j, previous, j->last_reason);
}

// finds the job only if this worker still owns the run it is reporting
static Job *current_job(Scheduler *s, WorkerId worker, RunKey run){
    Job *j = job_find(s, run.job_id);
    if(!j || !j->reservation || !j->worker || j->worker->id != worker || !run_equal(j->run, run) || job_terminal(j->state)){
        return NULL;
    }
    return j;
}

// marks the job running once the worker says the program has started
Err job_started(Scheduler *s, WorkerId worker, RunKey run, uint64_t now){
    Job *j = current_job(s, worker, run);
    if(!j){
        return STALE_RUN;
    }
    if(j->counted_running){
        return OK_ALREADY;
    }
    if(j->phase != PREPARING || j->state != QUEUED){
        return BAD_STATE;
    }
    j->phase = EXECUTING;
    j->counted_running = true;
    j->worker->running++;
    job_transition(s, j, RUNNING, "started on assigned worker", now);
    return OK;
}

// saves a short reason so the client can see how the job ended
static void describe_result(Job *j, const RunResult *result){
    if(result->intent == WALL_TIMEOUT || result->intent == CPU_TIMEOUT){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Wall-clock timeout exceeded (%us limit)", j->spec.time_seconds);
    }else if(result->intent == MEMORY_LIMIT){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Memory limit exceeded");
    }else if(result->exit_kind == EXIT_SETUP){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Could not start (stage %u, errno %d)", (unsigned)result->setup_stage, result->os_errno);
    }else if(result->intent != STOP_NONE){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Stopped (reason %d)", result->intent);
    }else if(result->exit_kind == EXIT_SIGNAL){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Terminated by signal %d", result->signal);
    }else{
        snprintf(j->diagnosis, sizeof j->diagnosis, "Exited with code %d", result->exit_code);
    }
}

// finishes the current run when the worker sends its result after the last output
Err job_result(Scheduler *s, WorkerId worker, const RunResult *result, uint64_t now){
    Job *j = current_job(s, worker, result->run);
    if(!j){
        return STALE_RUN;
    }
    if(j->phase != PREPARING && j->phase != EXECUTING){
        return BAD_STATE;
    }
    bool success = result->intent == STOP_NONE && result->exit_kind == EXIT_NORMAL && result->exit_code == 0;
    if(success && j->phase != EXECUTING){
        return PROTOCOL_ERROR;
    }
    describe_result(j, result);
    if(result->final_usage.valid_mask){
        j->telemetry = result->final_usage;
    }
    release_run(s, j);
    job_transition(s, j, success ? COMPLETED : FAILED, j->diagnosis, now);
    schedule_request(s, CAUSE_RESULT);
    return OK;
}
