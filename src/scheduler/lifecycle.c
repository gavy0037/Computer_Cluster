#include "internal.h"
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>

// pushes one event line to every session logged in as owner,job output is never an event
void owner_event(Scheduler *s, const char *owner, const char *format, ...){
    char text[1024];
    va_list args;
    va_start(args, format);
    vsnprintf(text, sizeof text, format, args);
    va_end(args);
    for(Peer *p = s->clients; p; p = p->next){
        if(p->user[0] && !strcmp(p->user, owner)) send_text(&p->io, EVENT, text);
    }
}

// the owner sees the spec sentences,the log keeps the A -> B form
void scheduler_event(Scheduler *s, Job *j, JobState previous, const char *reason){
    unsigned long long id = (unsigned long long)j->id;
    if(j->state == RUNNING && j->worker){
        if(j->attempt > 1) owner_event(s, j->owner, "Job %llu (attempt %u) RUNNING on Worker %llu.", id, j->attempt, (unsigned long long)j->worker->id);
        else owner_event(s, j->owner, "Job %llu RUNNING on Worker %llu.", id, (unsigned long long)j->worker->id);
    }else if(j->state == COMPLETED){
        owner_event(s, j->owner, "Job %llu COMPLETED successfully.", id);
    }else if(j->state == FAILED || j->state == FAILED_PERMANENT){
        owner_event(s, j->owner, "Job %llu %s. Reason: %s.", id, job_state_name(j->state), reason);
    }else if(j->state == CANCELLED && j->requester[0]){
        owner_event(s, j->owner, "Job %llu %s -> CANCELLED (requested by %s).", id, job_state_name(previous), j->requester);
    }else if(j->state == QUEUED && previous == WAITING){
        owner_event(s, j->owner, "Job %llu moved from WAITING to QUEUED (dependency satisfied).", id);
    }else if(j->state == QUEUED && previous == LOST){
        // attempt was already raised for the next run,the one that died is attempt-1
        owner_event(s, j->owner, "Job %llu (attempt %u) moved back to QUEUED.", id, j->attempt - 1);
    }else if(j->state == QUEUED && previous == RUNNING && !strncmp(reason, "Job ", 4)){
        // preempt,migrate,the reason already is the full spec sentence
        owner_event(s, j->owner, "%s.", reason);
    }else if(j->state != LOST){
        owner_event(s, j->owner, "Job %llu %s -> %s (%s).", id, job_state_name(previous), job_state_name(j->state), reason);
    }
}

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
        buffer_free(&j->incoming);
    }
    snprintf(j->last_reason, sizeof j->last_reason, "%s", reason);
    // LOST never stays,so its logged together with the next state in one line like the spec
    if(state == LOST){
    }else if(previous == LOST){
        log_line(&s->log, "SCHEDULER", 0, "Job %llu RUNNING -> LOST -> %s", (unsigned long long)j->id, job_state_name(state));
    }else{
        log_line(&s->log, "SCHEDULER", 0, "Job %llu %s -> %s (%s)", (unsigned long long)j->id,
                 job_state_name(previous), job_state_name(state), j->last_reason);
    }
    scheduler_event(s, j, previous, j->last_reason);
    if(job_terminal(state)){
        resolve_dependencies(s, now);
    }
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
    char why[96];
    snprintf(why, sizeof why, "started on Worker %llu, attempt %u", (unsigned long long)worker, j->attempt);
    job_transition(s, j, RUNNING, why, now);
    return OK;
}

static const char *signal_text(int number){
    switch(number){
    case SIGSEGV: return "SIGSEGV - Segmentation Fault";
    case SIGFPE: return "SIGFPE - Floating Point Exception";
    case SIGKILL: return "SIGKILL - Killed";
    case SIGABRT: return "SIGABRT - Aborted";
    case SIGTERM: return "SIGTERM - Terminated";
    default: return strsignal(number);
    }
}

// explains the result for status and owner events,a cpu limit (SIGXCPU) is reported as a wall-clock timeout
static void describe_result(Job *j, const RunResult *r, StopReason reason){
    if(reason == WALL_TIMEOUT || reason == CPU_TIMEOUT || (r->exit_kind == EXIT_SIGNAL && r->signal == SIGXCPU)){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Wall-clock timeout exceeded (%us limit)", j->spec.time_seconds);
    }else if(reason == STOP_CANCEL){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Cancellation requested by %s", j->requester);
    }else if(reason == MEMORY_LIMIT){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Memory limit exceeded (%lluMB limit)",
                 (unsigned long long)(j->spec.resources.ram_bytes / BYTES_PER_MIB));
    }else if(reason == RESOURCE_LIMIT){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Resources exceeded (process limit of %u reached)", JOB_PROCESS_LIMIT);
    }else if(reason == PREEMPT){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Preempted for priority 1 job");
    }else if(reason == MIGRATE){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Stopped for migration");
    }else if(r->exit_kind == EXIT_SETUP && r->setup_stage == ST_EXEC){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Exited with code 127 (command not found)");
    }else if(r->exit_kind == EXIT_SETUP){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Could not start (stage %u, errno %d)", (unsigned)r->setup_stage, r->os_errno);
    }else if(reason != STOP_NONE){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Stopped (reason %d)", reason);
    }else if(r->exit_kind == EXIT_SIGNAL){
        const char *name = signal_text(r->signal);
        snprintf(j->diagnosis, sizeof j->diagnosis, "Terminated by signal %d (%s)", r->signal, name ? name : "Unknown signal");
    }else if(r->exit_code == 0){
        snprintf(j->diagnosis, sizeof j->diagnosis, "Completed successfully (exit code 0)");
    }else{
        snprintf(j->diagnosis, sizeof j->diagnosis, "Exited with code %d%s", r->exit_code,
                 r->exit_code == 127 ? " (command not found)" : r->exit_code == 126 ? " (job setup or permission error)" : "");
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
        char why[200];
        snprintf(why, sizeof why, "Job %llu stopped on Worker %llu and moved back to QUEUED; it resumes from checkpoint #%llu",
                 (unsigned long long)j->id, (unsigned long long)worker, (unsigned long long)j->checkpoint_seq);
        if(reason == MIGRATE) j->avoid = worker;
        return admission_return(s, j, why, now);
    }
    job_transition(s, j, reason == STOP_CANCEL ? CANCELLED : success ? COMPLETED : FAILED, j->diagnosis, now);
    return OK;
}
