#include "internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

// works out priority from the time waited since the job last entered the queue,never goes below one
uint8_t job_priority(const Job *j, uint64_t now){
    uint64_t wait = 0;
    if(j->state == QUEUED && !j->reservation && now >= j->queued_since){
        wait = now - j->queued_since;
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

// asks for a pass on the next loop turn after a change to jobs or workers
void schedule_request(Scheduler *s){
    s->scheduling_requested = true;
}

bool worker_has(const WorkerRecord *w, Digest d){
    for(size_t i = 0; i < w->cached_count; i++){
        if(digest_equal(w->cached[i], d)) return true;
    }
    return false;
}

static bool usable(const WorkerRecord *w){
    return w->health == ALIVE && w->attached && !w->draining && !w->departed;
}

static bool idle(const WorkerRecord *w){
    return !w->held.cores && !w->held.ram_bytes && !w->held.gpus;
}

static bool cached(const Job *j, const WorkerRecord *w){
    return j->spec.mode == MODE_FILE && worker_has(w, j->spec.artifact.digest);
}

// idle first,then binary cached,then lower cpu load,then fewer jobs,then lower id; rule says which one decided
static int compare(const Job *j, const WorkerRecord *a, const WorkerRecord *b, const char **rule){
    if(idle(a) != idle(b)){
        *rule = "idle vs busy";
        return idle(a) ? -1 : 1;
    }
    if(cached(j, a) != cached(j, b)){
        *rule = "binary cached vs not cached within the same idle/busy group";
        return cached(j, a) ? -1 : 1;
    }
    if(a->cpu_load != b->cpu_load){
        *rule = "lower CPU load";
        return a->cpu_load < b->cpu_load ? -1 : 1;
    }
    if(a->running != b->running){
        *rule = "fewer running jobs";
        return a->running < b->running ? -1 : 1;
    }
    *rule = "lower worker ID";
    return a->id < b->id ? -1 : 1;
}

// picks the best qualifying worker and logs the decision,null when none fits
static WorkerRecord *pick_worker(Scheduler *s, Job *j){
    WorkerRecord *best = NULL, *second = NULL;
    bool other = false;
    const char *rule = NULL;
    for(int pass = 0; pass < 2 && !best; pass++){
        for(size_t i = 0; i < s->worker_count; i++){
            WorkerRecord *w = s->workers[i];
            if(!usable(w) || !resources_fit(worker_free(w), j->spec.resources)) continue;
            // a migrated job avoids its source worker when another worker qualifies
            if(pass == 0 && j->avoid && w->id == j->avoid){
                other = true;
                continue;
            }
            if(!best || compare(j, w, best, &rule) < 0){
                second = best;
                best = w;
            }else if(!second || compare(j, w, second, &rule) < 0){
                second = w;
            }
        }
        if(!other) break;
    }
    if(!best) return NULL;
    char why[160];
    if(second){
        compare(j, best, second, &rule);
        snprintf(why, sizeof why, "chosen over %llu: %s; CPU %u%% vs %u%%", (unsigned long long)second->id, rule,
                 best->cpu_load / 100, second->cpu_load / 100);
    }else{
        snprintf(why, sizeof why, "only qualifying worker");
    }
    log_line(&s->log, "SCHEDULER", 0, "Job %llu -> Worker %llu (%s)", (unsigned long long)j->id,
             (unsigned long long)best->id, why);
    return best;
}

// cores this user is holding right now (only jobs that have a worker reserved)
static uint32_t user_cores(const Scheduler *s, const char *owner){
    uint32_t n = 0;
    for(size_t i = 0; i < s->job_count; i++){
        const Job *j = s->jobs[i];
        if(j->reservation && !strcmp(j->owner, owner)) n += j->spec.resources.cores;
    }
    return n;
}

// over quota = more than half of all the cores that are still usable, exactly half is ok
static bool over_quota(const Scheduler *s, const char *owner){
    uint64_t total = 0;
    for(size_t i = 0; i < s->worker_count; i++){
        if(s->workers[i]->health != DEAD && !s->workers[i]->departed) total += s->workers[i]->capacity.cores;
    }
    return 2 * (uint64_t)user_cores(s, owner) > total;
}

// an over quota user's job has to wait only while some other user who is under quota has a queued job
static bool quota_skip(Scheduler *s, Job *j, Job **order, size_t count){
    if(!over_quota(s, j->owner)) return false;
    for(size_t i = 0; i < count; i++){
        Job *o = order[i];
        if(o->state == QUEUED && !o->reservation && strcmp(o->owner, j->owner) && !over_quota(s, o->owner)){
            if(!j->quota_logged){
                log_line(&s->log, "SCHEDULER", 0, "Skipping Job %llu (user %s, quota exceeded) in favor of Job %llu (user %s)",
                         (unsigned long long)j->id, j->owner, (unsigned long long)o->id, o->owner);
                j->quota_logged = true;
            }
            return true;
        }
    }
    return false;
}

// one pass over the queued jobs: fifo stops at the first job that cannot be placed,priority goes on
void schedule_pass(Scheduler *s, uint64_t now){
    s->scheduling_requested = false;
    s->last_pass = now;
    if(s->stopping || !s->job_count) return;
    Job **order = malloc(s->job_count * sizeof *order);
    if(!order) return;
    size_t count = 0;
    for(size_t i = 0; i < s->job_count; i++){
        Job *j = s->jobs[i];
        if(j->state != QUEUED || j->reservation) continue;
        j->effective_priority = s->priority ? job_priority(j, now) : 1;
        order[count++] = j;
    }
    qsort(order, count, sizeof *order, ordered_jobs);
    for(size_t i = 0; i < count; i++){
        Job *j = order[i];
        if(j->state != QUEUED || j->reservation) continue;
        if(!j->program_ready){
            if(!s->priority) break; // fifo waits for the oldest job's executable to be read
            continue;
        }
        if(quota_skip(s, j, order, count)) continue;
        WorkerRecord *w = pick_worker(s, j);
        if(w){
            if(send_assignment(s, j, w, now) != OK) schedule_request(s);
            continue;
        }
        if(!s->priority) break; // fifo head-of-line blocking
    }
    free(order);
}
