#ifndef _XOPEN_SOURCE
#define _XOPEN_SOURCE 700
#endif
#include "internal.h"
#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

static int remove_entry(const char *path, const struct stat *st, int flag, struct FTW *ftw){
    (void)st; (void)flag; (void)ftw;
    return remove(path);
}

// deletes a job directory and everything the job left in it
static void remove_tree(const char *path){
    nftw(path, remove_entry, 16, FTW_DEPTH | FTW_PHYS);
}

Run *run_find(Worker *w, RunKey key){
    for(Run *r = w->runs; r; r = r->next){
        if(run_equal(r->run, key)) return r;
    }
    return NULL;
}

size_t runs_count(const Worker *w){
    size_t n = 0;
    for(const Run *r = w->runs; r; r = r->next) n++;
    return n;
}

// writes the whole buffer to a new file
static Err write_file(const char *path, const Buffer *b){
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
    if(fd < 0) return IO_ERROR;
    size_t done = 0;
    while(done < b->len){
        ssize_t n = write(fd, b->data + done, b->len - done);
        if(n < 0 && errno == EINTR) continue;
        if(n <= 0){
            close(fd);
            return IO_ERROR;
        }
        done += (size_t)n;
    }
    return close(fd) < 0 ? IO_ERROR : OK;
}

// sends the final result frame for a run
static void send_result(Worker *w, Run *r){
    RunResult x = {.run = r->run, .intent = r->intent, .final_usage = r->telemetry};
    if(r->setup.stage){
        x.exit_kind = EXIT_SETUP;
        x.setup_stage = r->setup.stage;
        x.os_errno = r->setup.saved_errno;
    }else if(WIFSIGNALED(r->status)){
        x.exit_kind = EXIT_SIGNAL;
        x.signal = WTERMSIG(r->status);
        if(x.signal == SIGXCPU && x.intent == STOP_NONE) x.intent = CPU_TIMEOUT;
    }else{
        x.exit_kind = EXIT_NORMAL;
        x.exit_code = WEXITSTATUS(r->status);
    }
    if(r->pid > 0) platform_normalize_usage(&r->usage, &x.final_usage);
    Message m = {.type = RESULT};
    if(put_result(&m.payload, &x) == OK) net_enqueue(&w->io, &m, TX_CONTROL);
    frame_free(&m);
    if(x.exit_kind == EXIT_SETUP){
        log_line(&w->log, "WORKER", w->id, "Job %llu RUNNING -> FAILED. Job setup failed at stage %u (%s)",
                 (unsigned long long)r->run.job_id, (unsigned)x.setup_stage, strerror(x.os_errno));
    }else if(x.exit_kind == EXIT_SIGNAL){
        log_line(&w->log, "WORKER", w->id, "Job %llu finished: signal %d", (unsigned long long)r->run.job_id, x.signal);
    }else{
        log_line(&w->log, "WORKER", w->id, "Job %llu finished: exit code %d", (unsigned long long)r->run.job_id, x.exit_code);
    }
}

// unlinks and frees a finished run after its report was queued
static void run_free(Worker *w, Run *r){
    for(Run **p = &w->runs; *p; p = &(*p)->next){
        if(*p == r){
            *p = r->next;
            break;
        }
    }
    output_close(&r->output);
    checkpoint_reader_close(&r->checkpoint);
    cache_unpin(r->entry);
    remove_tree(r->directory);
    job_spec_free(&r->spec);
    free(r);
}

// creates /tmp/cluster_job_<id>,stages the checkpoint,forks and execs the job
Err run_start(Worker *w, RunKey key, JobSpec *spec){
    Run *r = calloc(1, sizeof *r);
    if(!r) return IO_ERROR;
    r->run = key;
    r->spec = *spec;
    *spec = (JobSpec){0};
    r->intent = STOP_NONE;
    r->output.fd = -1;
    r->telemetry.run = key;
    r->next = w->runs;
    w->runs = r;
    RunPreparation p = {.spec = r->spec, .parent_pid = getpid(), .worker_uid = geteuid(), .nobody_uid = w->nobody_uid, .nobody_gid = w->nobody_gid};
    snprintf(r->directory, sizeof r->directory, "/tmp/cluster_job_%llu", (unsigned long long)key.job_id);
    snprintf(p.directory, sizeof p.directory, "%s", r->directory);
    if(r->spec.mode == MODE_FILE){
        if(cache_lookup_pin(&w->cache, &r->spec.artifact, &r->entry) != OK){
            log_line(&w->log, "WORKER", w->id, "Job %llu: cached executable missing; requesting full transfer",
                     (unsigned long long)key.job_id);
            Message m = {.type = CACHE_MISS};
            if(put_run(&m.payload, key) == OK) net_enqueue(&w->io, &m, TX_CONTROL);
            frame_free(&m);
            w->runs = r->next;
            job_spec_free(&r->spec);
            free(r);
            return NOT_FOUND;
        }
        snprintf(p.cache_source, sizeof p.cache_source, "%s", r->entry->path);
        cache_started(&w->cache, r->entry);
    }
    char path[MAX_PATH_BYTES + 32];
    remove_tree(r->directory); // a stale directory from an older run
    int fd = -1;
    int pipefd[2] = {-1, -1};
    r->setup.stage = ST_DIRECTORY;
    if(mkdir(r->directory, 0700) < 0) goto setup_failed;
    snprintf(path, sizeof path, "%s/output.log", r->directory);
    fd = open(path, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if(fd < 0) goto setup_failed;
    close(fd);
    snprintf(path, sizeof path, "%s/checkpoint", r->directory);
    if(mkdir(path, 0700) < 0) goto setup_failed;
    if(w->restore_ready && run_equal(w->restore_run, key)){
        snprintf(path, sizeof path, "%s/checkpoint/state", r->directory);
        if(write_file(path, &w->restore) != OK) goto setup_failed;
        log_line(&w->log, "WORKER", w->id, "Job %llu: restored checkpoint (%zu bytes)",
                 (unsigned long long)key.job_id, w->restore.len);
    }
    buffer_free(&w->restore);
    w->restore_ready = false;
    if(output_open(&r->output, r->directory) != OK) goto setup_failed;
    r->setup.stage = ST_FORK;
    if(pipe(pipefd) < 0 || fcntl(pipefd[0], F_SETFD, FD_CLOEXEC) < 0) goto setup_failed;
    r->pid = fork();
    if(r->pid < 0){
        r->pid = 0;
        goto setup_failed;
    }
    if(r->pid == 0){
        close(pipefd[0]);
        child_setup_exec(&p, pipefd[1]);
        _exit(127);
    }
    close(pipefd[1]);
    setpgid(r->pid, r->pid); // also done in the child,whichever runs first wins
    // the pipe closes on a successful exec or carries one ChildError record
    ChildError err = {0};
    ssize_t n;
    do{
        n = read(pipefd[0], &err, sizeof err);
    }while(n < 0 && errno == EINTR);
    close(pipefd[0]);
    r->setup = n == (ssize_t)sizeof err ? err : (ChildError){0};
    uint64_t now = 0;
    monotonic_now(&now);
    r->deadline = deadline_after(now, (uint64_t)r->spec.time_seconds * NS_PER_SECOND);
    if(r->setup.stage){
        log_line(&w->log, "WORKER", w->id, "Job %llu setup failed before exec (stage %u, %s)",
                 (unsigned long long)key.job_id, (unsigned)r->setup.stage, strerror(r->setup.saved_errno));
        return EXEC_ERROR; // runs_tick reaps the child and reports
    }
    Message m = {.type = STARTED};
    if(put_run(&m.payload, key) == OK) net_enqueue(&w->io, &m, TX_CONTROL);
    frame_free(&m);
    log_line(&w->log, "WORKER", w->id, "Job %llu ASSIGNED -> RUNNING (PID %ld, directory %s)",
             (unsigned long long)key.job_id, (long)r->pid, r->directory);
    return OK;
setup_failed:
    r->setup.saved_errno = errno;
    r->reaped = true;
    if(pipefd[0] >= 0) close(pipefd[0]);
    if(pipefd[1] >= 0) close(pipefd[1]);
    log_line(&w->log, "WORKER", w->id, "Job %llu setup failed (%s)", (unsigned long long)key.job_id, strerror(errno));
    return IO_ERROR;
}

// kills the whole process group; migrate gets sigterm and a 2 second grace period
void run_stop(Worker *w, Run *r, StopReason reason){
    if(r->reaped) return;
    if(r->intent != STOP_NONE && reason != STOP_CANCEL) return;
    r->intent = reason;
    static const char *const names[] = {"", "", "cancellation", "wall-clock timeout", "cpu timeout",
                                        "memory limit", "preemption", "migration", "session lost", "shutdown",
                                        "resource limit"};
    log_line(&w->log, "WORKER", w->id, "Job %llu stopping: %s", (unsigned long long)r->run.job_id,
             reason >= STOP_NONE && reason <= RESOURCE_LIMIT ? names[reason] : "stop");
    if(r->pid > 0){
        kill(-r->pid, reason == MIGRATE ? SIGTERM : SIGKILL);
        if(reason == MIGRATE){
            uint64_t now = 0;
            monotonic_now(&now);
            r->kill_at = deadline_after(now, 2 * NS_PER_SECOND);
        }
    }
}

// uploads a changed checkpoint file as a checkpoint blob stream
static void send_checkpoint(Worker *w, Run *r, bool force){
    bool changed = false;
    char dir[MAX_PATH_BYTES + 16];
    snprintf(dir, sizeof dir, "%s/checkpoint", r->directory);
    if(checkpoint_read(&r->checkpoint, dir, force, &changed) != OK || !changed) return;
    Sha256 h;
    sha256_init(&h);
    if(r->checkpoint.bytes.len) sha256_update(&h, r->checkpoint.bytes.data, r->checkpoint.bytes.len);
    ArtifactRef ref = {.digest = sha256_finish(&h), .size = r->checkpoint.bytes.len};
    strcpy(ref.safe_basename, "state");
    StreamId stream = ++w->next_stream;
    Message m = {.type = BLOB_BEGIN};
    Err e = put_u64(&m.payload, stream);
    if(e == OK) e = put_u16(&m.payload, BLOB_CHECKPOINT);
    if(e == OK) e = put_run(&m.payload, r->run);
    if(e == OK) e = put_artifact(&m.payload, &ref);
    if(e == OK) e = net_enqueue(&w->io, &m, TX_DATA);
    frame_free(&m);
    for(size_t off = 0; e == OK && off < ref.size; off += TRANSFER_CHUNK_BYTES){
        size_t n = ref.size - off < TRANSFER_CHUNK_BYTES ? ref.size - off : TRANSFER_CHUNK_BYTES;
        m = (Message){.type = BLOB_CHUNK};
        e = put_u64(&m.payload, stream);
        if(e == OK) e = put_u64(&m.payload, off);
        if(e == OK) e = put_bytes(&m.payload, r->checkpoint.bytes.data + off, n);
        if(e == OK) e = net_enqueue(&w->io, &m, TX_DATA);
        frame_free(&m);
    }
    m = (Message){.type = BLOB_END};
    if(e == OK) e = put_u64(&m.payload, stream);
    if(e == OK) e = put_u64(&m.payload, ref.size);
    if(e == OK) e = put_raw(&m.payload, ref.digest.bytes, DIGEST_BYTES);
    if(e == OK) e = net_enqueue(&w->io, &m, TX_DATA);
    frame_free(&m);
    if(e == OK){
        log_line(&w->log, "WORKER", w->id, "Job %llu checkpoint sent (%llu bytes)",
                 (unsigned long long)r->run.job_id, (unsigned long long)ref.size);
    }else{
        r->checkpoint.seen = false; // retry on the next tick
    }
}

// reaps,enforces deadlines,samples telemetry,streams output and reports finished runs
void runs_tick(Worker *w, uint64_t now){
    static uint64_t next_checkpoint;
    bool checkpoint_due = now >= next_checkpoint;
    if(checkpoint_due) next_checkpoint = deadline_after(now, 500 * NS_PER_MS);
    Run *r = w->runs;
    while(r){
        Run *next = r->next;
        if(!r->reaped && r->pid > 0){
            pid_t got = wait4(r->pid, &r->status, WNOHANG, &r->usage);
            if(got == r->pid){
                r->reaped = true;
                // the bomb exited after fork() failed, its children are still in the group
                if(r->intent == STOP_NONE && WIFEXITED(r->status) && WEXITSTATUS(r->status) != 0 &&
                   platform_group_size(r->pid) >= JOB_PROCESS_LIMIT - 1) r->intent = RESOURCE_LIMIT;
                kill(-r->pid, SIGKILL); // nothing the job forked may outlive it
            }else{
                if(now >= r->deadline && r->intent == STOP_NONE) run_stop(w, r, WALL_TIMEOUT);
                if(r->intent == MIGRATE && r->kill_at && now >= r->kill_at){
                    kill(-r->pid, SIGKILL);
                    r->kill_at = 0;
                }
                if(platform_sample(r->pid, &r->telemetry) == OK && r->intent == STOP_NONE &&
                   (r->telemetry.valid_mask & VALID_RSS) &&
                   r->telemetry.rss_bytes > r->spec.resources.ram_bytes){
                    // RLIMIT_AS only makes malloc fail, so also stop when resident memory exceeds -ram
                    run_stop(w, r, MEMORY_LIMIT);
                }
                // a fork bomb: too many processes in the job's group
                if(r->intent == STOP_NONE && platform_group_size(r->pid) >= JOB_PROCESS_LIMIT){
                    run_stop(w, r, RESOURCE_LIMIT);
                }
                if(checkpoint_due) send_checkpoint(w, r, false);
            }
        }
        if(r->output.fd >= 0){
            Err e = output_pump(&r->output, &w->io, r->run, 8);
            if(r->reaped && e == OK){
                if(!r->setup.stage) send_checkpoint(w, r, true);
                send_result(w, r);
                run_free(w, r);
            }
        }else if(r->reaped){
            send_result(w, r);
            run_free(w, r);
        }
        r = next;
    }
}

// kills and reaps every job,used when the scheduler connection is lost
void runs_kill_all(Worker *w){
    while(w->runs){
        Run *r = w->runs;
        if(r->pid > 0 && !r->reaped){
            kill(-r->pid, SIGKILL);
            waitpid(r->pid, NULL, 0);
        }
        run_free(w, r);
    }
}
