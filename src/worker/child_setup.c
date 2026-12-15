#include "internal.h"
#include <errno.h>
#include <dirent.h>
#include <fcntl.h>
#include <limits.h>
#include <grp.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <unistd.h>

// closes inherited worker descriptors but keeps the pipe used to report setup errors
void worker_close_fds_except(int keep){
    DIR *directory = opendir("/proc/self/fd");
    if(directory){
        for(struct dirent *p = readdir(directory); p; p = readdir(directory)){
            char *end;
            long fd = strtol(p->d_name, &end, 10);
            if(*p->d_name && !*end && fd >= 3 && fd <= INT_MAX && fd != keep && fd != dirfd(directory)){
                close((int)fd);
            }
        }
        closedir(directory);
    }else{
        long limit = sysconf(_SC_OPEN_MAX);
        if(limit < 0) limit = 1024;
        for(long fd = 3; fd < limit && fd <= INT_MAX; fd++){
            if(fd != keep) close((int)fd);
        }
    }
}

// writes one small error record to the pipe and exits without running the job
static void setup_failure(int fd, ErrorStage stage){
    ChildError error = {.stage = (uint16_t)stage, .saved_errno = errno};
    ssize_t n;
    do{
        n = write(fd, &error, sizeof error);
    }while(n < 0 && errno == EINTR);
    _exit(127);
}

// copies the cached executable into the job directory using a fixed size buffer
static Err copy_program(const char *source){
    int in = open(source, O_RDONLY | O_NONBLOCK | O_NOFOLLOW | O_CLOEXEC);
    if(in < 0) return IO_ERROR;
    struct stat st;
    int out = -1;
    Err error = IO_ERROR;
    if(fstat(in, &st) < 0) goto done;
    if(!S_ISREG(st.st_mode)){
        errno = EINVAL;
        goto done;
    }
    out = open("program", O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0555);
    if(out < 0) goto done;
    uint8_t bytes[TRANSFER_CHUNK_BYTES];
    while(1){
        ssize_t n = read(in, bytes, sizeof bytes);
        if(n < 0 && errno == EINTR) continue;
        if(n < 0) goto done;
        if(!n) break;
        size_t sent = 0;
        while(sent < (size_t)n){
            ssize_t written = write(out, bytes + sent, (size_t)n - sent);
            if(written < 0 && errno == EINTR) continue;
            if(written <= 0) goto done;
            sent += (size_t)written;
        }
    }
    error = OK;
done:;
    int saved = errno;
    if(out >= 0 && close(out) < 0 && error == OK){
        error = IO_ERROR;
        saved = errno;
    }
    close(in);
    errno = saved;
    return error;
}

// sets a job limit without exceeding the hard limit inherited from the worker
static void apply_limit(int fd, int resource, rlim_t soft, rlim_t hard, ErrorStage stage){
    struct rlimit inherited;
    if(getrlimit(resource, &inherited) < 0) setup_failure(fd, stage);
    if(inherited.rlim_max != RLIM_INFINITY && hard > inherited.rlim_max) hard = inherited.rlim_max;
    struct rlimit limit = {soft > hard ? hard : soft, hard};
    if(setrlimit(resource, &limit) < 0) setup_failure(fd, stage);
}

// prepares the forked child and executes its program,error_fd reports failures to the worker
Err child_setup_exec(const RunPreparation *p, int error_fd){
    worker_close_fds_except(error_fd);
    if(fcntl(error_fd, F_SETFD, FD_CLOEXEC) < 0) setup_failure(error_fd, ST_STDIO);
    if(setpgid(0, 0) < 0) setup_failure(error_fd, ST_FORK);
    char checkpoint[MAX_PATH_BYTES];
    if(snprintf(checkpoint, sizeof checkpoint, "%s/checkpoint", p->directory) >= (int)sizeof checkpoint){
        errno = ENAMETOOLONG;
        setup_failure(error_fd, ST_DIRECTORY);
    }
    if(chdir(p->directory) < 0) setup_failure(error_fd, ST_DIRECTORY);
    if(p->spec.mode == MODE_FILE && copy_program(p->cache_source) != OK){
        setup_failure(error_fd, ST_DIRECTORY);
    }
    if(geteuid() == 0){
        const char *paths[] = {".", "output.log", "checkpoint", "checkpoint/state", "program"};
        size_t count = p->spec.mode == MODE_FILE ? 5 : 4;
        for(size_t i = 0; i < count; i++){
            if(chown(paths[i], p->nobody_uid, p->nobody_gid) < 0 && !(i == 3 && errno == ENOENT)){
                setup_failure(error_fd, ST_PRIVILEGE);
            }
        }
        if(setgroups(0, NULL) < 0 || setgid(p->nobody_gid) < 0 || setuid(p->nobody_uid) < 0){
            setup_failure(error_fd, ST_PRIVILEGE);
        }
    }
    apply_limit(error_fd, RLIMIT_CPU, p->spec.time_seconds, (rlim_t)p->spec.time_seconds + 1, ST_CPU_LIMIT);
    // RLIMIT_AS only makes malloc fail,so give it headroom and let the rss check in runs_tick stop the job at -ram
    rlim_t memory = (rlim_t)(p->spec.resources.ram_bytes + MEMORY_HEADROOM);
    if(p->spec.resources.ram_bytes > UINT64_MAX - MEMORY_HEADROOM ||
       (uint64_t)memory != p->spec.resources.ram_bytes + MEMORY_HEADROOM){
        errno = EOVERFLOW;
        setup_failure(error_fd, ST_MEMORY_LIMIT);
    }
    apply_limit(error_fd, RLIMIT_AS, memory, memory, ST_MEMORY_LIMIT);
    // RLIMIT_NPROC counts every process of the real user: without sudo the developer's own
    // processes share it,so the guard is 64 on top of what the system already runs
    rlim_t nproc = JOB_PROCESS_LIMIT;
    if(p->worker_uid != 0){
        FILE *f = fopen("/proc/loadavg", "r");
        unsigned long running = 0, total = 0;
        if(f && fscanf(f, "%*s %*s %*s %lu/%lu", &running, &total) == 2) nproc += total;
        if(f) fclose(f);
    }
    apply_limit(error_fd, RLIMIT_NPROC, nproc, nproc, ST_NPROC_LIMIT);
    int in = open("/dev/null", O_RDONLY | O_CLOEXEC);
    int out = open("output.log", O_WRONLY | O_APPEND | O_NOFOLLOW | O_CLOEXEC);
    if(in < 0 || out < 0 || dup2(in, STDIN_FILENO) < 0 || dup2(out, STDOUT_FILENO) < 0 ||
       dup2(out, STDERR_FILENO) < 0){
        setup_failure(error_fd, ST_STDIO);
    }
    if(in > STDERR_FILENO) close(in);
    if(out > STDERR_FILENO) close(out);
    if(setenv("CLUSTER_CHECKPOINT_DIR", checkpoint, 1) < 0) setup_failure(error_fd, ST_ENVIRONMENT);
    sigset_t empty;
    sigemptyset(&empty);
    if(sigprocmask(SIG_SETMASK, &empty, NULL) < 0) setup_failure(error_fd, ST_SESSION);
    int signals[] = {SIGINT, SIGTERM, SIGPIPE, SIGCHLD, SIGXCPU, SIGQUIT};
    for(size_t i = 0; i < sizeof signals / sizeof signals[0]; i++){
        signal(signals[i], SIG_DFL);
    }
    if(prctl(PR_SET_PDEATHSIG, SIGKILL) < 0) setup_failure(error_fd, ST_SESSION);
    if(getppid() != p->parent_pid){
        errno = ECHILD;
        setup_failure(error_fd, ST_SESSION);
    }
    char *argv[] = {p->spec.mode == MODE_FILE ? "./program" : p->spec.original_command, NULL};
    execvp(argv[0], argv);
    setup_failure(error_fd, ST_EXEC);
    return EXEC_ERROR;
}
