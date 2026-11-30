#include "internal.h"
#include <errno.h>
#include <dirent.h>
#include <fcntl.h>
#include <limits.h>
#include <grp.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif

void worker_close_fds_except(int keep)
{
#ifdef __linux__
    const char *path = "/proc/self/fd";
#else
    const char *path = "/dev/fd";
#endif
    DIR *d = opendir(path);
    if (d) {
        int list_fd = dirfd(d);
        for (struct dirent *p = readdir(d); p; p = readdir(d)) {
            char *end;
            long n = strtol(p->d_name, &end, 10);
            if (!*p->d_name || *end || n < 3 || n > INT_MAX) {
                continue;
            }
            if (n != keep && n != list_fd) {
                close((int)n);
            }
        }
        closedir(d);
        return;
    }
    long limit = sysconf(_SC_OPEN_MAX);
    if (limit < 0) {
        limit = 1024;
    }
    for (long fd = 3; fd < limit && fd <= INT_MAX; fd++) {
        if (fd != keep) {
            close((int)fd);
        }
    }
}

static Err setup_failure(int fd, ErrorStage stage)
{
    ChildError x = {0};
    x.stage = (uint16_t)stage;
    x.saved_errno = errno;
    const uint8_t *p = (const uint8_t *)&x;
    size_t left = sizeof x;
    while (left) {
        ssize_t n = write(fd, p, left);
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n <= 0) {
            break;
        }
        p += n;
        left -= (size_t)n;
    }
    _exit(127);
}

static Err copy_program(const char *source, const char *destination)
{
    int in = open(source, O_RDONLY | O_NONBLOCK | O_NOFOLLOW | O_CLOEXEC);
    if (in < 0) {
        return IO_ERROR;
    }
    struct stat st;
    if (fstat(in, &st) < 0 || !S_ISREG(st.st_mode)) {
        close(in);
        return IO_ERROR;
    }
    int out = open(destination, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0555);
    if (out < 0) {
        close(in);
        return IO_ERROR;
    }
    uint8_t bytes[TRANSFER_CHUNK_BYTES];
    Err e = OK;
    while(1){
        ssize_t n = read(in, bytes, sizeof bytes);
        if (n < 0 && errno == EINTR) {
            continue;
        }

        if (n < 0) {
            e = IO_ERROR;
            break;
        }
        if (!n) {
            break;
        }
        size_t sent = 0;
        while (sent < (size_t)n) {
            ssize_t k = write(out, bytes + sent, (size_t)n - sent);
            if (k < 0 && errno == EINTR) {
                continue;
            }
            if (k <= 0) {
                e = IO_ERROR;
                break;
            }
            sent += (size_t)k;
        }
        if (e != OK) {
            break;
        }
    }
    int saved = errno;
    if (close(out) < 0) {
        e = IO_ERROR;
    }
    close(in);
    errno = saved;
    return e;
}

Err child_setup_exec(const RunPreparation *p, int error_fd)
{
    worker_close_fds_except(error_fd);
    if (setpgid(0, 0) < 0) {
        setup_failure(error_fd, ST_FORK);
    }
    char executable[MAX_PATH_BYTES], output[MAX_PATH_BYTES], checkpoint[MAX_PATH_BYTES];
    if (snprintf(executable, sizeof executable, "%s/program", p->directory) >=
            (int)sizeof executable ||
        snprintf(output, sizeof output, "%s/output.log", p->directory) >= (int)sizeof output ||
        snprintf(checkpoint, sizeof checkpoint, "%s/checkpoint", p->directory) >=
            (int)sizeof checkpoint) {
        errno = ENAMETOOLONG;
        setup_failure(error_fd, ST_DIRECTORY);
    }

    if (chdir(p->directory) < 0) {
        setup_failure(error_fd, ST_DIRECTORY);
    }
    if (p->spec.mode == MODE_FILE && copy_program(p->cache_source, executable) != OK) {
        setup_failure(error_fd, ST_DIRECTORY);
    }
    if (geteuid() == 0) {
        if (chown(p->directory, p->nobody_uid, p->nobody_gid) < 0 ||
            chown(output, p->nobody_uid, p->nobody_gid) < 0 ||
            chown(checkpoint, p->nobody_uid, p->nobody_gid) < 0) {
            setup_failure(error_fd, ST_PRIVILEGE);
        }
        if (p->spec.mode == MODE_FILE && chown(executable, p->nobody_uid, p->nobody_gid) < 0) {
            setup_failure(error_fd, ST_PRIVILEGE);
        }
        char marker[MAX_PATH_BYTES];
        if (snprintf(marker, sizeof marker, "%s/.osn_marker", p->directory) >= (int)sizeof marker) {
            errno = ENAMETOOLONG;
            setup_failure(error_fd, ST_DIRECTORY);
        }
        if (chown(marker, p->nobody_uid, p->nobody_gid) < 0) {
            setup_failure(error_fd, ST_PRIVILEGE);
        }
        char state[MAX_PATH_BYTES];
        if (snprintf(state, sizeof state, "%s/state", checkpoint) >= (int)sizeof state) {
            errno = ENAMETOOLONG;
            setup_failure(error_fd, ST_DIRECTORY);
        }
        if (chown(state, p->nobody_uid, p->nobody_gid) < 0 && errno != ENOENT) {
            setup_failure(error_fd, ST_PRIVILEGE);
        }
        
        if (setgroups(0, NULL) < 0 || setgid(p->nobody_gid) < 0 || setuid(p->nobody_uid) < 0) {
            setup_failure(error_fd, ST_PRIVILEGE);
        }
        if (geteuid() != p->nobody_uid) {
            errno = EPERM;
            setup_failure(error_fd, ST_PRIVILEGE);
        }
    }

    struct rlimit cpu = {p->spec.time_seconds, (rlim_t)p->spec.time_seconds + 1};
    if (setrlimit(RLIMIT_CPU, &cpu) < 0) {
        setup_failure(error_fd, ST_CPU_LIMIT);
    }
    struct rlimit memory = {(rlim_t)p->spec.resources.ram_bytes,
                            (rlim_t)p->spec.resources.ram_bytes};
    if ((uint64_t)memory.rlim_cur != p->spec.resources.ram_bytes ||
        setrlimit(RLIMIT_AS, &memory) < 0) {
        setup_failure(error_fd, ST_MEMORY_LIMIT);
    }
    struct rlimit inherited;
    if (getrlimit(RLIMIT_NPROC, &inherited) < 0) {
        setup_failure(error_fd, ST_NPROC_LIMIT);
    }
    rlim_t n = JOB_PROCESS_LIMIT;
    if (inherited.rlim_max != RLIM_INFINITY && n > inherited.rlim_max) {
        n = inherited.rlim_max;
    }
    struct rlimit processes = {n, n};
    if (setrlimit(RLIMIT_NPROC, &processes) < 0) {
        setup_failure(error_fd, ST_NPROC_LIMIT);
    }

    int out = open(output, O_WRONLY | O_APPEND | O_NOFOLLOW | O_CLOEXEC);
    int in = open("/dev/null", O_RDONLY | O_CLOEXEC);
    if (out < 0 || in < 0 || dup2(in, STDIN_FILENO) < 0 || dup2(out, STDOUT_FILENO) < 0 ||
        dup2(out, STDERR_FILENO) < 0) {
        setup_failure(error_fd, ST_STDIO);
    }
    if (setenv("OSN_CHECKPOINT_DIR", checkpoint, 1) < 0) {
        setup_failure(error_fd, ST_ENVIRONMENT);
    }
    sigset_t empty;
    sigemptyset(&empty);
    sigprocmask(SIG_SETMASK, &empty, NULL);
    int signals[] = {SIGINT, SIGTERM, SIGPIPE, SIGCHLD, SIGXCPU, SIGQUIT};
    for (size_t i = 0; i < sizeof signals / sizeof signals[0]; i++) {
        signal(signals[i], SIG_DFL);
    }
#if defined(__linux__) && !defined(PORTABLE_PARENT_WATCH)
    if (prctl(PR_SET_PDEATHSIG, SIGKILL) < 0 || getppid() != p->parent_pid) {
        setup_failure(error_fd, ST_SESSION);
    }
#endif
    char *argv[2];
    argv[0] = p->spec.mode == MODE_FILE ? executable : p->spec.original_command;
    argv[1] = NULL;
    execvp(argv[0], argv);
    setup_failure(error_fd, ST_EXEC);
    return EXEC_ERROR;
}
