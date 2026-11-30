#include "log.h"
#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define LOG_BOUND (8*1024*1024)

// makes stdout nonblocking so a slow terminal does not stop the scheduler
Err log_init(LogContext *l){
    *l = (LogContext){0};
    int flags = fcntl(STDOUT_FILENO, F_GETFL);
    return flags < 0 || fcntl(STDOUT_FILENO, F_SETFL, flags | O_NONBLOCK) < 0 ? IO_ERROR : OK;
}

// formats one timestamped state message and leaves it in the output queue
void log_line(LogContext *l, const char *component, uint64_t worker_id, const char *format, ...){
    char line[1200], stamp[16];
    time_t now = time(NULL);
    struct tm parts;
    localtime_r(&now, &parts);
    strftime(stamp, sizeof stamp, "%H:%M:%S", &parts);
    int prefix = worker_id ?
        snprintf(line, sizeof line, "[%s] [%s %llu] ", stamp, component, (unsigned long long)worker_id) :
        snprintf(line, sizeof line, "[%s] [%s] ", stamp, component);
    if(prefix < 0 || prefix >= (int)sizeof line - 1) return;
    va_list args;
    va_start(args, format);
    int n = vsnprintf(line + prefix, sizeof line - (size_t)prefix - 1, format, args);
    va_end(args);
    if(n < 0) return;
    size_t length = strlen(line);
    line[length++] = '\n';
    if(length > LOG_BOUND - l->pending.len || buffer_append(&l->pending, line, length) != OK){
        static const char failure[] = "fatal: logging queue exhausted\n";
        (void)write(STDERR_FILENO, failure, sizeof failure - 1);
        _exit(2);
    }
}

// writes queued log bytes without waiting for stdout to become writable
Err log_pump(LogContext *l){
    if(!l->pending.len) return OK;
    ssize_t n = write(STDOUT_FILENO, l->pending.data, l->pending.len);
    if(n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) return OK;
    if(n <= 0) return IO_ERROR;
    memmove(l->pending.data, l->pending.data + n, l->pending.len - (size_t)n);
    l->pending.len -= (size_t)n;
    return OK;
}

// keeps unsent logs on would block,the caller retries after stdout becomes writable
Err log_close(LogContext *l){
    Err e = log_pump(l);
    if(e != OK) return e;
    if(l->pending.len) return WOULD_BLOCK;
    buffer_free(&l->pending);
    return OK;
}
