#include "log.h"
#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define LOG_BOUND (8*1024*1024)


Err log_init(LogContext *l){
    *l = (LogContext){0};
    int flags = fcntl(STDOUT_FILENO, F_GETFL);
    return flags < 0 || fcntl(STDOUT_FILENO, F_SETFL, flags | O_NONBLOCK) < 0
        ? IO_ERROR : OK;
}

void log_line(LogContext *l, const char *component, uint64_t worker_id, const char *format, ...){
    char message[1024], line[1200], stamp[16], tag[64]; // line size greater than message to reserve space for time stamp and other things
    va_list args;
    va_start(args, format);
    vsnprintf(message, sizeof(message), format, args);
    va_end(args);
    time_t now = time(NULL);
    struct tm parts;
    localtime_r(&now, &parts);
    strftime(stamp, sizeof(stamp), "%H:%M:%S", &parts);
    if(worker_id){
        snprintf(tag, sizeof(tag), "%s %llu", component, (unsigned long long)worker_id);
    }else{
        snprintf(tag, sizeof tag, "%s", component);
    }
    int n = snprintf(line, sizeof line, "[%s] [%s] %s\n", stamp, tag, message);
    if(n < 0){
        return;
    }
    size_t used = (size_t)n;
    if(used >= sizeof line){
        used = sizeof line - 1;
    }
    if(used > LOG_BOUND - l->pending.len || buffer_append(&l->pending, line, used) != OK){
        static const char failure[] = "fatal: logging queue exhausted\n";
        (void)write(STDERR_FILENO, failure, sizeof failure - 1);
        _exit(2);
    }
}
Err log_pump(LogContext *l){
    if(!l->pending.len){
        return OK;
    }
    ssize_t n = write(STDOUT_FILENO, l->pending.data, l->pending.len);
    if(n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)){
        return OK;
    }
    if(n <= 0){
        return IO_ERROR;
    }
    memmove(l->pending.data, l->pending.data + n, l->pending.len - (size_t)n);
    l->pending.len -= (size_t)n;
    return OK;
}
void log_close(LogContext *l){
    while(l->pending.len){
        if(log_pump(l) != OK || !l->pending.len){
            break;
        }
        struct timespec pause = {.tv_nsec = 1000000};
        nanosleep(&pause, NULL);
    }
    buffer_free(&l->pending);
}
