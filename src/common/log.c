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


static Err write_all(int fd, const uint8_t *p, size_t n){
    while(n){
        ssize_t k = write(fd, p, n);
        if(k < 0 && errno == EINTR){
            continue;
        }
        if(k <= 0){
            return IO_ERROR;
        }
        p += (size_t)k;
        n -= (size_t)k;
    }
    return OK;
}

static void *log_writer(void *argument){
    LogContext *l = argument;
    while(1){
        pthread_mutex_lock(&l->lock);
        while(!l->pending.len && !l->stop){
            pthread_cond_wait(&l->ready, &l->lock);
        }
        Buffer batch = l->pending;
        l->pending = (Buffer){0};
        bool done = l->stop;
        pthread_mutex_unlock(&l->lock);
        if(batch.len && write_all(STDOUT_FILENO, batch.data, batch.len) != OK){
            _exit(2);
        }
        buffer_free(&batch);
        if(done){
            break;
        }
    }
    return NULL;
}
Err log_init(LogContext *l, bool threaded){
    *l = (LogContext){.threaded = threaded};
    if(pthread_mutex_init(&l->lock, NULL) != 0){
        return IO_ERROR;
    }
    if(pthread_cond_init(&l->ready, NULL) != 0){
        pthread_mutex_destroy(&l->lock);
        return IO_ERROR;
    }
    if(threaded && pthread_create(&l->thread, NULL, log_writer, l) != 0){
        pthread_cond_destroy(&l->ready);
        pthread_mutex_destroy(&l->lock);
        return IO_ERROR;
    }
    if(!threaded){
        int flags = fcntl(STDOUT_FILENO, F_GETFL);
        if(flags < 0 || fcntl(STDOUT_FILENO, F_SETFL, flags | O_NONBLOCK) < 0){
            return IO_ERROR;
        }
    }
    return OK;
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
    pthread_mutex_lock(&l->lock);
    if(used > LOG_BOUND - l->pending.len || buffer_append(&l->pending, line, used) != OK){
        pthread_mutex_unlock(&l->lock);
        static const char failure[] = "fatal: logging queue exhausted\n";
        (void)write(STDERR_FILENO, failure, sizeof failure - 1);
        _exit(2);
    }
    pthread_cond_signal(&l->ready);
    pthread_mutex_unlock(&l->lock);
}
Err log_pump(LogContext *l){
    if(l->threaded){
        return OK;
    }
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
    if(l->threaded){
        pthread_mutex_lock(&l->lock);
        l->stop = true;
        pthread_cond_signal(&l->ready);
        pthread_mutex_unlock(&l->lock);
        pthread_join(l->thread, NULL);
    } else{
        while(l->pending.len){
            if(log_pump(l) != OK){
                break;
            }
            if(l->pending.len){
                struct timespec pause = {.tv_nsec = 1000000};
                nanosleep(&pause, NULL);
            }
        }
    }
    buffer_free(&l->pending);
    pthread_cond_destroy(&l->ready);
    pthread_mutex_destroy(&l->lock);
}
