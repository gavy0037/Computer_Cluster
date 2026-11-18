#ifndef CLUSTER_LOG_H
#define CLUSTER_LOG_H
#include "types.h"
#include <pthread.h>

typedef struct {
    Buffer pending; // the buffer from which the logger reads and the scheduler/worker writes
    pthread_mutex_t lock;
    pthread_cond_t ready;
    pthread_t thread;
    bool threaded, stop, failed; // stop is for the log thread to know when the scheduler is shutting down so that it can exit as well
} LogContext;

Err log_init(LogContext *l, bool threaded);
void log_line(LogContext *l, const char *component, uint64_t worker_id, const char *format, ...);
Err log_pump(LogContext *l);
void log_close(LogContext *l);

#endif
