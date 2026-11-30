#ifndef CLUSTER_LOG_H
#define CLUSTER_LOG_H
#include "types.h"

typedef struct {
    Buffer pending;
} LogContext;

Err log_init(LogContext *l);
void log_line(LogContext *l, const char *component, uint64_t worker_id, const char *format, ...);
Err log_pump(LogContext *l);
// retry on would block while stdout drains,then the queue can be freed
Err log_close(LogContext *l);

#endif
