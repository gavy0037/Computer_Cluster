#ifndef CLUSTER_ERRORS_H
#define CLUSTER_ERRORS_H
#include <stdint.h>

typedef enum {
    OK = 0,// the operation succeeded
    OK_ALREADY,// the requested result was already achieved
    PENDING,// the operation is still in progress
    INVALID_ARGUMENT,// an argument has an invalid value
    INVALID_USERNAME,// the username does not meet the required format
    NOT_FOUND,// the requested item could not be found
    BAD_STATE,// the operation is not allowed in the current state
    ALREADY_TERMINAL,// the job has already reached a final state
    QUEUE_FULL,// the job queue cannot accept another item
    BUSY,// a resource is temporarily unavailable
    FILE_CHANGED,// a file changed while it was being read
    IO_ERROR,// an input, output, or related system operation failed
    EXEC_ERROR,// starting the requested program failed
    LIMIT_ERROR,// a size, count, or resource limit was exceeded
    PROTOCOL_ERROR,// a message is invalid or violates the protocol
    VERSION_MISMATCH,// the received protocol version is unsupported
    STALE_RUN,// the message refers to an outdated job run
    WOULD_BLOCK,// the operation cannot make progress without waiting
    DISCONNECTED,// the connection was closed or lost
    CANCELLED_TEMPLATE,// the recurring-job template was already cancelled
    DIRECTORY_BUSY,// the job's working directory is in use
} Err;


#endif
