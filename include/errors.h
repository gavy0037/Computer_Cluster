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

typedef enum { // basically, where did this error occured
    ST_NONE = 0,
    ST_SOURCE_OPEN, // when opening a soruce file
    ST_SNAPSHOT_READ, // when reading some data like reading a file
    ST_SNAPSHOT_WRITE, // when writting a file
    ST_CACHE_OPEN, // when a file was in worker and in it's cache
    ST_TRANSFER, // during data transfer
    ST_DIRECTORY, // when error occurs with directories
    ST_CPU_LIMIT, // setting up the child's cpu limit
    ST_MEMORY_LIMIT, // when setting mem limit
    ST_NPROC_LIMIT, // when setting the number of processes limit
    ST_STDIO, // when reading/writting io
    ST_EXEC, // when calling exec if exec fails
    ST_FORK, // when forking the child fails
    ST_CHECKPOINT, // when data is being stored or job is running and there occurs an error
    ST_LEASE, // 
    ST_CLEANUP, // when cleanup the resources after rurnning the job
    ST_PROTOCOL,// when encoding, decoding network messages
    ST_SESSION, // when we are doing some communication session between machines
    ST_LOGGING, // related to logging
    ST_PRIVILEGE,
    ST_ENVIRONMENT,
} ErrorStage;


typedef struct {
    Err code;
    ErrorStage stage;
    int os_errno;
    char text[256];
} ErrorDetail; // THis is going to be all the all knowing struct which is going to contain all the infromation when an error occurs

#endif
