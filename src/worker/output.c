#include "internal.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <unistd.h>

// opens the job's output file,the worker owns a separate read offset
Err output_open(OutputReader *r, const char *directory){
    *r = (OutputReader){.fd = -1};
    char path[MAX_PATH_BYTES];
    if(snprintf(path, sizeof path, "%s/output.log", directory) >= (int)sizeof path) return LIMIT_ERROR;
    int fd = open(path, O_RDONLY | O_NONBLOCK | O_NOFOLLOW | O_CLOEXEC);
    if(fd < 0) return IO_ERROR;
    struct stat st;
    if(fstat(fd, &st) < 0 || !S_ISREG(st.st_mode)){
        close(fd);
        return IO_ERROR;
    }
    r->fd = fd;
    return OK;
}

// queues up to max_chunks,ok means current eof and would block means try again later
Err output_pump(OutputReader *r, Connection *connection, RunKey run, size_t max_chunks){
    if(!max_chunks) return INVALID_ARGUMENT;
    while(max_chunks--){
        off_t offset = (off_t)r->offset;
        if(offset < 0 || (uint64_t)offset != r->offset) return LIMIT_ERROR;
        uint8_t bytes[TRANSFER_CHUNK_BYTES];
        ssize_t n = pread(r->fd, bytes, sizeof bytes, offset);
        if(n < 0 && errno == EINTR){
            max_chunks++;
            continue;
        }
        if(n < 0) return IO_ERROR;
        if(!n) return OK;
        if((uint64_t)n > UINT64_MAX - r->offset) return LIMIT_ERROR;
        Message m = {.type = OUTPUT};
        Err e = put_run(&m.payload, run);
        if(e == OK) e = put_u64(&m.payload, r->offset);
        if(e == OK) e = put_bytes(&m.payload, bytes, (size_t)n);
        if(e == OK) e = net_enqueue(connection, &m, TX_DATA);
        frame_free(&m);
        if(e != OK) return e;
        r->offset += (uint64_t)n;
    }
    return WOULD_BLOCK;
}

// closes the output reader after the final bytes have been queued
void output_close(OutputReader *r){
    if(r->fd >= 0) close(r->fd);
    *r = (OutputReader){.fd = -1};
}
