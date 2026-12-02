#include "internal.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

// reads <directory>/state when its stat() timestamps or size changed (force is kept for the existing signature)
Err checkpoint_read(CheckpointReader *c, const char *directory, bool force, bool *changed){
    *changed = false;
    char path[MAX_PATH_BYTES + 8];
    if(snprintf(path, sizeof path, "%s/state", directory) >= (int)sizeof path) return LIMIT_ERROR;
    struct stat st;
    if(lstat(path, &st) < 0 || !S_ISREG(st.st_mode)) return OK;
    if(st.st_size < 0 || (uint64_t)st.st_size > CHECKPOINT_LIMIT) return LIMIT_ERROR;
    (void)force; // the final check after exit also sends only a state that is new
    if(c->seen && st.st_size == c->size && st.st_mtim.tv_sec == c->mtime.tv_sec &&
       st.st_mtim.tv_nsec == c->mtime.tv_nsec){
        return OK;
    }
    int fd = open(path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if(fd < 0) return IO_ERROR;
    Buffer bytes = {0};
    uint8_t chunk[TRANSFER_CHUNK_BYTES];
    Err e = OK;
    while(e == OK){
        ssize_t n = read(fd, chunk, sizeof chunk);
        if(n < 0 && errno == EINTR) continue;
        if(n < 0) e = IO_ERROR;
        if(n <= 0) break;
        if(bytes.len + (size_t)n > CHECKPOINT_LIMIT) e = LIMIT_ERROR;
        else e = buffer_append(&bytes, chunk, (size_t)n);
    }
    close(fd);
    if(e != OK){
        buffer_free(&bytes);
        return e;
    }
    buffer_free(&c->bytes);
    c->bytes = bytes;
    c->seen = true;
    c->size = st.st_size;
    c->mtime = st.st_mtim;
    *changed = true;
    return OK;
}

void checkpoint_reader_close(CheckpointReader *c){
    buffer_free(&c->bytes);
    *c = (CheckpointReader){0};
}
