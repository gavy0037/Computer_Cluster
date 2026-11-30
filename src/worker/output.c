#include "internal.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <unistd.h>
#include <string.h>


Err output_open(OutputReader *r, const char *directory)
{
    char path[MAX_PATH_BYTES];
    if (snprintf(path, sizeof path, "%s/output.log", directory) >= (int)sizeof path) {
        return LIMIT_ERROR;
    }
    int fd = open(path, O_RDONLY | O_NONBLOCK | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) {
        return IO_ERROR;
    }
    struct stat st;
    if (fstat(fd, &st) < 0 || !S_ISREG(st.st_mode)) {
        close(fd);
        return IO_ERROR;
    }
    memset(r, 0, sizeof *r);
    r->fd = fd;
    return OK;
}
