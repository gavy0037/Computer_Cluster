#include "internal.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

Err checkpoint_read(CheckpointReader *c, const char *directory, bool force, bool *changed)
{
    (void)c;
    (void)directory;
    (void)force;
    *changed = false;
    return OK;
}
void checkpoint_reader_close(CheckpointReader *c)
{
    buffer_free(&c->bytes);
    *c = (CheckpointReader){0};
}
