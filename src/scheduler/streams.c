#include "internal.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

Err output_append(Scheduler *s, RunKey run, uint64_t offset, const uint8_t *bytes, size_t n)
{
    Job *j = job_find(s, run.job_id);
    if (!j || !j->reservation || !run_equal(j->run, run)) {
        return STALE_RUN;
    }
    if (j->have_data_end || offset != j->received_run_output) {
        return PROTOCOL_ERROR;
    }
    if (n > UINT64_MAX - j->received_run_output || n > UINT64_MAX - j->output.end) {
        return LIMIT_ERROR;
    }
    OutputTail *t = &j->output;
    if (!t->bytes) {
        t->bytes = malloc(OUTPUT_TAIL_BYTES);
        if (!t->bytes) {
            return IO_ERROR;
        }
    }
    for (size_t i = 0; i < n; i++) {
        size_t at = (t->start + t->length) % OUTPUT_TAIL_BYTES;
        if (t->length == OUTPUT_TAIL_BYTES) {
            t->start = (t->start + 1) % OUTPUT_TAIL_BYTES;
            t->begin++;
        } else {
            t->length++;
        }
        t->bytes[at] = bytes[i];
        t->end++;
    }
    j->received_run_output += n;
    return OK;
}

Err checkpoint_accept(
    Scheduler *s, RunKey run, uint64_t seq, const uint8_t *bytes, size_t n, uint64_t now)
{
    (void)s;
    (void)run;
    (void)seq;
    (void)bytes;
    (void)n;
    (void)now;
    return BAD_STATE;
}

