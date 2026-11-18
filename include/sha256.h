#ifndef CLUSTER_SHA256_H
#define CLUSTER_SHA256_H
#include <stddef.h>
#include <stdint.h>
#include "types.h"
typedef struct {
    uint32_t h[8]; // the current hash state, 8 words of 32 bits each
    uint64_t bytes; // total input bytes added so far
    uint8_t block[64]; // the current block being filled
    size_t used; // number of bytes currently in the block
} Sha256;
void sha256_init(Sha256 *s);
void sha256_update(Sha256 *s, const void *data, size_t n);
Digest sha256_finish(Sha256 *s);
void digest_hex(Digest digest, char out[65]);
Err digest_parse(char *text, Digest *out);
#endif
