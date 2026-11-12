#ifndef CLUSTER_TYPES_H
#define CLUSTER_TYPES_H
#include <stdint.h>
#include <sys/types.h>
#include "constant.h"
#include "errors.h"

typedef struct {
    uint8_t *data;
    size_t len, cap;
} Buffer;
typedef struct {
    uint64_t *data;
    size_t len, cap;
} IdVector;


Err buffer_append(Buffer *b, const void *bytes, size_t length);
void buffer_free(Buffer *b);
Err ids_push(IdVector *v, uint64_t id);
void ids_free(IdVector *v);

#endif