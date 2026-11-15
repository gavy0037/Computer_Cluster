#ifndef CLUSTER_TYPES_H
#define CLUSTER_TYPES_H
#include <stdint.h>
#include <sys/types.h>
#include "constant.h"
#include "errors.h"

typedef struct{
    uint8_t bytes[16]; // stores a random sequence, to see how is it used, see where is it used to understand what it acutllly meanst
} Token;

typedef struct {
    uint8_t *data;
    size_t len, cap;
} Buffer;
typedef struct {
    uint64_t *data;
    size_t len, cap;
} IdVector;

typedef struct{
    char *binary; //  the exectuabele's file name that i have to run
} SubmitRequest;

Err buffer_append(Buffer *b, const void *bytes, size_t length);
void buffer_free(Buffer *b);
Err ids_push(IdVector *v, uint64_t id);
void ids_free(IdVector *v);
void submit_request_free(SubmitRequest *request);

#endif