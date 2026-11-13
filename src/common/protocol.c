#include "../../include/protocol.h"
#include <stdlib.h>
#include <string.h>
#include <limits.h>
#include "protocol.h"

Err buffer_append(Buffer *b, const void *p, size_t n){
    if (n > SIZE_MAX - b->len) {
        return LIMIT_ERROR;
    }
    size_t need = b->len + n;
    if(need > b->cap){
        size_t cap = b->cap ? b->cap : 64;
        while (cap < need) {
            if (cap > SIZE_MAX/2) {
                cap = need;
                break;
            }
            cap *= 2;
        }
        void *next = realloc(b->data, cap);
        if(!next){
            return IO_ERROR;
        }
        b->data = next;
        b->cap = cap;
    }
    if(n){
        memcpy(b->data + b->len, p, n);
    }
    b->len = need;
    return OK;
}

void buffer_free(Buffer *b){
    free(b->data);
    *b = (Buffer){0};
}

Err ids_push(IdVector *v, uint64_t x){
    if (v->len == v->cap){
        int new_size = SIZE_MAX/2;
        if (v->cap > new_size/sizeof(uint64_t)){
            return LIMIT_ERROR;
        }
        size_t cap = v->cap ? v->cap * 2 : 8;
        void *p = realloc(v->data, cap * sizeof(uint64_t));
        if(!p){
            return IO_ERROR;
        }
        v->data = p;
        v->cap = cap;
    }
    v->data[v->len++] = x;
    return OK;
}

void ids_free(IdVector *v){
    free(v->data);
    *v = (IdVector){0};
}

Err put_u8(Buffer *b, uint8_t x){
    return buffer_append(b, &x, 1);
}
Err put_u16(Buffer *b, uint16_t x){
    uint8_t p[2] = {(uint8_t)(x >> 8), (uint8_t)x};
    return buffer_append(b, p, 2);
}
Err put_u32(Buffer *b, uint32_t x){
    uint8_t p[4];
    for (unsigned i = 0; i < 4; i++) {
        p[3 - i] = (uint8_t)(x >> (8 * i));
    }
    return buffer_append(b, p, 4);
}
Err put_u64(Buffer *b, uint64_t x){
    uint8_t p[8];
    for (unsigned i = 0; i < 8; i++) {
        p[7 - i] = (uint8_t)(x >> (8 * i));
    }
    return buffer_append(b, p, 8);
}
Err put_raw(Buffer *b, const void *p, size_t n){
    return buffer_append(b, p, n);
}