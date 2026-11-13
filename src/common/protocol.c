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
Err put_bytes(Buffer *b, const void *p, size_t n)
{
    if (n > UINT32_MAX) {
        return LIMIT_ERROR;
    }
    Err e = put_u32(b, (uint32_t)n);
    
    return e == OK ? put_raw(b, p, n) : e;
}
Err put_string(Buffer *b, const char *s)
{
    return put_bytes(b, s, strlen(s));
}

Err get_raw(Reader *r, void *out, size_t n)
{
    if (r->error != OK) {
        return r->error;
    }
    if (r->pos > r->len || n > r->len - r->pos) {
        return r->error = PROTOCOL_ERROR;
    }
    if (n) {
        memcpy(out, r->data + r->pos, n);
    }
    r->pos += n;
    return OK;
}

uint8_t get_u8(Reader *r)
{
    uint8_t x = 0;
    get_raw(r, &x, 1);
    return x;
}

uint16_t get_u16(Reader *r)
{
    uint8_t p[2] = {0};
    get_raw(r, p, 2);
    return (uint16_t)((uint16_t)p[0] << 8 | p[1]);
}
uint32_t get_u32(Reader *r)
{
    uint8_t p[4] = {0};
    get_raw(r, p, 4);
    uint32_t x = 0;
    for (int i = 0; i < 4; i++) {
        x = (x << 8) | p[i];
    }
    return x;
}
uint64_t get_u64(Reader *r)
{
    uint8_t p[8] = {0};
    get_raw(r, p, 8);
    uint64_t x = 0;
    for (int i = 0; i < 8; i++) {
        x = (x << 8) | p[i];
    }
    return x;
}
Err get_string(Reader *r, char **out, size_t max)
{
    uint32_t n = get_u32(r);
    if (r->error != OK || n > max || n > r->len - r->pos) {
        return r->error = PROTOCOL_ERROR;
    }
    char *s = malloc((size_t)n + 1);
    if (!s) {
        return r->error = IO_ERROR;
    }
    get_raw(r, s, n);
    s[n] = '\0';
    if (memchr(s, 0, n)) {
        free(s);
        return r->error = PROTOCOL_ERROR;
    }
    *out = s;
    return OK;
}

Err get_bytes(Reader *r, Buffer *out, size_t max)
{
    uint32_t n = get_u32(r);
    if (r->error != OK || n > max || n > r->len - r->pos) {
        return r->error = PROTOCOL_ERROR;
    }
    Err e = buffer_append(out, r->data + r->pos, n);
    if (e != OK) {
        return r->error = e;
    }
    r->pos += n;
    return OK;
}
Err reader_done(Reader *r)
{
    return r->error != OK ? r->error : (r->pos == r->len ? OK : PROTOCOL_ERROR);
}
void frame_free(Frame *f)
{
    buffer_free(&f->payload);
    *f = (Frame){0};
}
void decoder_free(FrameDecoder *d)
{
    frame_free(&d->pending);
    *d = (FrameDecoder){0};
}