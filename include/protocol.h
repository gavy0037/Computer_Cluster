#ifndef CLUSTER_PROTOCOL_H
#define CLUSTER_PROTOCOL_H
#include "types.h"

typedef struct { // this is for sending the message, it's a message frame
    uint16_t type;
    uint64_t request_id, stream_id;
    Buffer payload;
} Frame;

typedef struct { // this is for receiving the message, it's a received message frame
    const uint8_t *data;
    size_t len, pos;
    Err error;
} Reader;

typedef struct {
 Frame pending;
} FrameDecoder;

Err put_u8(Buffer *b, uint8_t x);
Err put_u16(Buffer *b, uint16_t x);
Err put_u32(Buffer *b, uint32_t x);
Err put_u64(Buffer *b, uint64_t x);
Err put_raw(Buffer *b, const void *p, size_t n);
Err put_bytes(Buffer *b, const void *p, size_t n);
Err put_string(Buffer *b, const char *s);
uint8_t get_u8(Reader *r);
uint16_t get_u16(Reader *r);
uint32_t get_u32(Reader *r);
uint64_t get_u64(Reader *r);
Err get_raw(Reader *r, void *out, size_t n);
Err get_string(Reader *r, char **out, size_t max);
Err get_bytes(Reader *r, Buffer *out, size_t max);
Err reader_done(Reader *r);
Err put_status(Buffer *b, Err code, ErrorStage stage, int saved, const char *text);
Err get_status(Reader *r, ErrorDetail *out);
void frame_free(Frame *f);
void decoder_free(FrameDecoder *d);

#endif