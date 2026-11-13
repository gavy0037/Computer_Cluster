#ifndef CLUSTER_PROTOCOL_H
#define CLUSTER_PROTOCOL_H
#include "types.h"

typedef struct { // this is for sending the message, it's a message frame
    uint16_t type;
    uint64_t request_id, stream_id;
    Buffer payload;
} Frame;

Err put_u8(Buffer *b, uint8_t x);
Err put_u16(Buffer *b, uint16_t x);
Err put_u32(Buffer *b, uint32_t x);
Err put_u64(Buffer *b, uint64_t x);
Err put_raw(Buffer *b, const void *p, size_t n);


#endif