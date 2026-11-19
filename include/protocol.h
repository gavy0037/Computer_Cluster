#ifndef CLUSTER_PROTOCOL_H
#define CLUSTER_PROTOCOL_H
#include "types.h"

typedef struct { // this is for sending the message, it's a message frame
    uint16_t type;
    uint64_t request_id, stream_id;
    Buffer payload;
} Frame;

typedef Frame Message; // so that we can write message as well as the type of frame

typedef struct { // this is for reading and decoding the bytes of the message
    const uint8_t *data;
    size_t len, pos;
    Err error;
} Reader;

typedef struct { // this is for reaciving the incoming tcp bytes frame and saving them
    uint8_t header[32]; // stores the header of the incoming message
    size_t header_used, body_used; // varaibles to help read the incoming message
    Frame pending; // the frame we are trying to build
    uint32_t expected; // the length of the payload that is announced in the header, which is expected
} FrameDecoder;


// We have written all these put and get functions so that we have a agremment on using big/small endian, here we are using big endian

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


Err put_resource(Buffer *b, Resource x);
Resource get_resource(Reader *r);
Err put_run(Buffer *b, RunKey x);
RunKey get_run(Reader *r);

Err put_artifact(Buffer *b, const ArtifactRef *a);
Err get_artifact(Reader *r, ArtifactRef *a);
Err put_spec(Buffer *b, const JobSpec *s);
Err get_spec(Reader *r, JobSpec *s);
Err put_telemetry(Buffer *b, const Telemetry *t);

Telemetry get_telemetry(Reader *r);
Err put_result(Buffer *b, const RunResult *x);
RunResult get_result(Reader *r);

Err put_status(Buffer *b, Err code, ErrorStage stage, int saved, const char *text);
Err get_status(Reader *r, ErrorDetail *out);

void frame_free(Frame *f);
void decoder_free(FrameDecoder *d);
Err frame_encode(const Message *m, Buffer *out);
Err frame_decode(FrameDecoder *decoder, const uint8_t *input_bytes, size_t input_length, size_t *bytes_consumed, Frame *output_frame);

#endif