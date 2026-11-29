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

typedef enum {
    // Session & authentication
    CLIENT_LOGIN = 1,       // Client initiates login with the scheduler
    LOGIN_OK = 2,           // Scheduler confirms client login
    WORKER_REGISTER = 3,    // Worker registers its identity and capacity
    REGISTER_OK = 4,        // Scheduler confirms worker registration
    MSG_ERROR = 7,          // Error response for a failed request or protocol issue
    SESSION_CLOSE = 8,      // Cleanly close an active session

    // Client queries & job control
    NODES_REQ = 10,         // Client requests list of connected workers
    NODES_REPLY = 11,       // Scheduler returns worker list and status
    SUBMIT_REQ = 12,        // Client submits a new job or cron template
    SUBMIT_REPLY = 13,      // Scheduler returns assigned job/template ID
    STATUS_REQ = 14,        // Client requests status of a job
    STATUS_REPLY = 15,      // Scheduler returns current job state and telemetry
    LOGS_REQ = 16,          // Client requests job output logs (optionally following)
    LOGS_BEGIN = 17,        // Scheduler starts streaming logs
    LOG_DATA = 18,          // Chunk of job output log bytes
    LOGS_END = 19,          // Scheduler marks end of log stream
    UNFOLLOW_REQ = 20,      // Client stops following a live log stream
    CANCEL_REQ = 21,        // Client requests cancellation of a job
    CANCEL_REPLY = 22,      // Scheduler confirms job cancellation
    MIGRATE_REQ = 23,       // Client requests migrating a running job to another worker
    MIGRATE_REPLY = 24,     // Scheduler confirms migration request
    CRONS_REQ = 25,         // Client requests list of recurring cron templates
    CRONS_REPLY = 26,       // Scheduler returns recurring cron templates
    CANCEL_CRON_REQ = 27,   // Client requests cancelling a recurring cron template
    CANCEL_CRON_REPLY = 28, // Scheduler confirms cron cancellation
    EVENT = 29,             // Asynchronous scheduler event pushed to client

    // Worker health & membership
    HEARTBEAT = 30,         // Worker reports liveness, load, and running-job telemetry
    HEARTBEAT_ACK = 31,     // Scheduler acknowledges worker heartbeat
    DRAIN_BEGIN = 32,       // Scheduler tells worker to stop accepting new work and drain
    DRAIN_ACK = 33,         // Worker acknowledges drain request
    DRAIN_DONE = 34,        // Worker reports all active runs have finished draining
    DEPART_ACK = 35,        // Scheduler confirms clean worker departure

    // Run staging & execution lifecycle
    PREPARE = 40,           // Scheduler reserves resources on a worker for a run
    PREPARE_ACCEPT = 41,    // Worker accepts reservation and begins staging
    PROGRAM_REF = 42,       // Scheduler sends executable hash/size metadata to worker
    CACHE_MISS = 43,        // Worker reports executable is not in its local cache
    PREPARED = 44,          // Worker confirms executable is staged and ready to run
    START = 45,             // Scheduler instructs worker to launch the prepared run
    STARTED = 46,           // Worker confirms child process has started
    STOP = 47,              // Scheduler asks worker to stop a running job
    STOP_ACCEPT = 48,       // Worker acknowledges stop request
    RESULT = 49,            // Worker reports final exit status and usage for a run

    // Blob transfers & run output
    BLOB_BEGIN = 50,        // Start a binary transfer stream (executable or checkpoint)
    BLOB_CHUNK = 51,        // One bounded data chunk of a blob transfer
    BLOB_END = 52,          // End of a blob transfer with final size/hash check
    BLOB_ACK = 53,          // Receiver confirms blob was validated and stored
    OUTPUT = 54,            // Worker streams stdout/stderr bytes from a running job
    RUN_DATA_END = 55,      // Worker marks end of all output/checkpoint data for a run
    RESULT_ACK = 56,        // Scheduler confirms receipt of final run result

    // Cache inventory sync & edge cases
    CACHE_BEGIN = 57,       // Worker starts advertising its local cache inventory
    CACHE_ITEMS = 58,       // Batch of cached executable digests
    CACHE_END = 59,         // Worker finishes sending cache inventory
    CACHE_APPLIED = 60,     // Scheduler confirms cache inventory update was applied
    PREPARE_DEFER = 61,     // Worker defers a prepare request (e.g., temporarily busy)
    PREPARE_ABORT = 62,     // Scheduler or worker aborts an in-progress prepare
    RUN_BOUNDARY = 63,      // Marks transition between consecutive runs in a job's log stream
    LOG_GAP = 64            // Indicates dropped or truncated log bytes in a stream
} MessageType;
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