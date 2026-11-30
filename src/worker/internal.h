#ifndef CLUSTER_WORKER_INTERNAL_H
#define CLUSTER_WORKER_INTERNAL_H
#include "protocol.h"
#include "net.h"
#include "discovery.h"
#include "platform.h"
#include "log.h"
#include "time.h"
#include "sha256.h"
#include <sys/stat.h>
#include <sys/types.h>

typedef struct CacheEntry {
    ArtifactRef ref; // hash,size and filename of this cached executable
    char path[MAX_PATH_BYTES]; // absolute path used when copying it into a job directory
    uint32_t pins; // jobs currently keeping this record alive
    uint64_t last_start; // last time a job started from this executable
    struct CacheEntry *next;
} CacheEntry;

typedef struct {
    StreamId stream; // nonzero while a file is coming in
    ArtifactRef ref;
    uint64_t received;
    int fd;
    char temporary[MAX_PATH_BYTES];
    Sha256 hash;
} CacheIncoming;

typedef struct {
    Digest *data;               // Owned dynamic array of cached executable digests
} DigestVector;

struct Cache {
    char directory[MAX_PATH_BYTES]; // Worker-local directory storing cached executables and metadata
    CacheEntry *entries; // linked list of cached executables
    CacheEntry *newest; // most recently stored executable,kept even when over the limit
    uint64_t bytes;                 // Total executable bytes currently charged to the cache
    uint64_t limit;                 // Maximum allowed cache size in bytes
    uint64_t inventory_version;     // Version incremented whenever advertised cache contents change
    CacheIncoming incoming; // one executable transfer on this worker connection
    int lock_fd;                    // File descriptor holding the exclusive lock on the cache directory
};

typedef struct {
    int fd;                                 // Open read-only file descriptor for the run's output.log
    uint64_t offset;                        // Run-local byte offset of output already read from output.log
} OutputReader;

typedef struct {
    JobSpec spec;                           // Job specification (command, mode, limits, resources) for this run
    char cache_source[MAX_PATH_BYTES];      // Path to the cached executable to stage into the run directory
    char checkpoint_source[MAX_PATH_BYTES]; // Path to an optional checkpoint file to restore before execution
    char directory[MAX_PATH_BYTES];         // Isolated working directory created for this run
    char lock_path[MAX_PATH_BYTES];         // Path to the run's lock file
    pid_t parent_pid;                       // Worker parent PID, used by the child to detect if the parent dies
    uid_t worker_uid, nobody_uid;           // Worker's UID and unprivileged UID used when dropping privileges
    gid_t nobody_gid;                       // Unprivileged GID used when dropping privileges
} RunPreparation;

typedef struct {
    uint16_t stage;                         // Setup stage (ErrorStage) where child initialization failed before exec
    int saved_errno;                        // Saved OS errno from the failing setup call
} ChildError;

typedef struct {
    bool seen;                  // Whether a checkpoint has been observed for this run
    Buffer bytes;               // Owned buffer holding the latest read checkpoint bytes
} CheckpointReader;

typedef struct {
    uint16_t type, kind;        // Blob operation (BLOB_BEGIN/CHUNK/END) and payload category (executable vs checkpoint)
    StreamId stream;            // Wire stream ID identifying the blob transfer
    RunKey run;                 // Execution to which this blob belongs
    ArtifactRef ref;            // Declared hash, size, and safe basename for validation
    uint64_t offset, total;     // Byte offset for the current chunk and declared total blob length
    const uint8_t *bytes;       // Borrowed pointer to the current frame's blob bytes
    size_t length;              // Number of valid bytes available in bytes for this event
} BlobEvent;

Err cache_open(Cache *c, const char *directory, uint64_t limit);

Err cache_lookup_pin(Cache *c, const ArtifactRef *ref, CacheEntry **out);
void cache_unpin(CacheEntry *entry);
Err cache_started(Cache *c, CacheEntry *entry);
Err cache_trim(Cache *c, const Digest *protect);
Err cache_receive(Cache *c, const BlobEvent *event);
void cache_abort_receive(Cache *c, StreamId stream);
void cache_close(Cache *c);
Err checkpoint_read(CheckpointReader *c, const char *directory, bool force, bool *changed);
void checkpoint_reader_close(CheckpointReader *c);
void worker_close_fds_except(int keep);
Err child_setup_exec(const RunPreparation *p, int error_fd);
Err output_open(OutputReader *r, const char *directory);
Err cache_inventory(const Cache *c, DigestVector *out);
// output frames contain run key,byte offset and length-prefixed bytes
// call every output tick and wait for ok after reaping before queuing the result
Err output_pump(OutputReader *r, Connection *connection, RunKey run, size_t max_chunks);
void output_close(OutputReader *r);


#endif
