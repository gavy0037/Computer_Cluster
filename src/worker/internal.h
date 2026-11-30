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
#ifdef __APPLE__
#define PORTABLE_PARENT_WATCH
#endif

typedef struct {
    ArtifactRef ref;            // Executable hash, byte length, and safe basename for this cached binary
    char path[MAX_PATH_BYTES];  // Worker-local filesystem path of the verified cached executable
    uint32_t pins;              // Active lease count protecting this entry from eviction
    uint64_t last_start;        // Monotonic start-order counter used for LRU ordering
    struct stat verified;       // File metadata saved at verification time to detect changes
} CacheEntry;

typedef struct {
    size_t index;               // Index of the pinned cache entry in the cache's entries array
    Digest digest;              // Expected SHA-256 digest checked alongside index before using or unpinning
} CacheLease;

typedef struct CacheIncoming CacheIncoming;

typedef struct {
    Digest *data;               // Owned dynamic array of cached executable digests
} DigestVector;

struct Cache {
    char directory[MAX_PATH_BYTES]; // Worker-local directory storing cached executables and metadata
    CacheEntry *entries;            // Owned dynamic array of cached executable records
    size_t count, cap;              // Current number of tracked entries and allocated capacity
    uint64_t bytes;                 // Total executable bytes currently charged to the cache
    uint64_t limit;                 // Maximum allowed cache size in bytes
    uint64_t next_start;            // Counter allocating increasing start-order values for LRU
    uint64_t inventory_version;     // Version incremented whenever advertised cache contents change
    CacheIncoming *incoming;        // Owned array of active incoming executable transfers
    size_t incoming_count, incoming_cap; // Tracked count and allocated capacity of incoming transfers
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

typedef struct {
    uint64_t id;         // Scheduler-issued identity of one pending admission operation
    uint64_t generation; // Generation checked with id when async file work returns (starts at 1)
} AdmissionTicket;

Err cache_open(Cache *c, const char *directory, uint64_t limit);



#ifdef PORTABLE_PARENT_WATCH
#endif

Err cache_lookup_pin(Cache *c, const ArtifactRef *ref, CacheLease *out);
void cache_unpin(Cache *c, CacheLease lease);
Err cache_started(Cache *c, CacheLease lease);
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
Err output_read(OutputReader *r, Buffer *bytes);
void output_commit(OutputReader *r, size_t sent);
void output_close(OutputReader *r);


#endif
