#ifndef CLUSTER_SCHEDULER_INTERNAL_H
#define CLUSTER_SCHEDULER_INTERNAL_H
#include "protocol.h"
#include "net.h"
#include "discovery.h"
#include "time.h"
#include "log.h"
#include "sha256.h"
#include <pthread.h>

typedef struct Job Job;
typedef struct WorkerRecord WorkerRecord;
typedef struct RunReceipt RunReceipt;

typedef struct {
    uint64_t id;         // Scheduler-issued identity of one pending admission operation
    uint64_t generation; // Generation checked with id when async file work returns (starts at 1)
} AdmissionTicket;

typedef enum {
    CAUSE_TIMER,     // Triggered by a periodic scheduler timer tick
    CAUSE_SUBMIT,    // Triggered by a newly admitted job submission
    CAUSE_HEARTBEAT, // Triggered by a worker heartbeat updating capacity or state
    CAUSE_RESULT     // Triggered by a finished run freeing worker resources
} ScheduleCause;

typedef enum {
    ART_SNAPSHOT = 1, // Snapshot and hash a source executable into scheduler storage
    ART_READ          // Read a bounded chunk from an already stored artifact
} ArtifactTaskKind;

typedef struct {
    ArtifactTaskKind kind;  // Whether completed disk work created a snapshot or read an artifact chunk
    AdmissionTicket ticket; // Pending admission operation to resume when a snapshot result returns
    ArtifactId artifact_id; // Scheduler-local stored artifact ID created or read by this operation
    StreamId stream;        // Transfer stream waiting for this chunk read result
    uint64_t offset;        // Byte offset in the artifact from which the returned chunk was read
    ExecutionMode mode;     // Whether source resolution selected a transferred file or direct command
    ArtifactRef ref;        // SHA-256 hash, size, and safe basename of the executable snapshot
    Buffer bytes;           // Owned file chunk transferred from the helper to the scheduler loop
    Err error;              // Project-level outcome of the disk operation
    ErrorStage stage;       // File operation stage that failed, used for error reporting
    int saved_errno;        // OS errno captured at the failing operation before later calls overwrite it
} ArtifactResult;


struct WorkerRecord{
    WorkerId id;
    Resource capacity, held; // total and currently held resources for this worker id
    Digest *cache, *cache_pending; // current and incoming cache inventory
    size_t cache_count, cache_pending_count, cache_pending_cap;
};

struct Job{
    JobId id;
};

struct RunReceipt{
    RunKey run; // the job and run this receipt belongs to
    WorkerRecord *worker; // the worker that ran it
    RunReceipt *next;
};

struct Scheduler{
    Job **jobs; // pointers to the scheduler's jobs
    WorkerRecord **workers; // pointers to the scheduler's workers
    size_t job_count, job_cap; // this is for job array
    size_t worker_count, worker_cap; // this is for worker array
    RunReceipt *receipts; // list of execution receipts
};

Err store_pointer(void *items, size_t *len, size_t *cap, void *item, void **out);
Job *job_find(const Scheduler *s, JobId id);
WorkerRecord *worker_find(const Scheduler *s, WorkerId id);
Err store_job(Scheduler *s, Job *j);
bool resources_fit(Resource free, Resource need);
Resource worker_free(const WorkerRecord *w); // this returns the available resources
bool worker_cached(const WorkerRecord *w, Digest digest);
Err worker_cache_add(WorkerRecord *w, Digest digest);
void worker_cache_remove(WorkerRecord *w, Digest digest);
RunReceipt *receipt_find(Scheduler *s, WorkerId worker, RunKey key);
Err artifact_service_open(ArtifactService **, const char *);
Err artifact_submit(ArtifactService *, AdmissionTicket, const char *);
Err artifact_read_chunk(ArtifactService *, ArtifactId, StreamId, uint64_t, uint32_t);
int artifact_notification_fd(const ArtifactService *);
Err artifact_take_result(ArtifactService *, ArtifactResult *);
void artifact_result_free(ArtifactResult *);
void artifact_service_close(ArtifactService *);

#endif
