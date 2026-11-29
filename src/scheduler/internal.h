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
    ArtifactTaskKind kind; // Whether completed disk work created a snapshot or read an artifact chunk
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

#endif
