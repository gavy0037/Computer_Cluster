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
typedef struct Template Template;
typedef struct RunReceipt RunReceipt;
typedef struct PendingAdmission PendingAdmission;
typedef uint64_t ArtifactId;

typedef struct {
    ClientInstance instance; // token identifying the connected client instance
    char username[USERNAME_BYTES]; // username owning this client session
} ClientKey;

typedef struct{
    uint64_t begin, end; // logical output offsets across runs
} OutputTail;

typedef struct{
    unsigned phase, retries; // current transfer stage and retry count
    Buffer memory, chunk; // in-memory checkpoint payload and async file chunk
} ProgramTx;

typedef enum{ 
    CAUSE_TIMER,
    CAUSE_SUBMIT,
    CAUSE_HEARTBEAT,
    CAUSE_RESULT,
}ScheduleCause;

typedef enum {
    REQUEUE_LOSS, //worker deid while job was running
    REQUEUE_PREEMPT, // job was being stopped for highpriority jobs]
    REQUEUE_MIGRATE, // job is not being retransmitted to another worker
    REQUEUE_PREPARE // Worker reported busy, during and 
} RequeueReason;

typedef struct {
    uint64_t id;         // Scheduler-issued identity of one pending admission operation
    uint64_t generation; // Generation checked with id when async file work returns (starts at 1)
} AdmissionTicket;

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


typedef struct WorkerRecord{
    WorkerId id;
    Resource capacity, held; // total and currently held resources for this worker id

    WorkerState health;
    bool draining , attached , inventory_ready , departed , cpu_valid;
    // draining means that this worker is not accepting any jobs now
    // attached means if it's attached to out scheduler
    // inventory ready means that cache is ready
    // departed means that that this worker's departure occred nicely
    uint32_t cpu_load , running; // load percent and count of running jobs on this worker

    Job **active;
    size_t active_count , active_cap;
    Digest *cache, *cache_pending; // current and incoming cache inventory
    size_t cache_count, cache_pending_count, cache_pending_cap;

    JobId claim_trigger; // the job id for which this worker has preemted his jobs
    Resource claim_held; // the portion that is going to be held so that no other job can take this much resource
} WorkerRecord;

typedef struct Job {
    JobId id;
    SubmitSeq submit_seq; // monotonic submission sequence for fifo ordering
    char owner[USERNAME_BYTES], requester[USERNAME_BYTES]; // owning user and current requester
    JobSpec spec;
    JobState state;
    RunPhase phase;
    RunKey run;
    RunReceipt *receipt;
    uint32_t attempt; // failure retry attempt counter
    WorkerRecord *worker;
    JobId hold_trigger; // it is zero if there is not triggered job, so while this is non zero, scheduler won't dispatch it
    bool claim_pending , terminal_processed; // if this is high priority job, this will say if the claim has been made or not

    size_t admission_slot;// index of this job in the admission's array
    bool reservation , returned , cancel_requested , counted_running;
    // reservaton - that this job owns resources of worker or not
    // if this job has returned

    uint64_t queued_since , queued_total , dependency_wave;
    uint64_t defer_until , run_base;
    ArtifactId artifact_id;
    bool owns_artifact , run_owns_artifact;
    OutputTail output;
    Telemetry telemetry;
    bool have_result, have_data_end, result_ack_pending;

    uint64_t received_run_output, received_checkpoint_seq , end_output , end_checkpoint;

    bool prepare_sent, accepted, prepared_received, start_sent;

    int input_stage;
    bool force_program;
    ProgramTx tx;

    bool stop_pending, stop_sent;
    StopReason stop_reason;
    char diagnosis[256] , last_reason[256];

} Job;

struct Template {
    TemplateId id; // assigned recurring template id
    char owner[USERNAME_BYTES]; // user owning template
    ArtifactId artifact_id; // stored executable snapshot id
};

struct PendingAdmission {
    AdmissionTicket ticket; // ticket matching async disk snapshot to this request
    ClientKey client; // originating client session
    SubmitRequest request; // owned parsed submission request
    IdVector dependencies; // resolved concrete prerequisite job ids
    size_t slot; // reserved admission capacity slot
    char resolved[MAX_PATH_BYTES]; // resolved executable path
    bool snapshot_ready; // true once async file snapshot has returned
    ArtifactResult snapshot; // returned snapshot result
    struct PendingAdmission *next;
};

typedef struct RunReceipt{
    RunKey run; // the job and run this receipt belongs to
    WorkerRecord *worker; // the worker that ran it
    RunReceipt *next;
} RunReceipt;

typedef struct Scheduler{
    ArtifactService *artifacts;
    Job **jobs; // pointers to the scheduler's jobs
    WorkerRecord **workers; // pointers to the scheduler's workers
    size_t job_count, job_cap; // this is for job array
    size_t worker_count, worker_cap; // this is for worker array
    bool admission_used[PENDING_CAPACITY]; // bitmap of occupied pending admission slots
    bool priority, stopping; // priority scheduling policy enabled and shutdown flags
    RunReceipt *receipts; // list of execution receipts

    uint64_t next_job, next_worker, next_run, next_template, next_stream, next_ticket, next_event;
} Scheduler;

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

void release_holds(Scheduler *s, JobId trigger);
void claim_abort(Scheduler *s, WorkerRecord *w);

Err reserve_run(Scheduler *s, JobId id, WorkerId worker, uint64_t now, RunKey *out);
void release_run(Scheduler *s, Job *j);

Err admission_slot(Scheduler *s, size_t *out);
void admission_release(Scheduler *s, Job *j);
Err admission_return(Scheduler *s, JobId id, RequeueReason reason, uint64_t now);

void schedule_request(Scheduler *s, ScheduleCause cause);

Err artifact_retain(ArtifactService *a, ArtifactId id);
void artifact_release(ArtifactService *a, ArtifactId id);



#endif
