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
typedef struct Peer Peer;
typedef struct PendingAdmission PendingAdmission;
typedef uint64_t ArtifactId;

typedef struct {
    ClientInstance instance; // token identifying the connected client instance
    char username[USERNAME_BYTES]; // username owning this client session
} ClientKey;

typedef struct{
    uint8_t *bytes;
    size_t start, length;
    uint64_t begin, end; // logical output offsets across runs
} OutputTail;

struct Peer {
    Connection io; // Underlying socket/FD, read/write buffers, and framing state
};
typedef struct {
    Peer *peer;              // Borrowed pointer to the receiving client connection
    JobId job;               // Target job being observed
    StreamId stream;         // Which output stream is subscribed
    RequestId request;       // Request ID that initiated this subscription (correlates replies)
    RequestId end_request;   // Request ID that cancelled/closed the subscription (0 if not explicitly ended)
    uint64_t cursor;         // Current byte offset delivered to the peer so far
    uint64_t end;            // Upper byte boundary to stop at (for bounded/non-follow reads)
    uint64_t snapshot_start; // Starting byte offset of the buffered `snapshot` slice
    RunId run_seen;          // Last execution run ID observed (detects job restarts/reruns)
    JobState initial_state;  // Job lifecycle state captured when the subscription began
    Buffer snapshot;         // Owns the initial copy of the retained output
    bool follow;             // True to keep streaming live bytes as the job produces them; false for historical read only
    bool begin_sent;         // True once the initial stream-begin header frame has been queued/sent
    bool closing;            // True when teardown is in progress (draining remaining bytes/footer before closing)
    bool done;               // True once all bytes and terminal frames have been sent and the subscription is finished
    char footer[128];        // Fixed-size buffer for the terminal summary/status line sent on stream completion
} Subscription;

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

typedef uint64_t AdmissionTicket;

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
    bool draining, attached, departed, cpu_valid;
    // draining means that this worker is not accepting any jobs now
    // attached means if it's attached to out scheduler
    // departed means that that this worker's departure occred nicely
    uint32_t cpu_load , running; // load percent and count of running jobs on this worker

} WorkerRecord;

struct Job {
    JobId id;
    char owner[USERNAME_BYTES], requester[USERNAME_BYTES]; // owning user and current requester
    JobSpec spec;
    JobState state;
    RunPhase phase;
    RunKey run;
    uint32_t attempt; // failure retry attempt counter
    WorkerRecord *worker;

    bool pending, reservation, cancel_requested, counted_running;

    uint64_t queued_since, queued_total;
    ArtifactId artifact_id;
    bool owns_artifact , run_owns_artifact;
    OutputTail output;
    Telemetry telemetry;
    bool have_data_end;           // Whether the worker has declared the run's final output/checkpoint boundaries
    uint64_t received_run_output; // Number of contiguous output bytes received for the current run
    StopReason stop_reason;
    char diagnosis[256] , last_reason[256];

};

struct PendingAdmission {
    AdmissionTicket ticket; // ticket matching async disk snapshot to this request
    ClientKey client; // originating client session
    SubmitRequest request; // owned parsed submission request
    char resolved[MAX_PATH_BYTES]; // resolved executable path
    struct PendingAdmission *next;
};

struct Scheduler {
    LogContext log;
    ArtifactService *artifacts;
    char startup_cwd[MAX_PATH_BYTES], runtime_root[MAX_PATH_BYTES];
    Job **jobs; // pointers to the scheduler's jobs
    WorkerRecord **workers; // pointers to the scheduler's workers
    size_t job_count, job_cap; // this is for job array
    size_t worker_count, worker_cap; // this is for worker array
    Subscription *subscriptions;
    size_t subscription_count, subscription_cap;
    size_t pending_count; // submissions and jobs using pending queue capacity
    bool priority, stopping; // priority scheduling policy enabled and shutdown flags
    PendingAdmission *pending;

    uint64_t next_job, next_worker, next_run, next_stream, next_ticket, next_event;
};

Err store_pointer(void *items, size_t *len, size_t *cap, void *item, void **out);
Job *job_find(const Scheduler *s, JobId id);
WorkerRecord *worker_find(const Scheduler *s, WorkerId id);
Err store_job(Scheduler *s, Job *j);
bool resources_fit(Resource free, Resource need);
Resource worker_free(const WorkerRecord *w); // this returns the available resources
Err artifact_service_open(ArtifactService **, const char *);
Err artifact_submit(ArtifactService *, AdmissionTicket, const char *);
Err artifact_read_chunk(ArtifactService *, ArtifactId, StreamId, uint64_t, uint32_t);
int artifact_notification_fd(const ArtifactService *);
Err artifact_take_result(ArtifactService *, ArtifactResult *);
void artifact_result_free(ArtifactResult *);
void artifact_service_close(ArtifactService *);

Err reserve_run(Scheduler *s, JobId id, WorkerId worker, uint64_t now, RunKey *out);
void release_run(Scheduler *s, Job *j);

void admission_release(Scheduler *s, Job *j);
Err admission_return(Scheduler *s, JobId id, RequeueReason reason, uint64_t now);
Err validate_submit(const SubmitRequest *request, ErrorDetail *why);
Err admission_begin(Scheduler *s, ClientKey client, const SubmitRequest *request, uint64_t now, AdmissionTicket *out);
void admission_complete(Scheduler *s, AdmissionTicket ticket, const ArtifactResult *result,uint64_t now);

void request_reply(Scheduler *s, ClientKey client, uint16_t type, Err code, ErrorStage stage,int saved_errno, const char *text, uint64_t a, uint64_t b, uint64_t c);

void schedule_request(Scheduler *s, ScheduleCause cause);
void job_transition(Scheduler *s, Job *j, JobState state, const char *reason, uint64_t now);
Err job_started(Scheduler *s, WorkerId worker, RunKey run, uint64_t now);
Err job_result(Scheduler *s, WorkerId worker, const RunResult *result, uint64_t now);
void scheduler_event(Scheduler *s, Job *j, JobState previous, const char *reason);

Err artifact_retain(ArtifactService *a, ArtifactId id);
void artifact_release(ArtifactService *a, ArtifactId id);
Err output_append(Scheduler *, RunKey, uint64_t, const uint8_t *, size_t);
Err checkpoint_accept(Scheduler *, RunKey, uint64_t, const uint8_t *, size_t, uint64_t);
Err subscribe_logs(Scheduler *s, ClientKey who, JobId id, RequestId request, StreamId *out);
Err unsubscribe_logs(Scheduler *s, ClientKey who, StreamId stream);
void subscriptions_remove_peer(Scheduler *s, Peer *p);
Peer *client_peer(Scheduler *s, ClientKey who);
Err scheduler_send(Peer *p, uint16_t type, RequestId request, StreamId stream, Buffer *b);

#endif
