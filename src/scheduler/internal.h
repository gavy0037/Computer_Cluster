#ifndef CLUSTER_SCHEDULER_INTERNAL_H
#define CLUSTER_SCHEDULER_INTERNAL_H
#include "protocol.h"
#include "net.h"
#include "discovery.h"
#include "time.h"
#include "log.h"
#include "sha256.h"

typedef struct Job Job;
typedef struct WorkerRecord WorkerRecord;
typedef struct Peer Peer;
typedef struct {
    ArtifactRef ref; // hash,size and safe filename sent to the worker
    Buffer bytes; // immutable executable bytes read by the helper
    size_t references; // jobs,runs and results currently keeping these bytes alive
} Artifact;

struct Peer {
    Connection io;
    Scheduler *scheduler;
    char user[USERNAME_BYTES];
    WorkerRecord *worker; // only set if this connection is a worker (set when it regsiters). clients leave it NULL
    JobId following; // zero when this client is not following a job
    Peer *next; // next connected client in the scheduler list
};

typedef struct {
    JobId job_id;
    Artifact *program; // owned result reference,null means run directly on the worker
    Err error;
    ErrorStage stage;
    int saved_errno;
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
    Peer *peer; // the connection to this worker, NULL once it drops
    uint64_t last_heartbeat; // when we last heard a heartbeat from it (used to spot dead workers, M2)
    Digest *cached; // executable hashes the worker reported in its inventory
    size_t cached_count;

} WorkerRecord;

// one -every template: it is not a job,it just drops a fresh copy of itself into the queue every few seconds
typedef struct {
    TemplateId id; // template numbers have their own counter starting at 1
    char owner[USERNAME_BYTES]; // user who registered it,every copy belongs to them
    SubmitRequest request; // our own copy of the submit flags,used for every injected job
    uint64_t next_due; // monotonic time when the next copy should go in
    uint64_t runs; // how many copies went in so far
    bool cancelled; // cancel-cron was called,no more copies after this
} CronTemplate;

struct Job {
    JobId id;
    char owner[USERNAME_BYTES], requester[USERNAME_BYTES]; // owning user and current requester
    JobSpec spec;
    JobState state;
    RunPhase phase;
    RunKey run;
    uint32_t attempt; // failure retry attempt counter
    WorkerRecord *worker;

    bool pending, reservation, counted_running;
    bool program_ready; // executable preparation finished so this job can be assigned
    uint8_t effective_priority; // ordering key for the current scheduling pass
    JobId held_for; // id of the urgent job this victim is waiting behind,0 if none
    bool quota_logged; // already printed ,so we dont spam it every pass

    uint64_t queued_since, queued_total;
    Artifact *program, *run_program; // references owned by the job and its active run
    Buffer output; // last 64 kb of output,kept across retries
    Telemetry telemetry;
    uint64_t received_run_output; // Number of contiguous output bytes received for the current run
    StopReason stop_reason;
    char diagnosis[256] , last_reason[256];
    WorkerId avoid; // migration source worker to avoid when another one fits
    uint64_t checkpoint_seq; // number of the latest stored checkpoint
    Buffer checkpoint; // the actual saved progress bytes of the job (only the latest one)
    uint64_t checkpoint_at; // when it got saved, used for the "age" in status
    Buffer incoming; // checkpoint that is still being uploaded,only replaces the real one when it arrives complete and the hash matches
    StreamId incoming_stream; // which blob stream the incoming checkpoint is on,0 when nothing is uploading
    TemplateId template_id; // which cron template made this job,0 if someone submitted it by hand

};

struct Scheduler {
    LogContext log;
    ArtifactService *artifacts;
    char startup_cwd[MAX_PATH_BYTES];
    Job **jobs; // pointers to the scheduler's jobs
    WorkerRecord **workers; // pointers to the scheduler's workers
    size_t job_count, job_cap; // this is for job array
    size_t worker_count, worker_cap; // this is for worker array
    Peer *clients; // connected clients used for forwarding followed output
    size_t pending_count; // submissions and jobs using pending queue capacity
    bool priority, stopping; // priority scheduling policy enabled and shutdown flags
    bool scheduling_requested;

    uint64_t next_job, next_worker, next_run, next_stream, next_event;
    uint64_t last_pass; // monotonic time of the last scheduling pass
    uint16_t port; // the tcp port we listen on (also what we tell ppl over udp discovery)
    CronTemplate **crons; // all the templates,cancelled ones stay in the list so ids never change
    size_t cron_count, cron_cap;
    uint64_t next_template; // last template id we gave out
    int listen_fd, discovery_fd; // the 2 sockets: tcp for connections, udp for the "where r u" questions
};

Err store_pointer(void *items, size_t *len, size_t *cap, void *item, void **out);
Job *job_find(const Scheduler *s, JobId id);
WorkerRecord *worker_find(const Scheduler *s, WorkerId id);
Err store_job(Scheduler *s, Job *j);
bool resources_fit(Resource free, Resource need);
Resource worker_free(const WorkerRecord *w); // this returns the available resources
Err artifact_service_open(ArtifactService **);
Err artifact_submit(ArtifactService *, JobId, const char *);
// borrowed bytes remain valid while the caller holds a program reference
Err artifact_chunk(const Artifact *, uint64_t, uint32_t, const uint8_t **, size_t *);
int artifact_notification_fd(const ArtifactService *);
Err artifact_take_result(ArtifactService *, ArtifactResult *);
void artifact_result_free(ArtifactResult *);
void artifact_service_close(ArtifactService *);

Err reserve_run(Scheduler *s, JobId id, WorkerId worker, uint64_t now, RunKey *out);
Err reserve_job_on_worker(Scheduler *s, Job *j, WorkerRecord *w, uint64_t now, RunKey *out);
void release_run(Scheduler *s, Job *j);

void admission_release(Scheduler *s, Job *j);
Err admission_return(Scheduler *s, Job *j, const char *why, uint64_t now);
void cron_tick(Scheduler *s, uint64_t now); // injects a copy for every template that is due
void resolve_dependencies(Scheduler *s, uint64_t now); // WAITING jobs become QUEUED or CANCELLED depending on their dependencies
Err validate_submit(const SubmitRequest *request, ErrorDetail *why);
Err admission_begin(Scheduler *s, const char *owner, const SubmitRequest *request, uint64_t now, ErrorDetail *why, JobId *out);
// consumes the result,including cancellation and preparation failures
void admission_complete(Scheduler *s, ArtifactResult *result, uint64_t now);


void schedule_request(Scheduler *s);
uint8_t job_priority(const Job *j, uint64_t now);
void schedule_pass(Scheduler *s, uint64_t now);
bool worker_has(const WorkerRecord *w, Digest d);
Err send_assignment(Scheduler *s, Job *j, WorkerRecord *w, uint64_t now);
void job_transition(Scheduler *s, Job *j, JobState state, const char *reason, uint64_t now);
Err job_started(Scheduler *s, WorkerId worker, RunKey run, uint64_t now);
Err job_result(Scheduler *s, WorkerId worker, const RunResult *result, uint64_t now);
void scheduler_event(Scheduler *s, Job *j, JobState previous, const char *reason);
void owner_event(Scheduler *s, const char *owner, const char *format, ...);

Err artifact_retain(Artifact *program);
void artifact_release(Artifact *program);
Err output_append(Scheduler *, RunKey, uint64_t, const uint8_t *, size_t);
// Pass the Peer as context for the first client frame.
Err scheduler_client_login(void *context, Connection *connection, Frame *frame);
Err scheduler_client_message(void *context, Connection *connection, Frame *frame);
Err reply(Peer *p, uint16_t type, const char *format, ...) __attribute__((format(printf, 3, 4)));
Err reply_error(Peer *p, Err code, ErrorStage stage, int saved, const char *format, ...)
    __attribute__((format(printf, 5, 6)));
Err handle_command(Peer *p, const Frame *frame, uint64_t now);
// worker side (workers.c): register, then everything a registered worker sends, and what to do when it disconnects
Err worker_register(Scheduler *s, Peer *p, Frame *f, uint64_t now);
Err worker_message(Scheduler *s, Peer *p, Frame *f, uint64_t now);
void worker_detach(Scheduler *s, WorkerRecord *w);
// runs every loop turn: quiet workers become SUSPECTED and then DEAD, and the jobs of a dead worker get rescued
void worker_timers(Scheduler *s, uint64_t now);
// tells the worker to stop a run (cancel, preempt or migrate). the request is saved on the job even if the worker is not reachable
Err send_stop(Job *j, StopReason reason);

// log frames contain a job id followed by length-prefixed bytes
Err logs_send(Scheduler *s, Peer *p, JobId id, bool follow);
Err logs_unfollow(Peer *p);
void logs_end_followers(Scheduler *s, Job *j);

#endif
