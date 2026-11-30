#ifndef CLUSTER_TYPES_H
#define CLUSTER_TYPES_H
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>
#include "constant.h"
#include "errors.h"

typedef uint64_t JobId;
typedef uint64_t WorkerId;
typedef uint64_t TemplateId;
typedef uint64_t RunId;
typedef uint64_t RequestId;
typedef uint64_t StreamId;
typedef uint64_t SubmitSeq;
typedef struct Cache Cache;

typedef struct{
    uint8_t bytes[16]; // stores a random sequence, to see how is it used, see where is it used to understand what it acutllly meanst
} Token;

typedef Token ClientInstance;

typedef struct {
    uint8_t *data;
    size_t len, cap;
} Buffer;

typedef struct {
    uint64_t *data;
    size_t len, cap;
} IdVector;

typedef struct {
    uint8_t bytes[DIGEST_BYTES]; // The 32 raw SHA-256 hash bytes identifying file contents
} Digest;

typedef struct {    
    Digest digest;      // SHA-256 identity of the executable bytes, independent of its filename
    uint64_t size;           // Exact executable length in bytes, used to validate transfers
    char safe_basename[256]; // Sanitized filename used for the staged executable; contains no directory traversal path
} ArtifactRef;

typedef struct {
    uint32_t cores;
    uint64_t ram_bytes;
    uint32_t gpus;
} Resource;

typedef enum { 
    DEP_JOB = 1, // Dependency on a specific single job ID
    DEP_GROUP    // Dependency on an entire group of jobs
} DependencyKind;

typedef struct {
    DependencyKind kind;  // Specifies whether this is waiting on a single job or a group
    uint64_t id;          // The actual ID number of the job or group to wait for
} DependencyRef;

typedef struct {
    char *binary;  // Path to the executable file the worker needs to run
    Resource resources;  // CPU cores, RAM, and GPUs required by this job
    uint32_t time_seconds, every_seconds;  // Max wall-clock time limit, and cron interval for recurring jobs
    uint8_t priority;   // Queue priority from 1 (highest) to 3 (lowest)
    bool preemptible;   // Whether this job can be temporarily killed to free resources
    uint64_t group_id;  // The ID of the group this job is joining
    DependencyRef dependencies[PENDING_CAPACITY]; // List of jobs or groups this job must wait for
    size_t dependency_count;   // Number of dependencies currently stored in the array
} SubmitRequest;

typedef struct Scheduler Scheduler;
typedef struct Connection Connection;   // Forward declaration for a network socket connection
typedef struct ArtifactService ArtifactService;
typedef struct ArtifactService ArtifactService;


typedef struct {
    JobId job_id; // Scheduler-assigned ID of the logical job, retained across its executions
    RunId run_id; // ID of one specific execution of that job, changes when a new run is reserved
} RunKey;

typedef enum {
    WAITING = 1,      // Blocked on dependencies, not yet eligible for scheduling
    QUEUED,           // Waiting for a worker with free resources
    RUNNING,          // Currently executing on a worker
    COMPLETED,        // Finished successfully (exit code 0)
    FAILED,           // Finished unsuccessfully 
    CANCELLED,        // Cancelled by a user or because a dependency failed
    LOST,             // Was RUNNING on a worker that went DEAD, transient state
    FAILED_PERMANENT  // Exceeded the retry limit after repeated worker failures
} JobState;

typedef enum{
    ALIVE = 1,
    SUSPECTED,
    DEAD,
    DRAINING,
} WorkerState;

typedef enum{
    PH_NONE = 0,
    PREPARING,
    READY,
    START_SENT,
    EXECUTING,
    STOPPING,
    FLUSHING,
    DONE,
} RunPhase;

typedef enum {
    STOP_NONE = 1, // No stop was requested; process ended on its own
    STOP_CANCEL,   // Cancelled by user or scheduler
    WALL_TIMEOUT,  // Exceeded the requested wall-clock execution time limit
    CPU_TIMEOUT,   // Exceeded the allowed CPU time limit
    MEMORY_LIMIT,  // Exceeded the allocated RAM limit
    PREEMPT,       // Stopped and requeued to make room for higher-priority work
    MIGRATE,       // Stopped to move execution to another worker
    SESSION_LOST,  // Stopped because the scheduler-worker session disconnected
    SHUTDOWN       // Stopped because the worker or cluster is shutting down
} StopReason;

typedef enum { 
    MODE_FILE = 1,   // The executable is transferred as a snapshot artifact file
    MODE_DIRECT = 2  // The executable is run directly from the worker's local system by name/path
} ExecutionMode;

typedef enum {
    EXIT_NORMAL = 1, // Process exited normally (check exit_code)
    EXIT_SIGNAL,     // Process was terminated by a signal (check signal)
    EXIT_SETUP       // Process failed during worker setup before execution (check setup_stage and os_errno)
} ExitKind;

enum {
    VALID_RSS = 1,    // Telemetry.rss_bytes (current resident memory) is valid
    VALID_PEAK = 2,   // Telemetry.peak_rss_bytes (peak resident memory) is valid
    VALID_FAULTS = 4, // Telemetry.faults (minor + major page faults) is valid
    VALID_CPU = 8     // Telemetry.cpu_us (total CPU time in microseconds) is valid
};

typedef struct {
    char *original_command;  // Owned copy of the submitted executable name or path
    ExecutionMode mode;      // Whether execution uses a transferred file or a directly resolved command name
    bool has_artifact;       // Whether the submission has a snapshotted executable described by artifact
    ArtifactRef artifact;    // Hash, size and safe filename of the executable snapshot, when one exists
    Resource resources;      // Core, RAM and GPU quantities required for admission and placement
    uint32_t time_seconds;   // Requested execution time limit, expressed in seconds
    uint8_t base_priority;   // Submitted priority before waiting-time aging changes the effective priority
    bool preemptible;        // Whether higher-priority work is allowed to stop and requeue this job
    uint64_t group_id;       // User-supplied group label used when later submissions resolve group dependencies
    IdVector dependency_ids; // Vector of concrete prerequisite job IDs after group references are expanded
} JobSpec;

typedef struct {
    RunKey run;              // Logical job and execution whose measurements these are
    uint32_t valid_mask;     // Bit flags specifying which measurements are valid (0 alone does not mean valid)
    uint64_t rss_bytes;      // Current resident memory usage, measured in bytes
    uint64_t peak_rss_bytes; // Highest resident memory usage reported for the process, in bytes
    uint64_t faults;         // Reported page-fault count (combined minor and major counts)
    uint64_t cpu_us;         // CPU time used by the process, measured in microseconds
    uint64_t sample_seq;     // Sequence number distinguishing newer measurements from older samples
} Telemetry;

typedef struct {
    RunKey run;                    // Execution whose termination is being reported
    StopReason intent;             // Requested stop reason
    ExitKind exit_kind;            // Whether termination was a normal exit, signal, or setup failure
    int32_t exit_code;             // Program exit status when the process exits normally
    int32_t signal;                // Terminating signal number when killed by a signal
    uint16_t setup_stage;          // Setup operation that failed (encoded as an ErrorStage value)
    int32_t os_errno;              // Saved OS error number for a failed setup operation
    Telemetry final_usage;         // Final resource measurements for this child process
    uint64_t final_output_offset;  // Run-local byte offset of output required before accepting completion
    uint64_t final_checkpoint_seq; // Last checkpoint sequence required before accepting completion
} RunResult;

Err buffer_append(Buffer *b, const void *bytes, size_t length);
void buffer_free(Buffer *b);
Err ids_push(IdVector *v, uint64_t id);
void ids_free(IdVector *v);
Err clone_spec(const JobSpec *src, JobSpec *dst);
void submit_request_free(SubmitRequest *request);
void job_spec_free(JobSpec *spec);
bool run_equal(RunKey a, RunKey b);
bool digest_equal(Digest a, Digest b);
bool job_terminal(JobState state);
const char *job_state_name(JobState state);

#endif
