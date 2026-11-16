#ifndef CLUSTER_TYPES_H
#define CLUSTER_TYPES_H
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>
#include "constant.h"
#include "errors.h"

typedef uint64_t JobId;
typedef uint64_t RunId;

typedef struct{
    uint8_t bytes[16]; // stores a random sequence, to see how is it used, see where is it used to understand what it acutllly meanst
} Token;

typedef struct {
    uint8_t *data;
    size_t len, cap;
} Buffer;

typedef struct {
    uint64_t *data;
    size_t len, cap;
} IdVector;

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

typedef struct Connection Connection;   // Forward declaration for a network socket connection

typedef struct {
    uint8_t bytes[DIGEST_BYTES]; // The 32 raw SHA-256 hash bytes identifying file contents
} Digest;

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

typedef struct {
    char *original_command;  // Owned copy of the submitted executable name or path
    IdVector dependency_ids; // Vector of concrete prerequisite job IDs after group references are expanded
} JobSpec;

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