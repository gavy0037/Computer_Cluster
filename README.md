# computer_cluster

A distributed job scheduler in C11 for Linux: a central scheduler places user jobs on worker nodes under CPU, RAM and GPU limits. It detects dead workers by heartbeat timeout and requeues their jobs from the last checkpoint. It uses a custom length-prefixed binary protocol over non-blocking TCP and `poll(2)`, with UDP broadcast for discovery. It has no dependencies beyond libc and pthreads.

## Architecture & Design

```
                          UDP broadcast discovery (port 9999)
              +-------------------------------------------------------+
              |                                                       |
        +-----v------+     TCP, framed binary protocol         +-------+------+
        |   client   | <-------------------------------------> |              |
        | (REPL, one |   SUBMIT / STATUS / LOGS / CANCEL /     |  scheduler   |
        |  per user) |   MIGRATE   <---- EVENT (async push)    |              |
        +------------+                                         |  poll() loop |
                                                               |  job queue   |
        +------------+     ASSIGN / STOP / BLOB_* (binary)     |  worker table|
        |  worker 1  | <-------------------------------------> |              |
        | fork+exec  |   HEARTBEAT (2 s) / STARTED / RESULT /  |  1 helper    |
        | rlimits    |   OUTPUT / CACHE_ITEMS / DRAIN_*        |  thread:     |
        +------------+                                         |  file reads  |
        +------------+                                         |              |
        |  worker N  | <-------------------------------------> |              |
        +------------+                                         +--------------+
```

Topology is a single scheduler with N workers and M clients. The scheduler is the only coordinator; there is no peer-to-peer traffic.

**Design choices (all verified in the source):**

- **Single-threaded event loops.** The scheduler, worker and client each run one `poll()` loop (100 ms tick) over non-blocking sockets. Scheduler state (jobs, workers, queue) is touched only from that loop, so it needs no locks. The scheduler's one extra thread loads job executables from disk and hashes them. It communicates with the loop through a mutex/condvar-protected task queue and a notify pipe ([src/scheduler/artifacts.c](src/scheduler/artifacts.c)).
- **Wire format.** Every frame is `[u32 payload_len][u32 type][payload]`, big-endian, with a 64 KiB payload cap. The decoder is incremental, so partial reads are handled. Variable-length fields are length-checked on decode, and trailing bytes are rejected ([src/common/protocol.c](src/common/protocol.c)). There are about 40 message types ([include/protocol.h](include/protocol.h)).
- **Backpressure.** Each connection has a bounded output queue with two traffic classes. Bulk data (`TX_DATA`) is refused 16 KiB before control messages (`TX_CONTROL`) are, so heartbeats and control traffic are not starved by file transfers. A full queue returns `WOULD_BLOCK` instead of blocking.
- **Binary distribution with a content-addressed cache.** The scheduler SHA-256 hashes each submitted executable. A worker advertises the digests it holds (`CACHE_ITEMS`) and the scheduler streams the file in 8 KiB `BLOB_CHUNK` frames only on a cache miss. The cache is LRU-evicted, with a size limit.
- **Placement policy** ([src/scheduler/policy.c](src/scheduler/policy.c)). Among workers with enough free cores/RAM/GPUs, the scheduler picks by: idle over busy, then binary already cached, then lower CPU load (from `getloadavg`), then fewer running jobs, then lower ID. The deciding rule is logged for each assignment.
- **Queue policy.** `FIFO` blocks at the head of the line. `PRIORITY` uses priorities 1 to 3, ordered by submission ID within a level. Waiting jobs age by one level every 10 s, so low-priority jobs are not starved.

## Key Features & Fault Tolerance

- **Failure detection.** Workers send a `HEARTBEAT` every 2 s, carrying CPU load and per-job telemetry (RSS, page faults, CPU time). A worker silent for 2.3 s becomes `SUSPECTED`; after 6.3 s it becomes `DEAD`, its socket is closed, and its jobs are rescued. A heartbeat from a suspected worker restores it.
- **Retry and rescue.** A job lost to a worker death goes `LOST` → `QUEUED` and reruns elsewhere, up to 3 attempts, then `FAILED_PERMANENT`. Preempted, migrated, or never-started runs are requeued without using an attempt. Verified by freezing a worker with `SIGSTOP` mid-job: the job was requeued on a second worker as attempt 2.
- **Checkpoint and restore.** Jobs write state to `$CLUSTER_CHECKPOINT_DIR`; the worker uploads it (hash-checked blob) and the scheduler restages it when the job resumes on another worker. This is used by retry, `migrate` and preemption.
- **Worker-side enforcement.** Each job runs in its own process group in `/tmp/cluster_job_<id>`, with a wall-clock deadline from `-time` (the worker stops the job when it passes) plus `RLIMIT_CPU`, `RLIMIT_AS` and `RLIMIT_NPROC` (the last stops fork bombs). The worker also polls resident memory and kills the job above its `-ram` limit. `PR_SET_PDEATHSIG` is set, the whole group is killed on stop, and privileges drop to `nobody` when the worker runs as root.
- **Graceful drain.** Typing `drain` on a worker stops new assignments, waits for running jobs, then deregisters it. This is not counted as a failure.
- **Scheduling features.** Job dependencies (`-depends-on 3,g2`: a job ID or a group), recurring jobs (`-every S`), per-user fair share (a user holding more than half of the live cores is skipped while another user waits), priority-1 preemption of `-preemptible` jobs, and live migration.
- **Observability.** Every job has a state machine with a diagnosis string (timeout, memory limit, signal, exit code). The last 64 KB of output is retained and can be streamed live with `logs -f`. Owners get async `EVENT` pushes.
- **Limitations.** The scheduler is a single point of failure. Its state is in memory only, with no replication, persistence or consensus. When a worker loses its scheduler connection it kills its jobs and re-registers under a new ID.
## Benchmarks / Performance

No benchmark harness or results are in the repo. Placeholders for your numbers:

| Metric | 1 worker | 2 workers | 4 workers | 8 workers |
|---|---|---|---|---|
| Jobs/s submitted → completed (no-op job) | [TODO] | [TODO] | [TODO] | [TODO] |
| Submit → RUNNING latency, p50 / p99 (cache hit) | [TODO] | [TODO] | [TODO] | [TODO] |
| Submit → RUNNING latency, p50 / p99 (cache miss, N MB binary) | [TODO] | [TODO] | [TODO] | [TODO] |
| Failure detection → job rerunning (s) | [TODO] | [TODO] | [TODO] | [TODO] |

Test environment: [TODO: CPU, cores, RAM, kernel, loopback or LAN].

## Quickstart (Local Cluster Simulation)

Requires Linux, `cc` and `make`. Run from the repo root.

```sh
make    # builds ./scheduler ./worker ./client (-std=c11 -Wall -Wextra -Wpedantic)

# a sample workload (the scheduler reads this file from ITS filesystem and ships it to the worker)
printf '#!/bin/sh\nfor i in 1 2 3; do echo "tick $i"; sleep 1; done\n' > job.sh && chmod +x job.sh
```

Open four terminals. Use `-discovery-port` to keep several clusters on one LAN separate; here the explicit address is also passed, so discovery is only a fallback.

```sh
# terminal 1
./scheduler 8080 PRIORITY

# terminals 2 and 3: two workers; separate cache directories are required (a cache dir is single-owner)
CLUSTER_CACHE_DIR=cache1 ./worker 127.0.0.1 8080 -cores 2 -ram 512
CLUSTER_CACHE_DIR=cache2 ./worker 127.0.0.1 8080 -cores 2 -ram 512

# terminal 4
./client 127.0.0.1 8080 -user alice
```

At the client prompt:

```
submit ./job.sh -cores 1 -ram 64 -time 20 -prio 2
nodes
logs 1 -f
status 1
```

Try failure handling: submit `sleep 60` as a script, find the worker running it with `nodes`, and press Ctrl+Z in that worker's terminal. After about 6 s the scheduler marks it `DEAD` and the job reruns on the other worker as attempt 2 (`status <id>`).

Run workers under `sudo` to enable the `nobody` privilege drop. Without it the worker logs a warning and runs jobs as the current user.

### Reference

| Program | Arguments |
|---|---|
| `scheduler` | `<port> <FIFO\|PRIORITY> [-discovery-port <port>]` |
| `worker` | `[<ip> <port>] -cores <n> -ram <MB> [-gpu <n>] [-discovery-port <port>]` |
| `client` | `[<ip> <port>] [-user <name>] [-discovery-port <port>]` |

Worker environment: `CLUSTER_CACHE_DIR` (default `cache`), `CLUSTER_CACHE_SIZE_MB` (default `512`).

Submit flags: `-cores -ram -time -prio(1-3) -gpu -group -every -depends-on -preemptible`. Other commands: `status`, `cancel`, `logs [-f]`, `migrate`, `nodes`, `crons`, `cancel-cron`, `exit`.

### Layout

```
include/        shared headers
src/common/     framing/serialization, TCP and UDP code, SHA-256, logging, Linux platform code
src/scheduler/  admission, placement policy, worker health, job lifecycle, artifact loader thread
src/worker/     job runner, rlimit/privilege setup, binary cache, checkpoints, output capture
src/client/     REPL and command parser
```
