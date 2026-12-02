# Mini compute cluster

A small job scheduling cluster in C, made of three programs:

- **scheduler**: accepts jobs, keeps the queue, decides which worker runs each job.
- **worker**: runs jobs on its machine, enforces their limits and reports back.
- **client**: lets a user log in, submit jobs and watch them.

## Build

```sh
make              # builds scheduler, worker and client
make scheduler    # or just one of them (worker, client)
make clean
```

## Run

```sh
./scheduler 8080 FIFO                    # or PRIORITY
sudo ./worker -cores 4 -ram 1024 [-gpu 1]
./client -user alice
```

Workers and clients find the scheduler by UDP discovery. If discovery doesn't work, give the address
directly: `./worker 192.168.1.20 8080 -cores 4 -ram 1024` or `./client 192.168.1.20 8080`.

## Client commands

| Command | What it does |
|---|---|
| `submit <program> -cores N -ram MB -time S -prio 1-3 [flags]` | submit a job |
| `status <id>` | state, worker, resource usage, checkpoint and diagnosis of a job |
| `cancel <id>` | cancel a queued or running job |
| `logs <id> [-f]` | show the job's output, `-f` keeps following it |
| `nodes` | list workers with free and total cores, RAM and GPUs |
| `migrate <id>` | move a running job to another worker |
| `crons` / `cancel-cron <id>` | list or stop recurring jobs |
| `exit` | leave the client |

Extra submit flags: `-gpu N`, `-depends-on <ids or gN>`, `-group N`, `-every S`, `-preemptible`.

## Features

- **Scheduling:** FIFO or PRIORITY policy, aging so low-priority jobs are not starved, matching on
  cores/RAM/GPU, and load-aware placement on the least busy worker.
- **Fault tolerance:** heartbeats every 2 s; a silent worker becomes SUSPECTED, then DEAD, and its jobs are
  requeued (up to 3 attempts, then FAILED_PERMANENT).
- **Job limits:** wall-clock timeout, memory limit, process limit (fork bombs), each job in its own
  `/tmp/osn_job_<id>` directory, run as `nobody` when the worker runs as root. Failures get a clear reason
  (timeout, memory, signal, exit code).
- **Output:** stdout/stderr of every job is kept (last 64 KB) and can be followed live with `logs -f`.
- **Events:** the job's owner is told when it starts, finishes, fails, is cancelled or is rescued.
- **Dependencies:** a job can wait for other jobs or a whole group; if one fails, the dependents fail too.
- **Drain:** typing `drain` (or Ctrl+C) in a worker lets its jobs finish, then the worker leaves.
- **Preemption:** a priority-1 job can stop a `-preemptible` lower-priority job, which is requeued without
  losing an attempt.
- **Fair share:** a user holding more than half of the cores is skipped while another user's job is waiting.
- **Cron jobs:** `-every S` resubmits a job every S seconds until `cancel-cron`.
- **Binary cache:** workers cache job programs by SHA-256, so the same program is not sent twice (LRU eviction).
- **Checkpoints and migration:** jobs can save progress in `$OSN_CHECKPOINT_DIR/state`; after a
  migrate, preemption or dead worker the job resumes from its last checkpoint on another worker.

## Layout

```
include/          shared headers
src/common/       protocol, networking, discovery, logging, platform code
src/scheduler/    scheduler
src/worker/       worker
src/client/       client and command parser
```
