#include "internal.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/stat.h>

typedef struct {
    ExecutionMode mode;              // Whether source inspection selected a snapshot file or direct execution
    ArtifactRef artifact;            // SHA-256 hash, size, and safe basename of the created snapshot
    char stored_path[MAX_PATH_BYTES];// Temporary snapshot path, owned by the artifact service once registered
    Err error;                       // Error-status slot (returned Err carries the actual operation outcome)
    ErrorStage stage;                // Source/snapshot operation stage where an error occurred
    int saved_errno;                 // Saved OS errno for the failing operation
} SnapshotResult;

typedef struct StoredArtifact {
    ArtifactId id;               // Scheduler-local ID used to retain and read this stored executable
    char path[MAX_PATH_BYTES];   // Path of the private executable snapshot on the scheduler filesystem
    uint64_t references;         // Number of jobs, runs, or templates retaining this snapshot (0 allows deletion)
    struct StoredArtifact *next; // Next stored snapshot in the artifact service's linked list
} StoredArtifact;

typedef struct DiskTask {
    ArtifactTaskKind kind;       // Whether this task snapshots a source executable or reads an artifact chunk
    AdmissionTicket ticket;      // Pending-admission identity that will receive a snapshot result
    ArtifactId artifact;         // Stored artifact ID to read when this is a chunk-read task
    StreamId stream;             // Transfer stream that requested the chunk
    uint64_t offset;             // Starting byte offset of the requested read
    uint32_t max_bytes;          // Maximum bytes this task may read, keeping transfer chunks bounded
    char path[MAX_PATH_BYTES];   // Source executable path for a snapshot task
    ArtifactResult result;       // Completion result filled by the file helper and consumed by the scheduler
    struct DiskTask *next;       // Next task or result node in its linked queue
} DiskTask;

struct ArtifactService {
    pthread_mutex_t mutex;       // Protects task/result queues and stored-artifact reference bookkeeping
    pthread_cond_t ready;        // Wakes the helper thread for queued work, cleanup, or shutdown
    pthread_t thread;            // Handle of the single FIFO file-helper thread
    int notify[2];               // Notification pipe: index 0 is polled by the scheduler, index 1 wakes it
    bool stopping;               // Whether the helper has been asked to finish and shut down
    size_t outstanding;          // Count of queued/in-flight work charged against the helper's work bound
    DiskTask *head, *tail;       // FIFO queue of pending disk tasks awaiting helper processing
    DiskTask *results, *results_tail; // FIFO queue of completed tasks awaiting scheduler collection
    StoredArtifact *stored;      // Head of the stored-artifact metadata list
    uint64_t next_id;            // Counter allocating IDs for newly stored snapshots
    char root[MAX_PATH_BYTES];   // Private directory under which snapshot files are created
};
static bool source_same(const struct stat *a, const struct stat *b)
{
#ifdef __APPLE__
    bool t = a->st_mtimespec.tv_sec == b->st_mtimespec.tv_sec &&
             a->st_mtimespec.tv_nsec == b->st_mtimespec.tv_nsec &&
             a->st_ctimespec.tv_sec == b->st_ctimespec.tv_sec &&
             a->st_ctimespec.tv_nsec == b->st_ctimespec.tv_nsec;
#else
    bool t = a->st_mtim.tv_sec == b->st_mtim.tv_sec && a->st_mtim.tv_nsec == b->st_mtim.tv_nsec &&
             a->st_ctim.tv_sec == b->st_ctim.tv_sec && a->st_ctim.tv_nsec == b->st_ctim.tv_nsec;
#endif
    return t && a->st_dev == b->st_dev && a->st_ino == b->st_ino && a->st_size == b->st_size;
}

static Err snapshot_file(const char *source, const char *root, SnapshotResult *out)
{
    *out = (SnapshotResult){.mode = MODE_DIRECT};
    if (!strchr(source, '/')) {
        return OK;
    }

    out->stage = ST_SOURCE_OPEN;
    int in = open(source, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    if (in < 0) {
        out->saved_errno = errno;
        return errno == ENOENT || errno == EACCES ? OK : IO_ERROR;
    }
    struct stat before, after;
    if (fstat(in, &before) < 0) {
        close(in);
        return IO_ERROR;
    }
    if (!S_ISREG(before.st_mode)) {
        close(in);
        return OK;
    }
    char path[MAX_PATH_BYTES];
    if (snprintf(path, sizeof path, "%s/snapshot_XXXXXX", root) >= (int)sizeof path) {
        close(in);
        return LIMIT_ERROR;
    }
  
    out->stage = ST_SNAPSHOT_WRITE;
    int fd = mkstemp(path);
    if (fd < 0) {
        close(in);
        return IO_ERROR;
    }
    Sha256 hash;
    sha256_init(&hash);
    uint64_t total = 0;
    Err e = OK;
    uint8_t bytes[TRANSFER_CHUNK_BYTES];
    while(1) {
        ssize_t n = read(in, bytes, sizeof bytes);
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n < 0) {
            e = IO_ERROR;
            out->stage = ST_SNAPSHOT_READ;
            break;
        }
        if (!n) {
            break;
        }
        sha256_update(&hash, bytes, (size_t)n);
        size_t done = 0;
        if ((uint64_t)n > UINT64_MAX - total) {
            e = LIMIT_ERROR;
            break;
        }
        total += (uint64_t)n;
        while (done < (size_t)n) {
            ssize_t k = write(fd, bytes + done, (size_t)n - done);
            if (k < 0 && errno == EINTR) {
                continue;
            }
            if (k <= 0) {
                e = IO_ERROR;
                break;
            }
            done += (size_t)k;
        }
        if (e != OK) {
            break;
        }
    }
    if (e == OK) {
        if (fstat(in, &after) < 0) {
            e = IO_ERROR;
            out->stage = ST_SNAPSHOT_READ;
        } else if (!source_same(&before, &after)) {
            e = FILE_CHANGED;
            out->stage = ST_SNAPSHOT_READ;
        }
    }
    if (e == OK && fchmod(fd, 0400) < 0) {
        e = IO_ERROR;
    }
    int saved = errno;
    close(in);

    if (close(fd) < 0 && e == OK) {
        e = IO_ERROR;
        saved = errno;
    }
    if (e != OK) {
        unlink(path);
        out->saved_errno = saved;
        return e;
    }
    out->mode = MODE_FILE;
    out->artifact.size = total;
    out->artifact.digest = sha256_finish(&hash);
    const char *base = strrchr(source, '/');
    base = base ? base + 1 : source;
    size_t count = 0;
    for (size_t i = 0; base[i] && count < sizeof out->artifact.safe_basename - 1; i++) {
        unsigned char c = (unsigned char)base[i];
        out->artifact.safe_basename[count++] = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||(c >= '0' && c <= '9') || c == '.' ||c == '_' || c == '-'? (char)c: '_';
    }
    if (!count) {
        out->artifact.safe_basename[count++] = 'x';
    }
    out->artifact.safe_basename[count] = 0;
    memcpy(out->stored_path, path, strlen(path) + 1);
    return OK;
}


static StoredArtifact *artifact_find(ArtifactService *a, ArtifactId id)
{
    for (StoredArtifact *p = a->stored; p; p = p->next) {
        if (p->id == id) {
            return p;
        }
    }
    return NULL;
}

Err artifact_retain(ArtifactService *a, ArtifactId id)
{
    pthread_mutex_lock(&a->mutex);
    StoredArtifact *p = artifact_find(a, id);
    Err e = OK;
    if (!p || !p->references) {
        e = NOT_FOUND;
    } else if (p->references == UINT64_MAX) {
        e = LIMIT_ERROR;
    } else {
        p->references++;
    }
    pthread_mutex_unlock(&a->mutex);
    return e;
}


