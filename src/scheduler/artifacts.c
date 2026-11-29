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

void artifact_release(ArtifactService *a, ArtifactId id)
{
    pthread_mutex_lock(&a->mutex);
    StoredArtifact *p = artifact_find(a, id);
    if (p && p->references) {
        p->references--;
    }
    pthread_cond_signal(&a->ready);
    pthread_mutex_unlock(&a->mutex);
}

static StoredArtifact *take_unused(ArtifactService *a)
{
    StoredArtifact **slot = &a->stored;
    while (*slot) {
        StoredArtifact *p = *slot;
        if (!p->references) {
            *slot = p->next;
            return p;
        }
        slot = &p->next;
    }
    return NULL;
}

static void publish(ArtifactService *a, DiskTask *task)
{
    pthread_mutex_lock(&a->mutex);
    task->next = NULL;
    if (a->results_tail) {
        a->results_tail->next = task;
    } else {
        a->results = task;
    }
    a->results_tail = task;
    pthread_mutex_unlock(&a->mutex);
    char byte = 1;
    ssize_t rc;
    do {
        rc = write(a->notify[1], &byte, 1);
    } while (rc < 0 && errno == EINTR);
   
}

static void perform_snapshot(ArtifactService *a, DiskTask *t)
{
    SnapshotResult r = {0};
    Err e = snapshot_file(t->path, a->root, &r);
    t->result.mode = r.mode;
    t->result.ref = r.artifact;
    t->result.stage = r.stage;
    t->result.saved_errno = r.saved_errno;
    if (e == OK && r.mode == MODE_FILE) {
        StoredArtifact *p = calloc(1, sizeof *p);
        if (!p) {
            unlink(r.stored_path);
            e = IO_ERROR;
        } else {
            memcpy(p->path, r.stored_path, strlen(r.stored_path) + 1);
            pthread_mutex_lock(&a->mutex);
            if (a->next_id == UINT64_MAX) {
                e = LIMIT_ERROR;
            } else {
                p->id = ++a->next_id;
                p->references = 1;
                p->next = a->stored;
                a->stored = p;
                t->result.artifact_id = p->id;
            }
            pthread_mutex_unlock(&a->mutex);
            if (e != OK) {
                unlink(p->path);
                free(p);
            }
        }
    }
    t->result.error = e;
    if (e == OK) {
        t->result.stage = ST_NONE;
    }
}

static void perform_read(ArtifactService *a, DiskTask *t)
{
    int fd = open(t->path, O_RDONLY | O_CLOEXEC);
    Err e = fd < 0 ? IO_ERROR : OK;
    int saved = errno;
    if (e == OK) {
        uint8_t bytes[TRANSFER_CHUNK_BYTES];
        ssize_t n;
        do {
            n = pread(fd, bytes, t->max_bytes, (off_t)t->offset);
        } while (n < 0 && errno == EINTR);
        if (n < 0) {
            e = IO_ERROR;
            saved = errno;
        } else {
            e = buffer_append(&t->result.bytes, bytes, (size_t)n);
            if (e != OK) {
                saved = errno;
            }
        }
        close(fd);
    }
    t->result.error = e;
    t->result.stage = e == OK ? ST_NONE : ST_SNAPSHOT_READ;
    t->result.saved_errno = e == OK ? 0 : saved;
    artifact_release(a, t->artifact);
}

static void *disk_worker(void *argument)
{
    ArtifactService *a = argument;
    while(1){
        pthread_mutex_lock(&a->mutex);
        StoredArtifact *dead = take_unused(a);
        while (!dead && !a->head && !a->stopping) {
            pthread_cond_wait(&a->ready, &a->mutex);
            dead = take_unused(a);
        }
        if (dead) {
            pthread_mutex_unlock(&a->mutex);
            unlink(dead->path);
            free(dead);
            continue;
        }
        if (!a->head && a->stopping) {
            pthread_mutex_unlock(&a->mutex);
            break;
        }
        DiskTask *t = a->head;
        a->head = t->next;
        if (!a->head) {
            a->tail = NULL;
        }
        pthread_mutex_unlock(&a->mutex);
        if (t->kind == ART_SNAPSHOT) {
            perform_snapshot(a, t);
        } else {
            perform_read(a, t);
        }
        publish(a, t);
    }
    return NULL;
}

Err artifact_service_open(ArtifactService **out, const char *root)
{
    if (strlen(root) >= MAX_PATH_BYTES) {
        return LIMIT_ERROR;
    }
    ArtifactService *a = calloc(1, sizeof *a);
    if (!a) {
        return IO_ERROR;
    }
    a->notify[0] = a->notify[1] = -1;
    strcpy(a->root, root);
    if (mkdir(root, 0700) < 0 && errno != EEXIST) {
        free(a);
        return IO_ERROR;
    }
    struct stat st;
    if (lstat(root, &st) < 0 || !S_ISDIR(st.st_mode) || st.st_uid != geteuid() ||
        (st.st_mode & 077)) {
        free(a);
        return IO_ERROR;
    }
    if (pthread_mutex_init(&a->mutex, NULL) != 0) {
        free(a);
        return IO_ERROR;
    }
    if (pthread_cond_init(&a->ready, NULL) != 0) {
        pthread_mutex_destroy(&a->mutex);
        free(a);
        return IO_ERROR;
    }
    if (pipe(a->notify) < 0) {
        goto bad;
    }
    if (fd_nonblocking_cloexec(a->notify[0]) != OK || fd_nonblocking_cloexec(a->notify[1]) != OK) {
        goto bad;
    }
    if (pthread_create(&a->thread, NULL, disk_worker, a) != 0) goto bad;
    *out = a;
    return OK;
bad:
    if (a->notify[0] >= 0) {
        close(a->notify[0]);
    }
    if (a->notify[1] >= 0) {
        close(a->notify[1]);
    }
    pthread_cond_destroy(&a->ready);
    pthread_mutex_destroy(&a->mutex);
    free(a);
    return IO_ERROR;
}


static Err queue_task(ArtifactService *a, DiskTask *t)
{
    pthread_mutex_lock(&a->mutex);
    if (a->stopping || a->outstanding >= PENDING_CAPACITY + 32u) {
        pthread_mutex_unlock(&a->mutex);
        return BUSY;
    }
    if (t->kind == ART_READ) {
        StoredArtifact *p = artifact_find(a, t->artifact);
        if (!p || !p->references || p->references == UINT64_MAX) {
            pthread_mutex_unlock(&a->mutex);
            return NOT_FOUND;
        }
        p->references++;
        strcpy(t->path, p->path);
    }
    t->next = NULL;
    if (a->tail) {
        a->tail->next = t;
    } else {
        a->head = t;
    }
    a->tail = t;
    a->outstanding++;
    pthread_cond_signal(&a->ready);
    pthread_mutex_unlock(&a->mutex);
    return OK;
}

Err artifact_submit(ArtifactService *a, AdmissionTicket ticket, const char *path)
{
    if (strlen(path) >= MAX_PATH_BYTES) {
        return LIMIT_ERROR;
    }
    DiskTask *t = calloc(1, sizeof *t);
    if (!t) {
        return IO_ERROR;
    }
    t->kind = ART_SNAPSHOT;
    t->ticket = ticket;
    strcpy(t->path, path);
    t->result.kind = ART_SNAPSHOT;
    t->result.ticket = ticket;
    Err e = queue_task(a, t);
    if (e != OK) {
        free(t);
    }
    return e;
}

Err artifact_read_chunk(ArtifactService *a, ArtifactId id, StreamId stream, uint64_t offset, uint32_t max_bytes)
{
    if (!max_bytes || max_bytes > TRANSFER_CHUNK_BYTES || (uint64_t)(off_t)offset != offset) {
        return LIMIT_ERROR;
    }
    DiskTask *t = calloc(1, sizeof *t);
    if (!t) {
        return IO_ERROR;
    }
    t->kind = ART_READ;
    t->artifact = id;
    t->stream = stream;
    t->offset = offset;
    t->max_bytes = max_bytes;
    t->result.kind = ART_READ;
    t->result.artifact_id = id;
    t->result.stream = stream;
    t->result.offset = offset;
    Err e = queue_task(a, t);
    if (e != OK) {
        free(t);
    }
    return e;
}

int artifact_notification_fd(const ArtifactService *a)
{
    return a->notify[0];
}

Err artifact_take_result(ArtifactService *a, ArtifactResult *out)
{
    char bytes[64];
    while (read(a->notify[0], bytes, sizeof bytes) > 0) {
    }
    pthread_mutex_lock(&a->mutex);
    DiskTask *t = a->results;
    if (!t) {
        pthread_mutex_unlock(&a->mutex);
        return WOULD_BLOCK;
    }
    a->results = t->next;
    if (!a->results) {
        a->results_tail = NULL;
    }
    a->outstanding--;
    pthread_mutex_unlock(&a->mutex);
    *out = t->result;
    free(t);
    return OK;
}

void artifact_result_free(ArtifactResult *r)
{
    buffer_free(&r->bytes);
    *r = (ArtifactResult){0};
}

void artifact_service_close(ArtifactService *a)
{
    if (!a) {
        return;
    }
    pthread_mutex_lock(&a->mutex);
    a->stopping = true;
    pthread_cond_broadcast(&a->ready);
    pthread_mutex_unlock(&a->mutex);
    pthread_join(a->thread, NULL);
    DiskTask *t = a->results;
    while (t) {
        DiskTask *next = t->next;
        artifact_result_free(&t->result);
        free(t);
        t = next;
    }
    StoredArtifact *p = a->stored;
    while (p) {
        StoredArtifact *next = p->next;
        unlink(p->path);
        free(p);
        p = next;
    }
    close(a->notify[0]);
    close(a->notify[1]);
    pthread_cond_destroy(&a->ready);
    pthread_mutex_destroy(&a->mutex);
    free(a);
}