#include "internal.h"
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

typedef struct ArtifactTask {
    char path[MAX_PATH_BYTES]; // executable to read,only used by the helper
    ArtifactResult result; // owns the loaded program until the scheduler takes it
    struct ArtifactTask *next;
} ArtifactTask;

struct ArtifactService {
    pthread_mutex_t mutex;
    pthread_cond_t ready;
    pthread_t thread;
    int notify[2]; // pipe that wakes the scheduler when a result is ready
    bool stopping;
    size_t outstanding; // queued,in progress and completed tasks not yet collected
    ArtifactTask *head, *tail, *results, *results_tail;
};

// retains immutable program bytes,only the scheduler changes references after collection
Err artifact_retain(Artifact *program){
    if(program){
        if(program->references == SIZE_MAX) return LIMIT_ERROR;
        program->references++;
    }
    return OK;
}

// frees the program when its last job,run or unclaimed result releases it
void artifact_release(Artifact *program){
    if(program && --program->references == 0){
        buffer_free(&program->bytes);
        free(program);
    }
}

// borrows a bounded slice of immutable bytes,keep a reference until enqueue has copied it
Err artifact_chunk(const Artifact *program, uint64_t offset, uint32_t max_bytes, const uint8_t **bytes, size_t *length){
    if(!program) return NOT_FOUND;
    if(!max_bytes || max_bytes > TRANSFER_CHUNK_BYTES || offset > program->bytes.len) return LIMIT_ERROR;
    size_t remaining = program->bytes.len - (size_t)offset;
    *length = remaining < max_bytes ? remaining : max_bytes;
    *bytes = *length ? program->bytes.data + (size_t)offset : NULL;
    return OK;
}

// checks whether the source changed while the helper was reading it
static bool source_same(const struct stat *a, const struct stat *b){
    return a->st_dev == b->st_dev && a->st_ino == b->st_ino && a->st_size == b->st_size &&
           a->st_mtim.tv_sec == b->st_mtim.tv_sec && a->st_mtim.tv_nsec == b->st_mtim.tv_nsec &&
           a->st_ctim.tv_sec == b->st_ctim.tv_sec && a->st_ctim.tv_nsec == b->st_ctim.tv_nsec;
}

// reads and hashes one stable executable,bare names and unreadable paths run directly
static Err load_program(const char *path, ArtifactResult *result){
    if(!strchr(path, '/')) return OK;
    result->stage = ST_SOURCE_OPEN;
    int fd = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    if(fd < 0){
        if(errno == ENOENT || errno == EACCES){
            result->stage = ST_NONE;
            return OK;
        }
        result->saved_errno = errno;
        return IO_ERROR;
    }
    Artifact *program = NULL;
    struct stat before, after;
    Err error = IO_ERROR;
    result->stage = ST_SNAPSHOT_READ;
    if(fstat(fd, &before) < 0) goto done;
    if(!S_ISREG(before.st_mode)){
        error = OK;
        goto done;
    }
    program = calloc(1, sizeof *program);
    if(!program) goto done;
    program->references = 1;
    Sha256 hash;
    sha256_init(&hash);
    uint8_t bytes[TRANSFER_CHUNK_BYTES];
    while(1){
        ssize_t n = read(fd, bytes, sizeof bytes);
        if(n < 0 && errno == EINTR) continue;
        if(n < 0) goto done;
        if(!n) break;
        error = buffer_append(&program->bytes, bytes, (size_t)n);
        if(error != OK) goto done;
        sha256_update(&hash, bytes, (size_t)n);
        error = IO_ERROR;
    }
    if(fstat(fd, &after) < 0) goto done;
    if(!source_same(&before, &after)){
        error = FILE_CHANGED;
        goto done;
    }
    program->ref.size = program->bytes.len;
    program->ref.digest = sha256_finish(&hash);
    const char *base = strrchr(path, '/');
    base = base ? base + 1 : path;
    size_t i = 0;
    for(; base[i] && i < sizeof program->ref.safe_basename - 1; i++){
        unsigned char c = (unsigned char)base[i];
        program->ref.safe_basename[i] = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
            (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' ? (char)c : '_';
    }
    if(!i) program->ref.safe_basename[0] = 'x';
    result->program = program;
    program = NULL;
    error = OK;
done:
    result->saved_errno = error == IO_ERROR ? errno : 0;
    close(fd);
    artifact_release(program);
    if(error == OK) result->stage = ST_NONE;
    return error;
}

// prepares queued files in submission order and wakes the scheduler with each result
static void *file_worker(void *argument){
    ArtifactService *a = argument;
    while(1){
        pthread_mutex_lock(&a->mutex);
        while(!a->head && !a->stopping) pthread_cond_wait(&a->ready, &a->mutex);
        if(!a->head){
            pthread_mutex_unlock(&a->mutex);
            return NULL;
        }
        ArtifactTask *task = a->head;
        a->head = task->next;
        if(!a->head) a->tail = NULL;
        pthread_mutex_unlock(&a->mutex);
        task->result.error = load_program(task->path, &task->result);
        task->next = NULL;
        pthread_mutex_lock(&a->mutex);
        if(a->results_tail) a->results_tail->next = task;
        else a->results = task;
        a->results_tail = task;
        pthread_mutex_unlock(&a->mutex);
        ssize_t n;
        do{
            n = write(a->notify[1], "x", 1);
        }while(n < 0 && errno == EINTR);
    }
}

// starts the file helper,no scheduler storage directory is needed
Err artifact_service_open(ArtifactService **out){
    ArtifactService *a = calloc(1, sizeof *a);
    if(!a) return IO_ERROR;
    if(pthread_mutex_init(&a->mutex, NULL) != 0){
        free(a);
        return IO_ERROR;
    }
    if(pthread_cond_init(&a->ready, NULL) != 0){
        pthread_mutex_destroy(&a->mutex);
        free(a);
        return IO_ERROR;
    }
    a->notify[0] = a->notify[1] = -1;
    if(pipe(a->notify) < 0 || fd_nonblocking_cloexec(a->notify[0]) != OK ||
       fd_nonblocking_cloexec(a->notify[1]) != OK || pthread_create(&a->thread, NULL, file_worker, a) != 0){
        if(a->notify[0] >= 0) close(a->notify[0]);
        if(a->notify[1] >= 0) close(a->notify[1]);
        pthread_cond_destroy(&a->ready);
        pthread_mutex_destroy(&a->mutex);
        free(a);
        return IO_ERROR;
    }
    *out = a;
    return OK;
}

// queues one executable preparation without making the scheduler wait for disk reads
Err artifact_submit(ArtifactService *a, JobId id, const char *path){
    if(strlen(path) >= MAX_PATH_BYTES) return LIMIT_ERROR;
    ArtifactTask *task = calloc(1, sizeof *task);
    if(!task) return IO_ERROR;
    strcpy(task->path, path);
    task->result.job_id = id;
    pthread_mutex_lock(&a->mutex);
    if(a->stopping || a->outstanding >= PENDING_CAPACITY){
        pthread_mutex_unlock(&a->mutex);
        free(task);
        return BUSY;
    }
    if(a->tail) a->tail->next = task;
    else a->head = task;
    a->tail = task;
    a->outstanding++;
    pthread_cond_signal(&a->ready);
    pthread_mutex_unlock(&a->mutex);
    return OK;
}

// gives the event loop the descriptor to watch for completed file preparations
int artifact_notification_fd(const ArtifactService *a){
    return a->notify[0];
}

// transfers one completed result to the scheduler,drain results until would block
Err artifact_take_result(ArtifactService *a, ArtifactResult *out){
    char byte;
    ssize_t n;
    do{
        n = read(a->notify[0], &byte, 1);
    }while(n < 0 && errno == EINTR);
    pthread_mutex_lock(&a->mutex);
    ArtifactTask *task = a->results;
    if(task){
        a->results = task->next;
        if(!a->results) a->results_tail = NULL;
        a->outstanding--;
    }
    pthread_mutex_unlock(&a->mutex);
    if(!task) return WOULD_BLOCK;
    *out = task->result;
    free(task);
    return OK;
}

// releases an unused result,admission clears program when it takes ownership
void artifact_result_free(ArtifactResult *result){
    artifact_release(result->program);
    *result = (ArtifactResult){0};
}

// joins the helper and frees uncollected results,programs already handed out stay valid
void artifact_service_close(ArtifactService *a){
    if(!a) return;
    pthread_mutex_lock(&a->mutex);
    a->stopping = true;
    pthread_cond_signal(&a->ready);
    pthread_mutex_unlock(&a->mutex);
    pthread_join(a->thread, NULL);
    while(a->results){
        ArtifactTask *next = a->results->next;
        artifact_result_free(&a->results->result);
        free(a->results);
        a->results = next;
    }
    close(a->notify[0]);
    close(a->notify[1]);
    pthread_cond_destroy(&a->ready);
    pthread_mutex_destroy(&a->mutex);
    free(a);
}
