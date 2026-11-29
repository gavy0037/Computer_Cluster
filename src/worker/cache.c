#include "internal.h"
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <unistd.h>

struct CacheIncoming {
    bool used;                     // Whether this slot currently holds an active incoming executable transfer
    StreamId stream;               // Wire stream ID of the executable transfer
    RunKey run;                    // Execution receiving this executable, used to reject stale transfers
    ArtifactRef ref;               // Declared SHA-256 hash, byte length, and safe basename of the executable
    uint64_t received;             // Number of bytes written so far, used to validate chunk offsets
    int fd;                        // Open temporary file descriptor receiving incoming bytes
    char temporary[MAX_PATH_BYTES];// Path of the temporary file before validation and publication into cache
    Sha256 hash;                   // Incremental SHA-256 state updated as executable chunks arrive
};

static bool cache_stat_same(const struct stat *a, const struct stat *b)
{
#ifdef __APPLE__
    bool time = a->st_mtimespec.tv_sec == b->st_mtimespec.tv_sec &&
                a->st_mtimespec.tv_nsec == b->st_mtimespec.tv_nsec &&
                a->st_ctimespec.tv_sec == b->st_ctimespec.tv_sec &&
                a->st_ctimespec.tv_nsec == b->st_ctimespec.tv_nsec;
#else
    bool time = a->st_mtim.tv_sec == b->st_mtim.tv_sec &&
                a->st_mtim.tv_nsec == b->st_mtim.tv_nsec &&
                a->st_ctim.tv_sec == b->st_ctim.tv_sec && a->st_ctim.tv_nsec == b->st_ctim.tv_nsec;
#endif
    return time && a->st_dev == b->st_dev && a->st_ino == b->st_ino && a->st_size == b->st_size;
}

static Err cache_entry_slot(Cache *c, size_t *out){
    for (size_t i = 0; i < c->count; i++) {
        if (!c->entries[i].path[0] && !c->entries[i].pins) {
            *out = i;
            return OK;
        }
    }
    if (c->count == c->cap) {
        size_t next = c->cap ? c->cap * 2 : 16;
        if (next < c->cap || next > SIZE_MAX / sizeof(CacheEntry)) {
            return LIMIT_ERROR;
        }
        void *p = realloc(c->entries, next * sizeof(CacheEntry));
        if (!p) {
            return IO_ERROR;
        }
        c->entries = p;
        c->cap = next;
    }
    *out = c->count++;
    memset(&c->entries[*out], 0, sizeof(CacheEntry));
    return OK;
}

static Err cache_metadata(Cache *c){
    (void)c;
    return OK;
}

Err cache_lookup_pin(Cache *c, const ArtifactRef *ref, CacheLease *out){
    for (size_t i = 0; i < c->count; i++) {
        CacheEntry *e = &c->entries[i];
        if (!e->path[0] || !digest_equal(e->ref.digest, ref->digest)) {
            continue;
        }
        struct stat st;
        if (lstat(e->path, &st) < 0 || !S_ISREG(st.st_mode) || st.st_size < 0 ||(uint64_t)st.st_size != ref->size || !cache_stat_same(&st, &e->verified)) {
            return NOT_FOUND;
        }
        if (e->pins == UINT32_MAX) {
            return LIMIT_ERROR;
        }
        e->pins++;
        *out = (CacheLease){i, ref->digest};
        return OK;
    }
    return NOT_FOUND;
}

void cache_unpin(Cache *c, CacheLease lease){

    if (lease.index >= c->count) {
        return;
    }
    CacheEntry *e = &c->entries[lease.index];

    if (digest_equal(e->ref.digest, lease.digest) && e->pins) {
        e->pins--;
    }
}

Err cache_started(Cache *c, CacheLease lease){
    (void)c;
    (void)lease;
    return OK;
}

Err cache_trim(Cache *c, const Digest *protect)
{
    for (size_t i = 0; i < c->count; i++) {
        CacheEntry *entry = &c->entries[i];
        if (!entry->path[0] || entry->pins ||
            (protect && digest_equal(entry->ref.digest, *protect))) {
            continue;
        }
        if (unlink(entry->path) < 0 && errno != ENOENT) {
            return IO_ERROR;
        }
        c->bytes -= entry->ref.size;
        entry->path[0] = '\0';
        c->inventory_version++;
    }
    return OK;
}

static CacheIncoming *incoming_find(Cache *c, StreamId stream)
{
    for (size_t i = 0; i < c->incoming_count; i++) {
        if (c->incoming[i].used && c->incoming[i].stream == stream) {
            return &c->incoming[i];
        }
    }
    return NULL;
}

static void incoming_clear(CacheIncoming *r)
{
    if (r->fd >= 0) {
        close(r->fd);
    }
    if (r->temporary[0]) {
        unlink(r->temporary);
    }
    *r = (CacheIncoming){.fd = -1};
}

Err cache_receive(Cache *c, const BlobEvent *event)
{
    CacheIncoming *r = incoming_find(c, event->stream);

    if (event->type == BLOB_BEGIN) {
        if (r || event->kind != 1) {
            return PROTOCOL_ERROR;
        }
        size_t index = 0;
        while (index < c->incoming_count && c->incoming[index].used) {
            index++;
        }

        if (index == c->incoming_count) {
            if (c->incoming_count == c->incoming_cap) {
                size_t next = c->incoming_cap ? c->incoming_cap * 2 : 4;
                if (next < c->incoming_cap || next > SIZE_MAX / sizeof(CacheIncoming)) {
                    return LIMIT_ERROR;
                }
                void *p = realloc(c->incoming, next * sizeof(CacheIncoming));
                if (!p) {
                    return IO_ERROR;
                }
                c->incoming = p;
                c->incoming_cap = next;
            }
            c->incoming_count++;
        }
        r = &c->incoming[index];
        *r = (CacheIncoming){
            .used = true, .fd = -1, .stream = event->stream, .run = event->run, .ref = event->ref};
        if (snprintf(r->temporary, sizeof r->temporary, "%s/.part_XXXXXX", c->directory) >=
            (int)sizeof r->temporary) {
            incoming_clear(r);
            return LIMIT_ERROR;
        }
        r->fd = mkstemp(r->temporary);
        if (r->fd < 0) {
            incoming_clear(r);
            return IO_ERROR;
        }
        sha256_init(&r->hash);
        return OK;
    }
    if (!r) {
        return NOT_FOUND;
    }
    if (event->type == BLOB_CHUNK) {
        if (event->offset != r->received || event->length > TRANSFER_CHUNK_BYTES ||
            event->length > r->ref.size - r->received) {
            return PROTOCOL_ERROR;
        }
        size_t sent = 0;
        while (sent < event->length) {
            ssize_t n = write(r->fd, event->bytes + sent, event->length - sent);
            if (n < 0 && errno == EINTR) {
                continue;
            }
            if (n <= 0) {
                incoming_clear(r);
                return IO_ERROR;
            }
            sent += (size_t)n;
        }
        sha256_update(&r->hash, event->bytes, event->length);

        r->received += event->length;
        return OK;
    }
    if (event->type != BLOB_END) {
        return PROTOCOL_ERROR;
    }
    if (event->total != r->ref.size || r->received != r->ref.size ||
        !digest_equal(event->ref.digest, r->ref.digest)) {
        incoming_clear(r);
        return PROTOCOL_ERROR;
    }
    Digest actual = sha256_finish(&r->hash);

    if (!digest_equal(actual, r->ref.digest)) {
        incoming_clear(r);
        return PROTOCOL_ERROR;
    }
    if (fchmod(r->fd, 0555) < 0) {
        incoming_clear(r);
        return IO_ERROR;
    }
    if (close(r->fd) < 0) {
        r->fd = -1;
        incoming_clear(r);
        return IO_ERROR;
    }
    r->fd = -1;
    char hex[65], final[MAX_PATH_BYTES];
    digest_hex(actual, hex);
    if (snprintf(final, sizeof final, "%s/%.*s-%s", c->directory, 180, r->ref.safe_basename, hex) >=
        (int)sizeof final) {
        incoming_clear(r);
        return LIMIT_ERROR;
    }
    size_t index = SIZE_MAX;
    for (size_t i = 0; i < c->count; i++) {
        if (c->entries[i].path[0] && digest_equal(c->entries[i].ref.digest, actual)) {
            index = i;
        }
    }
    bool fresh = index == SIZE_MAX;
    if (fresh) {
        Err e = cache_entry_slot(c, &index);
        if (e != OK) {
            incoming_clear(r);
            return e;
        }
    }
    if (!fresh) {
        strcpy(final, c->entries[index].path);
    }
    if (r->ref.size > UINT64_MAX - c->bytes) {
        incoming_clear(r);
        return LIMIT_ERROR;
    }
    if (rename(r->temporary, final) < 0) {
        incoming_clear(r);
        return IO_ERROR;
    }
    r->temporary[0] = 0;
    CacheEntry *e = &c->entries[index];
    if (!fresh) {
        c->bytes -= e->ref.size;
    }
    uint32_t pins = e->pins;
    uint64_t used = e->last_start;
    *e = (CacheEntry){.ref = r->ref, .pins = pins, .last_start = used};
    strcpy(e->path, final);
    if (lstat(final, &e->verified) < 0) {
        incoming_clear(r);
        return IO_ERROR;
    }
    c->bytes += e->ref.size;
    c->inventory_version++;
    incoming_clear(r);
    Err trimmed = cache_trim(c, &actual);
    if (trimmed != OK && trimmed != BUSY) {
        return trimmed;
    }
    return cache_metadata(c);
}

void cache_abort_receive(Cache *c, StreamId stream)
{
    CacheIncoming *r = incoming_find(c, stream);
    if (r) {
        incoming_clear(r);
    }
}

Err cache_open(Cache *c, const char *directory, uint64_t limit)
{
    *c = (Cache){.lock_fd = -1, .limit = limit, .inventory_version = 1};
    if (mkdir(directory, 0700) < 0 && errno != EEXIST) {
        return IO_ERROR;
    }
    struct stat st;
    if (lstat(directory, &st) < 0 || !S_ISDIR(st.st_mode) || st.st_uid != geteuid() ||
        (st.st_mode & 022)) {
        return IO_ERROR;
    }
    if (!realpath(directory, c->directory)) {
        return IO_ERROR;
    }
    char path[MAX_PATH_BYTES];
    if (snprintf(path, sizeof path, "%s/.lock", c->directory) >= (int)sizeof path) {
        return LIMIT_ERROR;
    }
    c->lock_fd = open(path, O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (c->lock_fd < 0) {
        return IO_ERROR;
    }
    if (flock(c->lock_fd, LOCK_EX | LOCK_NB) < 0) {
        cache_close(c);
        return BUSY;
    }
    return OK;
}

Err cache_inventory(const Cache *c, DigestVector *out)
{
    (void)c;
    *out = (DigestVector){0};
    return OK;
}

void cache_close(Cache *c)
{
    for (size_t i = 0; i < c->incoming_count; i++) {
        if (c->incoming[i].used) {
            incoming_clear(&c->incoming[i]);
        }
    }
    free(c->incoming);
    free(c->entries);
    if (c->lock_fd >= 0) {
        close(c->lock_fd);
    }
    *c = (Cache){.lock_fd = -1};
}



