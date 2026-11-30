#include "internal.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <unistd.h>

// finds the cache record for these executable bytes
static CacheEntry *find_entry(Cache *c, Digest digest){
    for(CacheEntry *e = c->entries; e; e = e->next){
        if(digest_equal(e->ref.digest, digest)){
            return e;
        }
    }
    return NULL;
}

// checks the cached file and keeps its record alive until cache_unpin
Err cache_lookup_pin(Cache *c, const ArtifactRef *ref, CacheEntry **out){
    CacheEntry *e = find_entry(c, ref->digest);
    struct stat st;
    if(!e || lstat(e->path, &st) < 0 || !S_ISREG(st.st_mode) || st.st_size < 0 ||
       (uint64_t)st.st_size != ref->size || access(e->path, R_OK) < 0){
        return NOT_FOUND;
    }
    if(e->pins == UINT32_MAX){
        return LIMIT_ERROR;
    }
    e->pins++;
    *out = e;
    return OK;
}

// releases the reference held while a job uses this executable
void cache_unpin(CacheEntry *entry){
    if(entry && entry->pins){
        entry->pins--;
    }
}

// records when a job actually starts from this pinned executable
Err cache_started(Cache *c, CacheEntry *entry){
    (void)c;
    return monotonic_now(&entry->last_start);
}

// removes the oldest unused files,keeps running programs and the most recently stored one
Err cache_trim(Cache *c, const Digest *protect){
    while(c->bytes > c->limit){
        CacheEntry **oldest = NULL;
        for(CacheEntry **p = &c->entries; *p; p = &(*p)->next){
            CacheEntry *e = *p;
            if(!e->pins && e != c->newest && !(protect && digest_equal(e->ref.digest, *protect)) &&
               (!oldest || e->last_start < (*oldest)->last_start)){
                oldest = p;
            }
        }
        if(!oldest){
            break;
        }
        CacheEntry *e = *oldest;
        if(unlink(e->path) < 0 && errno != ENOENT){
            return IO_ERROR;
        }
        *oldest = e->next;
        c->bytes -= e->ref.size;
        c->inventory_version++;
        free(e);
    }
    return OK;
}

// closes an incoming file and removes any unfinished copy
static void incoming_clear(CacheIncoming *r){
    if(r->fd >= 0){
        close(r->fd);
    }
    if(r->temporary[0]){
        unlink(r->temporary);
    }
    *r = (CacheIncoming){.fd = -1};
}

// receives one executable in order and publishes it only after size and hash checks
Err cache_receive(Cache *c, const BlobEvent *event){
    CacheIncoming *r = &c->incoming;
    Err error = PROTOCOL_ERROR;
    if(event->type == BLOB_BEGIN){
        if(!event->stream || event->kind != 1 || r->stream == event->stream){
            return PROTOCOL_ERROR;
        }
        if(r->stream){
            return BUSY;
        }
        const char *name = event->ref.safe_basename;
        if(!memchr(name, 0, sizeof event->ref.safe_basename) || !*name || strchr(name, '/') ||
           !strcmp(name, ".") || !strcmp(name, "..")){
            return PROTOCOL_ERROR;
        }
        *r = (CacheIncoming){.fd = -1, .stream = event->stream, .ref = event->ref};
        error = LIMIT_ERROR;
        if(snprintf(r->temporary, sizeof r->temporary, "%s/.part_XXXXXX", c->directory) >= (int)sizeof r->temporary){
            r->temporary[0] = 0;
            goto bad;
        }
        error = IO_ERROR;
        r->fd = mkstemp(r->temporary);
        if(r->fd < 0){
            r->temporary[0] = 0;
            goto bad;
        }
        sha256_init(&r->hash);
        return OK;
    }
    if(!r->stream || r->stream != event->stream){
        return NOT_FOUND;
    }
    if(event->type == BLOB_CHUNK){
        if(event->offset != r->received || event->length > TRANSFER_CHUNK_BYTES ||
           event->length > r->ref.size - r->received || (event->length && !event->bytes)){
            goto bad;
        }
        error = IO_ERROR;
        size_t sent = 0;
        while(sent < event->length){
            ssize_t n = write(r->fd, event->bytes + sent, event->length - sent);
            if(n < 0 && errno == EINTR) continue;
            if(n <= 0) goto bad;
            sent += (size_t)n;
        }
        sha256_update(&r->hash, event->bytes, event->length);
        r->received += event->length;
        return OK;
    }
    if(event->type != BLOB_END || event->total != r->ref.size || r->received != r->ref.size ||
       !digest_equal(event->ref.digest, r->ref.digest) ||
       !digest_equal(sha256_finish(&r->hash), r->ref.digest)){
        goto bad;
    }
    error = IO_ERROR;
    if(fchmod(r->fd, 0555) < 0) goto bad;
    int closed = close(r->fd);
    r->fd = -1;
    if(closed < 0) goto bad;
    CacheEntry *entry = find_entry(c, r->ref.digest);
    bool fresh = entry == NULL;
    if(fresh){
        entry = calloc(1, sizeof *entry);
        if(!entry) goto bad;
        char hex[65];
        digest_hex(r->ref.digest, hex);
        if(snprintf(entry->path, sizeof entry->path, "%s/%.*s-%s", c->directory, 180,
                    r->ref.safe_basename, hex) >= (int)sizeof entry->path){
            free(entry);
            error = LIMIT_ERROR;
            goto bad;
        }
    }
    uint64_t previous = fresh ? 0 : entry->ref.size;
    if(r->ref.size > UINT64_MAX - (c->bytes - previous)){
        if(fresh) free(entry);
        error = LIMIT_ERROR;
        goto bad;
    }
    if(rename(r->temporary, entry->path) < 0){
        if(fresh) free(entry);
        goto bad;
    }
    if(fresh){
        entry->next = c->entries;
        c->entries = entry;
    }
    entry->ref = r->ref;
    c->newest = entry;
    c->bytes = c->bytes - previous + entry->ref.size;
    c->inventory_version++;
    r->temporary[0] = 0;
    incoming_clear(r);
    return cache_trim(c, &entry->ref.digest);
bad:
    incoming_clear(r);
    return error;
}

// discards the partial executable when its transfer is cancelled
void cache_abort_receive(Cache *c, StreamId stream){
    if(stream && c->incoming.stream == stream){
        incoming_clear(&c->incoming);
    }
}

// opens and locks this worker's cache directory
Err cache_open(Cache *c, const char *directory, uint64_t limit){
    *c = (Cache){.lock_fd = -1, .incoming.fd = -1, .limit = limit, .inventory_version = 1};
    if(mkdir(directory, 0700) < 0 && errno != EEXIST){
        return IO_ERROR;
    }
    struct stat st;
    if(lstat(directory, &st) < 0 || !S_ISDIR(st.st_mode) || !realpath(directory, c->directory)){
        return IO_ERROR;
    }
    char path[MAX_PATH_BYTES];
    if(snprintf(path, sizeof path, "%s/.lock", c->directory) >= (int)sizeof path){
        return LIMIT_ERROR;
    }
    c->lock_fd = open(path, O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600);
    if(c->lock_fd < 0) return IO_ERROR;
    if(flock(c->lock_fd, LOCK_EX | LOCK_NB) < 0){
        cache_close(c);
        return BUSY;
    }
    return OK;
}

// inventory reporting is still waiting for the worker registration feature
Err cache_inventory(const Cache *c, DigestVector *out){
    (void)c;
    *out = (DigestVector){0};
    return OK;
}

// frees the cache records and partial transfer,stored executables stay on disk
void cache_close(Cache *c){
    if(c->incoming.stream) incoming_clear(&c->incoming);
    while(c->entries){
        CacheEntry *next = c->entries->next;
        free(c->entries);
        c->entries = next;
    }
    if(c->lock_fd >= 0) close(c->lock_fd);
    *c = (Cache){.lock_fd = -1, .incoming.fd = -1};
}
