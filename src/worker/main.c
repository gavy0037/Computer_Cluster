#include "internal.h"
#include <errno.h>
#include <poll.h>
#include <pwd.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static volatile sig_atomic_t drain_requested, terminated;

static void on_signal(int number){
    if(number == SIGINT) drain_requested = 1; // ctrl+c drains exactly like typing drain
    else terminated = 1;
}

static bool parse_number(const char *s, bool positive, uint64_t max, uint64_t *out){
    char *end;
    if(!*s || *s == '-') return false;
    errno = 0;
    unsigned long long v = strtoull(s, &end, 10);
    if(errno || *end || v > max || (positive && !v)) return false;
    *out = v;
    return true;
}

// ./worker [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]
static bool parse_options(Worker *w, int argc, char **argv){
    int i = 1;
    uint64_t v;
    unsigned seen = 0;
    if(i < argc && argv[i][0] != '-'){
        if(i + 1 >= argc || strlen(argv[i]) >= sizeof w->fallback.ip || !parse_number(argv[i + 1], true, 65535, &v)) return false;
        strcpy(w->fallback.ip, argv[i]);
        w->fallback.port = (uint16_t)v;
        w->has_fallback = true;
        i += 2;
    }
    for(; i < argc; i += 2){
        if(i + 1 >= argc) return false;
        const char *f = argv[i];
        if(!strcmp(f, "-cores") && parse_number(argv[i + 1], true, UINT32_MAX, &v)){
            w->capacity.cores = (uint32_t)v;
            seen |= 1;
        }else if(!strcmp(f, "-ram") && parse_number(argv[i + 1], true, UINT64_MAX / BYTES_PER_MIB, &v)){
            w->capacity.ram_bytes = v * BYTES_PER_MIB;
            seen |= 2;
        }else if(!strcmp(f, "-gpu") && parse_number(argv[i + 1], false, UINT32_MAX, &v)){
            w->capacity.gpus = (uint32_t)v;
        }else if(!strcmp(f, "-discovery-port") && parse_number(argv[i + 1], true, 65535, &v)){
            w->discovery_port = (uint16_t)v;
        }else{
            return false;
        }
    }
    return seen == 3;
}

// sends the full list of cached hashes,after registration and after every eviction
static void send_inventory(Worker *w){
    DigestVector v;
    if(cache_inventory(&w->cache, &v) != OK) return;
    Message m = {.type = CACHE_ITEMS};
    Err e = put_u32(&m.payload, (uint32_t)v.len);
    for(size_t i = 0; e == OK && i < v.len; i++) e = put_raw(&m.payload, v.data[i].bytes, DIGEST_BYTES);
    if(e == OK && net_enqueue(&w->io, &m, TX_CONTROL) == OK) w->sent_inventory = w->cache.inventory_version;
    frame_free(&m);
    free(v.data);
}

// cpu load,running count and live telemetry of every running job
static void send_heartbeat(Worker *w){
    uint32_t live = 0;
    for(Run *r = w->runs; r; r = r->next){
        if(r->pid > 0 && !r->reaped) live++;
    }
    Message m = {.type = HEARTBEAT};
    Err e = put_u32(&m.payload, platform_cpu_load(w->capacity.cores));
    if(e == OK) e = put_u32(&m.payload, live);
    for(Run *r = w->runs; e == OK && r; r = r->next){
        if(r->pid > 0 && !r->reaped) e = put_telemetry(&m.payload, &r->telemetry);
    }
    if(e == OK) net_enqueue(&w->io, &m, TX_CONTROL);
    frame_free(&m);
}

// blob frames: executables go to the cache,checkpoints are kept until their assignment
static Err on_blob(Worker *w, Frame *f, Reader *r){
    BlobEvent ev = {.type = f->type, .stream = get_u64(r)};
    if(f->type == BLOB_BEGIN){
        ev.kind = get_u16(r);
        ev.run = get_run(r);
        Err e = get_artifact(r, &ev.ref);
        if(e == OK) e = reader_done(r);
        if(e != OK) return e;
        if(ev.kind == BLOB_CHECKPOINT){
            if(!ev.stream || ev.ref.size > CHECKPOINT_LIMIT) return PROTOCOL_ERROR;
            buffer_free(&w->restore);
            w->restore_stream = ev.stream;
            w->restore_run = ev.run;
            w->restore_ready = false;
            return OK;
        }
        return cache_receive(&w->cache, &ev) == OK ? OK : PROTOCOL_ERROR;
    }
    Buffer bytes = {0};
    if(f->type == BLOB_CHUNK){
        ev.offset = get_u64(r);
        if(get_bytes(r, &bytes, TRANSFER_CHUNK_BYTES) != OK || reader_done(r) != OK){
            buffer_free(&bytes);
            return PROTOCOL_ERROR;
        }
        ev.bytes = bytes.data;
        ev.length = bytes.len;
    }else{
        ev.total = get_u64(r);
        get_raw(r, ev.ref.digest.bytes, DIGEST_BYTES);
        if(reader_done(r) != OK) return PROTOCOL_ERROR;
    }
    Err e = OK;
    if(ev.stream && ev.stream == w->restore_stream){
        if(f->type == BLOB_CHUNK){
            if(ev.offset != w->restore.len || w->restore.len + ev.length > CHECKPOINT_LIMIT) e = PROTOCOL_ERROR;
            else e = buffer_append(&w->restore, ev.bytes, ev.length);
        }else{
            w->restore_ready = ev.total == w->restore.len;
            w->restore_stream = 0;
        }
    }else{
        e = cache_receive(&w->cache, &ev);
        if(e != OK) log_line(&w->log, "WORKER", w->id, "Executable transfer rejected (hash mismatch or cache I/O error)");
        e = OK; // the job then reports a cache miss instead of dropping the session
    }
    buffer_free(&bytes);
    return e;
}

static Err on_frame(void *context, Connection *c, Frame *f){
    Worker *w = context;
    (void)c;
    Reader r = {.data = f->payload.data, .len = f->payload.len};
    switch(f->type){
    case REGISTER_OK: {
        w->id = get_u64(&r);
        if(reader_done(&r) != OK) return PROTOCOL_ERROR;
        w->cache.worker_id = w->id;
        log_line(&w->log, "WORKER", w->id, "Registered successfully. ID: %llu. Capacity: %u Cores, %lluMB RAM, %u GPU.",
                 (unsigned long long)w->id, w->capacity.cores,
                 (unsigned long long)(w->capacity.ram_bytes / BYTES_PER_MIB), w->capacity.gpus);
        log_line(&w->log, "WORKER", w->id, "Heartbeat active. Waiting for jobs...");
        send_inventory(w);
        return OK;
    }
    case ASSIGN: {
        RunKey key = get_run(&r);
        JobSpec spec = {0};
        Err e = get_spec(&r, &spec);
        if(e == OK) e = reader_done(&r);
        if(e != OK){
            job_spec_free(&spec);
            return PROTOCOL_ERROR;
        }
        if(run_find(w, key)){
            job_spec_free(&spec);
            return OK; // duplicate after a cache miss retransfer
        }
        log_line(&w->log, "WORKER", w->id, "Job %llu ASSIGNED, forking... (%s)",
                 (unsigned long long)key.job_id, spec.original_command);
        run_start(w, key, &spec);
        job_spec_free(&spec);
        return OK;
    }
    case STOP: {
        RunKey key = get_run(&r);
        StopReason why = (StopReason)get_u16(&r);
        if(reader_done(&r) != OK || why < STOP_CANCEL || why > RESOURCE_LIMIT) return PROTOCOL_ERROR;
        Run *run = run_find(w, key);
        if(run) run_stop(w, run, why);
        return OK;
    }
    case BLOB_BEGIN:
    case BLOB_CHUNK:
    case BLOB_END:
        return on_blob(w, f, &r);
    case MSG_ERROR: {
        ErrorDetail d = {0};
        get_status(&r, &d);
        log_line(&w->log, "WORKER", w->id, "Scheduler error: %s", d.text);
        return OK;
    }
    default:
        return PROTOCOL_ERROR;
    }
}

// reads "drain" lines from stdin,eof disables stdin polling
static void stdin_commands(bool *enabled){
    static char line[256];
    static size_t used;
    char input[256];
    ssize_t n = read(STDIN_FILENO, input, sizeof input);
    if(n <= 0){
        if(!n || errno != EINTR) *enabled = false;
        return;
    }
    for(ssize_t i = 0; i < n; i++){
        if(input[i] == '\n'){
            if(used && line[used - 1] == '\r') used--;
            line[used] = 0;
            if(!strcmp(line, "drain")) drain_requested = 1;
            else if(used) fprintf(stderr, "Local command must be: drain\n");
            used = 0;
        }else if(used + 1 < sizeof line){
            line[used++] = input[i];
        }
    }
}

int main(int argc, char **argv){
    Worker w = {.io.fd = -1, .io.closed = true, .discovery_port = 9999};
    if(!parse_options(&w, argc, argv)){
        fprintf(stderr, "Usage: ./worker [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]\n");
        return 1;
    }
    log_init(&w.log);
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);
    HardwareInfo hw;
    if(platform_hardware(&hw) == OK){
        if(w.capacity.cores > hw.cores){
            log_line(&w.log, "WORKER", 0, "WARNING: Clamping cores from %u to %u (physical capacity).", w.capacity.cores, hw.cores);
            w.capacity.cores = hw.cores;
        }
        uint64_t real = hw.ram_bytes / BYTES_PER_MIB * BYTES_PER_MIB;
        if(w.capacity.ram_bytes > real){
            log_line(&w.log, "WORKER", 0, "WARNING: Clamping RAM from %lluMB to %lluMB (physical capacity).",
                     (unsigned long long)(w.capacity.ram_bytes / BYTES_PER_MIB), (unsigned long long)(real / BYTES_PER_MIB));
            w.capacity.ram_bytes = real;
        }
    }
    w.root = geteuid() == 0;
    if(w.root){
        struct passwd *nobody = getpwnam("nobody");
        if(!nobody || nobody->pw_uid == 0){
            log_line(&w.log, "WORKER", 0, "ERROR: No unprivileged nobody account; refusing to run jobs as root.");
            log_close(&w.log);
            return 1;
        }
        w.nobody_uid = nobody->pw_uid;
        w.nobody_gid = nobody->pw_gid;
    }else{
        log_line(&w.log, "WORKER", 0, "WARNING: Worker is not root; jobs run without privilege-dropping or chown. Use sudo for isolation.");
    }
    const char *dir = getenv("CLUSTER_CACHE_DIR");
    const char *mb = getenv("CLUSTER_CACHE_SIZE_MB");
    uint64_t limit_mb = 512;
    if(mb && !parse_number(mb, true, UINT64_MAX / BYTES_PER_MIB, &limit_mb)) limit_mb = 512;
    Err e = cache_open(&w.cache, dir && *dir ? dir : "cache", limit_mb * BYTES_PER_MIB);
    w.cache.log = &w.log;
    if(e == OK) e = cache_scan(&w.cache);
    if(e != OK){
        log_line(&w.log, "WORKER", 0, "ERROR: cannot use cache directory %s (in use by another worker?)", dir ? dir : "cache");
        log_close(&w.log);
        return 1;
    }
    log_line(&w.log, "WORKER", 0, "Cache: %s (limit %lluMB)", w.cache.directory, (unsigned long long)limit_mb);
    bool stdin_on = true;
    int status = 0;
    while(!terminated){
        log_line(&w.log, "WORKER", 0, "Looking for scheduler via UDP discovery (port %u)...", w.discovery_port);
        log_pump(&w.log);
        Endpoint at;
        e = find_scheduler(w.discovery_port, w.has_fallback ? &w.fallback : NULL, &at);
        if(terminated) break;
        if(e == OK_ALREADY) log_line(&w.log, "WORKER", 0, "No discovery reply, using fallback %s:%u.", at.ip, at.port);
        else if(e == OK) log_line(&w.log, "WORKER", 0, "Scheduler found at %s:%u.", at.ip, at.port);
        else{
            log_line(&w.log, "WORKER", 0, "ERROR: Discovery failed after 3 attempts; no fallback address.");
            status = 1;
            break;
        }
        log_line(&w.log, "WORKER", 0, "Connecting to scheduler at %s:%u...", at.ip, at.port);
        e = tcp_connect(at, &w.io, 4u << 20);
        if(e != OK && e != WOULD_BLOCK){
            log_line(&w.log, "WORKER", 0, "ERROR: Cannot connect to %s:%u.", at.ip, at.port);
            poll(NULL, 0, 1000);
            continue;
        }
        w.id = 0;
        w.cache.worker_id = 0;
        w.drain_sent = false;
        Message m = {.type = WORKER_REGISTER};
        if(put_resource(&m.payload, w.capacity) == OK) net_enqueue(&w.io, &m, TX_CONTROL);
        frame_free(&m);
        uint64_t now = 0;
        monotonic_now(&now);
        w.next_heartbeat = deadline_after(now, 2 * NS_PER_SECOND);
        bool leave = false;
        while(!w.io.closed && !terminated && !leave){
            struct pollfd fds[3] = {
                {.fd = w.io.fd, .events = (short)connection_events(&w.io)},
                {.fd = stdin_on ? STDIN_FILENO : -1, .events = POLLIN},
                {.fd = w.log.pending.len ? STDOUT_FILENO : -1, .events = POLLOUT},
            };
            if(poll(fds, 3, 100) < 0 && errno != EINTR) break;
            if(fds[0].revents && connection_service(&w.io, fds[0].revents, on_frame, &w) != OK) break;
            if(fds[1].revents & POLLNVAL) stdin_on = false;
            else if(fds[1].revents) stdin_commands(&stdin_on);
            monotonic_now(&now);
            if(w.id && drain_requested && !w.draining){
                w.draining = true;
                log_line(&w.log, "WORKER", w.id, "ALIVE -> DRAINING. Draining initiated locally.");
                Message d = {.type = DRAIN_BEGIN};
                net_enqueue(&w.io, &d, TX_CONTROL);
            }
            if(w.id){
                runs_tick(&w, now);
                if(w.cache.inventory_version != w.sent_inventory) send_inventory(&w);
                if(now >= w.next_heartbeat){
                    send_heartbeat(&w);
                    w.next_heartbeat = deadline_after(now, 2 * NS_PER_SECOND);
                }
                if(w.draining && !w.runs && !w.drain_sent){
                    Message d = {.type = DRAIN_DONE};
                    if(net_enqueue(&w.io, &d, TX_CONTROL) == OK) w.drain_sent = true;
                }
                if(w.drain_sent && !(w.io.output.len - w.io.sent)) leave = true;
            }
            if(!w.io.closed && flush_tx(&w.io) != OK) break;
            log_pump(&w.log);
        }
        connection_close(&w.io, DISCONNECTED);
        if(leave){
            log_line(&w.log, "WORKER", w.id, "Drain complete (0 active jobs). Exiting gracefully.");
            break;
        }
        if(terminated) break;
        log_line(&w.log, "WORKER", w.id, "Scheduler connection lost; killing active jobs, then rediscovering and registering with a new ID.");
        runs_kill_all(&w);
        if(w.draining){
            log_line(&w.log, "WORKER", w.id, "Drain complete (0 active jobs). Exiting gracefully.");
            break;
        }
    }
    runs_kill_all(&w);
    cache_close(&w.cache);
    while(log_close(&w.log) == WOULD_BLOCK) poll(NULL, 0, 10);
    return status;
}
