#include "internal.h"
#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define PEER_QUEUE_LIMIT (512u * 1024u * 1024u) // max bytes we let pile up waiting to be sent to ONE peer

// gets set to 1 when somebody hits ctrl+c or kills us. the main loop checks it and then quits 
static volatile sig_atomic_t terminated;

static void on_signal(int number){
    (void)number;
    terminated = 1;
}

// turns a string like "8080" into a port number. junk or anything outside 1-65535 = false
static bool parse_port(const char *s, uint16_t *out){
    char *end;
    errno = 0;
    long v = strtol(s, &end, 10);
    if(errno || *end || v < 1 || v > 65535) return false;
    *out = (uint16_t)v;
    return true;
}

// every single frame that comes in ends up here. we figure out who sent it a worker, a client thats logged in, or a brand new connection
static Err on_frame(void *context, Connection *c, Frame *f){
    Scheduler *s = context;
    Peer *p = (Peer *)c; // io is the 1st thing inside Peer so the Connection pointer is also the Peer pointer. sneaky but it works
    uint64_t now = 0;
    monotonic_now(&now);
    // already registered as a worker? then its a worker message
    if(p->worker) return worker_message(s, p, f, now);
    // already logged in? then its a client command (his handler in session.c, it ends up in handle_command)
    if(p->user[0]) return scheduler_client_message(p, c, f);
    // brand new connection, the 1st frame tells us what it is. workers say WORKER_REGISTER...
    if(f->type == WORKER_REGISTER) return worker_register(s, p, f, now);
    return scheduler_client_login(p, c, f); // ...otherwise it has to be a client login (session.c drops anything else)
}

// grabs the new connections waiting on the listen socket. max 64 per loop so we cant get stuck here forever
static void accept_peers(Scheduler *s){
    for(int i = 0; i < 64; i++){
        int fd = accept(s->listen_fd, NULL, NULL);
        if(fd < 0) return;
        Peer *p = calloc(1, sizeof *p);
        if(!p || fd_nonblocking_cloexec(fd) != OK){
            free(p);
            close(fd);
            continue;
        }
        // peer needs to know its scheduler cuz session.c logs thru it
        p->scheduler = s;
        connection_init(&p->io, fd, PEER_QUEUE_LIMIT);
        p->next = s->clients;
        s->clients = p;
    }
}

// throws away peers whose connection got closed. we do this at the very end of the loop so no handler is still using a peer when it gets freed
static void reap_peers(Scheduler *s){
    for(Peer **pp = &s->clients; *pp;){
        Peer *p = *pp;
        if(!p->io.closed){
            pp = &p->next;
            continue;
        }
        *pp = p->next;
        // if it was a worker tell the scheduler its gone (its jobs stay as they are, the heartbeat timeout decides later what to do)
        if(p->worker) worker_detach(s, p->worker);
        else if(p->user[0]) log_line(&s->log, "SCHEDULER", 0, "Client '%s' disconnected", p->user);
        free(p);
    }
}

// at shutdown we free all the jobs and workers, so asan/valgrind dont complain abuot leaks
static void free_state(Scheduler *s){
    for(size_t i = 0; i < s->job_count; i++){
        Job *j = s->jobs[i];
        artifact_release(j->program);
        artifact_release(j->run_program);
        buffer_free(&j->output);
        buffer_free(&j->checkpoint);
        buffer_free(&j->incoming);
        job_spec_free(&j->spec);
        free(j);
    }
    free(s->jobs);
    for(size_t i = 0; i < s->cron_count; i++){
        free(s->crons[i]->request.binary);
        free(s->crons[i]);
    }
    free(s->crons);
    for(size_t i = 0; i < s->worker_count; i++){
        free(s->workers[i]->cached);
        free(s->workers[i]);
    }
    free(s->workers);
}

int main(int argc, char **argv){
    // -1 for the fds just means "not opened yet"
    Scheduler s = {.listen_fd = -1, .discovery_fd = -1};
    uint16_t discovery_port = 9999;
    // usage: ./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]. anything else prints the usage and quits
    if((argc != 3 && argc != 5) || !parse_port(argv[1], &s.port) ||
       (strcmp(argv[2], "FIFO") && strcmp(argv[2], "PRIORITY")) ||
       (argc == 5 && (strcmp(argv[3], "-discovery-port") || !parse_port(argv[4], &discovery_port)))){
        fprintf(stderr, "Usage: ./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]\n");
        return 1;
    }
    // PRIORITY mode = priorities + aging matter. FIFO = just first come first served
    s.priority = !strcmp(argv[2], "PRIORITY");
    // ignore SIGPIPE so writing to a dead socket gives us an error instead of killing the whole scheduler
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);
    // remember the folder we started in, relative exe paths get resolved from here
    if(!getcwd(s.startup_cwd, sizeof s.startup_cwd) || log_init(&s.log) != OK ||
       artifact_service_open(&s.artifacts) != OK){
        fprintf(stderr, "scheduler: startup failed\n");
        return 1;
    }
    if(tcp_listen(s.port, &s.listen_fd) != OK){
        fprintf(stderr, "scheduler: cannot listen on TCP port %u\n", s.port);
        return 1;
    }
    log_line(&s.log, "SCHEDULER", 0, "Started on port %u. Algorithm: %s", s.port, argv[2]);
    if(discovery_responder_open(discovery_port, &s.discovery_fd) == OK){
        log_line(&s.log, "SCHEDULER", 0, "Discovery responder listening on UDP port %u.", discovery_port);
    }else{
        log_line(&s.log, "SCHEDULER", 0, "WARNING: cannot open UDP discovery port %u; fallback addresses only.", discovery_port);
    }
    log_line(&s.log, "SCHEDULER", 0, "Listening for incoming connections...");
    // the poll list: slot 0 = new tcp connections, 1 = udp discovery, 2 = the file reader thread, 3 = stdout (only if theres log text to print), then 1 slot per peer
    struct pollfd *fds = NULL;
    size_t cap = 0;
    // MAIN LOOP. each turn: wait for something to happen, handle it, run the scheduler, send stuff out
    while(!terminated){
        size_t peers = 0;
        for(Peer *p = s.clients; p; p = p->next) peers++;
        if(peers + 4 > cap){
            cap = (peers + 4) * 2;
            struct pollfd *next = realloc(fds, cap * sizeof *fds);
            if(!next) break;
            fds = next;
        }
        fds[0] = (struct pollfd){.fd = s.listen_fd, .events = POLLIN};
        fds[1] = (struct pollfd){.fd = s.discovery_fd, .events = POLLIN};
        fds[2] = (struct pollfd){.fd = artifact_notification_fd(s.artifacts), .events = POLLIN};
        fds[3] = (struct pollfd){.fd = s.log.pending.len ? STDOUT_FILENO : -1, .events = POLLOUT};
        size_t n = 4;
        for(Peer *p = s.clients; p; p = p->next) fds[n++] = (struct pollfd){.fd = p->io.fd, .events = (short)connection_events(&p->io)};
        // wait max 100ms. so the timers and scheduler passes below still run even when nobody sends anything
        if(poll(fds, n, 100) < 0 && errno != EINTR) break;
        uint64_t now = 0;
        monotonic_now(&now);
        // somebody asked "where is the scheduler?" over udp, so we answer with our tcp port
        if(fds[1].revents & POLLIN) discovery_respond(s.discovery_fd, s.port);
        // the file reader thread finished reading an exe, hand the result to its job
        if(fds[2].revents & POLLIN){
            ArtifactResult result;
            while(artifact_take_result(s.artifacts, &result) == OK) admission_complete(&s, &result, now);
        }
        n = 4;
        // now go thru every peer that has something to read or write
        for(Peer *p = s.clients; p; p = p->next, n++){
            // skip peers that are closed, or were added after poll() (they dont have a slot yet)
            if(fds[n].fd != p->io.fd || !fds[n].revents || p->io.closed) continue;
            Err e = connection_service(&p->io, fds[n].revents, on_frame, &s);
            if(e != OK) connection_close(&p->io, e);
        }
        if(fds[0].revents & POLLIN) accept_peers(&s);
        // check if any worker was quiet for too long (SUSPECTED / DEAD)
        worker_timers(&s, now);
        cron_tick(&s, now);
        // run the scheduler when something changed, and at least once every second no matter what
        if(s.scheduling_requested || now - s.last_pass >= NS_PER_SECOND) schedule_pass(&s, now);
        // push out whatever we queued up for each peer
        for(Peer *p = s.clients; p; p = p->next){
            if(!p->io.closed && flush_tx(&p->io) != OK) connection_close(&p->io, DISCONNECTED);
        }
        reap_peers(&s);
        // print any log lines that are waiting (stdout is non blocking so this wont hang us)
        log_pump(&s.log);
    }
    // from here we are shutting down
    s.stopping = true;
    log_line(&s.log, "SCHEDULER", 0, "Shutting down; workers will terminate their active jobs on disconnect.");
    for(Peer *p = s.clients; p; p = p->next) connection_close(&p->io, DISCONNECTED);
    reap_peers(&s);
    free_state(&s);
    artifact_service_close(s.artifacts);
    free(fds);
    while(log_close(&s.log) == WOULD_BLOCK) poll(NULL, 0, 10);
    return 0;
}
