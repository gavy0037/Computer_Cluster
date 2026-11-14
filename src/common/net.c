#include "net.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <poll.h>
#include <stdlib.h>

Err fd_nonblocking_cloexec(int fd){
    int flags = fcntl(fd, F_GETFL);
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        return IO_ERROR;
    }
    flags = fcntl(fd, F_GETFD);
    return flags < 0 || fcntl(fd, F_SETFD, flags | FD_CLOEXEC) < 0 ? IO_ERROR : OK;
}


Err random_bytes(void *out, size_t n){
    int fd = open("/dev/urandom", O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        return IO_ERROR;
    }
    size_t done = 0;
    while (done < n) {
        ssize_t k = read(fd, (uint8_t *)out + done, n - done);
        if (k < 0 && errno == EINTR) {
            continue;
        }
        if (k <= 0) {
            close(fd);
            return IO_ERROR;
        }
        done += (size_t)k;
    }
    close(fd);
    return OK;
}

void connection_init(Connection *c, int fd, size_t limit){
    *c = (Connection){.fd = fd, .limit = limit};
}

void connection_close(Connection *c , Err reason){
    (void)reason; // this can be removed, but keeping for now till loggin is done, doing void(reason) helps avoid unused parameter
    if(c->closed){
        return;
    }

    if(c->fd >= 0){
        close(c->fd);
    }

    c->fd = -1;
    c->closed = true;
    decoder_free(&c->decoder);
    if(c->active){
        buffer_free(&c->active->bytes);
        free(c->active);
        c->active = NULL;
    }

    for(int i = 0 ; i < 2 ; i++){
        TxItem *x = c->head[i];
        while(x){
            TxItem *next = x->next;
            buffer_free(&x->bytes);
            free(x);
            x = next;
        }
        c->head[i] = c->tail[i] = NULL;
    }

    c->queued_bytes = 0;
}

int connection_events(Connection *c){
    if(c->closed){
        return 0;
    }

    return POLLIN | ((c->connecting || c->queued_bytes) ? POLLOUT : 0);
}

Err tcp_listen(uint16_t port, int *out){
    int fd = socket(AF_INET, SOCK_STREAM, 0), one = 1;
    if (fd < 0) {
        return IO_ERROR;
    }
    struct sockaddr_in a = {0};
    a.sin_family = AF_INET;
    a.sin_port = htons(port);
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one) < 0 ||
        fd_nonblocking_cloexec(fd) != OK || bind(fd, (struct sockaddr *)&a, sizeof a) < 0 ||
        listen(fd, 128) < 0) {
        close(fd);
        return IO_ERROR;
    }
    *out = fd;
    return OK;
}

Err tcp_connect(Endpoint ep , Connection *out , size_t limit){
    struct sockaddr_in a;
    a.sin_family = AF_INET;
    a.sin_port = htons(ep.port);
    if(inet_pton(AF_INET , ep.ip , &a.sin_addr) != 1){
        return INVALID_ARGUMENT;
    }

    int fd = socket(AF_INET , SOCK_STREAM , 0);
    if(fd < 0){
        return IO_ERROR;
    }

    if(fd_nonblocking_cloexec(fd) != OK){
        close(fd);
        return IO_ERROR;
    }

    int rc = connect(fd , (struct sockaddr *)&a , sizeof(a));
    if(rc < 0 && errno != EINPROGRESS){
        close(fd);
        return DISCONNECTED;
    }

    connection_init(out , fd , limit);
    out->connecting = rc < 0;
    return out->connecting ? WOULD_BLOCK : OK; // the socket is not closed so that we can wait for this connection, we would block
}

Err net_enqueue(Connection *c , Message *m , TxClass priority){
    if(c->closed){
        return DISCONNECTED;
    }

    if(priority != TX_CONTROL && priority != TX_DATA){
        return INVALID_ARGUMENT;
    }
    if(m->payload.len > MAX_FRAME_BYTES){
        return LIMIT_ERROR;
    }

    size_t needed = 32+ m->payload.len;
    size_t limit = c->limit;
    if(priority == TX_DATA && limit > 16384) limit-=16384;

    if(needed > limit || c->queued_bytes > limit-needed){
        return WOULD_BLOCK;
    }


    TxItem *temp = calloc(1 , sizeof(*temp));

    if(!temp) return IO_ERROR;
    Err e = frame_encode(m , &temp->bytes);

    if(e != OK){
        free(temp);
        return e;
    }

    if(c->tail[priority]){
        c->tail[priority]->next = temp;
    }else{
        c->head[priority] = temp;
    }

    c->tail[priority] = temp;
    c->queued_bytes += needed;

    return OK;
}

Err flush_tx(Connection *c){
    size_t budget = MAX_FRAME_BYTES;
    while(budget && c->queued_bytes){
        if(!c->active){
            unsigned q = c->head[0] ? 0 : 1;
            c->active = c->head[q];
            c->head[q] = c->active->next;
            if(!c->head[q]){
                c->tail[q] = NULL;
            }
            c->active->next = NULL;
        }
        TxItem *x = c->active;
        size_t n = x->bytes.len - x->sent;
        if (n > budget) {
            n = budget;
        }
        ssize_t k = send(c->fd, x->bytes.data + x->sent, n, 0);
        if (k < 0 && errno == EINTR) {
            continue;
        }
        if (k < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            return OK;
        }
        if (k <= 0) {
            return DISCONNECTED;
        }
        x->sent += (size_t)k;
        c->queued_bytes -= (size_t)k;
        budget -= (size_t)k;
        if (x->sent == x->bytes.len) {
            buffer_free(&x->bytes);
            free(x);
            c->active = NULL;
        }
    }
    return OK;
}

Err receive_rx(Connection *c, FrameHandler handle, void *context){
    uint8_t bytes[8192];
    size_t budget = MAX_FRAME_BYTES;
    while (budget && !c->closed) {
        ssize_t k = recv(c->fd, bytes, sizeof bytes, 0);
        if(k < 0 && errno == EINTR){
            continue;
        }
        if(k < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)){
            return OK;
        }
        if(k <= 0){
            return DISCONNECTED;
        }
        budget = budget > (size_t)k ? budget - (size_t)k : 0;
        size_t pos = 0;
        while (pos < (size_t)k && !c->closed) {
            Frame f = {0};
            size_t consumed = 0;
            Err e = frame_decode(&c->decoder, bytes + pos, (size_t)k - pos, &consumed, &f);
            pos += consumed;
            if (e == WOULD_BLOCK) {
                continue;
            }
            if (e != OK) {
                return e;
            }
            e = handle(context, c, &f); // for now we are going to leave it like this, when writting code specifically for the role, we will define this
            frame_free(&f);
            if (e != OK && e != PENDING && e != WOULD_BLOCK) {
                return e;
            }
        }
    }
    return OK;
}



Err connection_service(Connection *c, int events, FrameHandler handle, void *ctx){
    if(c->closed){
        return DISCONNECTED;
    }
    if(c->connecting && (events & (POLLOUT | POLLERR | POLLHUP))){
        int error = 0;
        socklen_t n = sizeof error;
        if(getsockopt(c->fd, SOL_SOCKET, SO_ERROR, &error, &n) < 0 || error){
            return DISCONNECTED;
        }
        c->connecting = false;
    }
    Err e = OK;
    if(events & POLLIN){
        e = receive_rx(c, handle, ctx);
    }
    if(e == OK && !c->closed && (events & POLLOUT)){
        e = flush_tx(c);
    }
    if(e == OK && (events & (POLLERR | POLLHUP | POLLNVAL))){
        e = DISCONNECTED;
    }
    return e;
}