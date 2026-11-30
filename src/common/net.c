#include "net.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <poll.h>
#include <string.h>

Err fd_nonblocking_cloexec(int fd){
    int flags = fcntl(fd, F_GETFL);
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        return IO_ERROR;
    }
    flags = fcntl(fd, F_GETFD);
    return flags < 0 || fcntl(fd, F_SETFD, flags | FD_CLOEXEC) < 0 ? IO_ERROR : OK;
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
    buffer_free(&c->output);
    c->sent = 0;
}

int connection_events(Connection *c){
    if(c->closed){
        return 0;
    }

    return POLLIN | ((c->connecting || c->output.len - c->sent) ? POLLOUT : 0);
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

// queues a whole frame,leaves room for control messages when data fills the queue
Err net_enqueue(Connection *c, Message *m, TxClass priority){
    if(c->closed){
        return DISCONNECTED;
    }
    if(priority != TX_CONTROL && priority != TX_DATA){
        return INVALID_ARGUMENT;
    }
    if(m->payload.len > MAX_FRAME_BYTES){
        return LIMIT_ERROR;
    }
    size_t needed = 8 + m->payload.len;
    size_t limit = c->limit;
    if(priority == TX_DATA && limit > 16384){
        limit -= 16384;
    }
    if(needed > limit || c->output.len - c->sent > limit - needed){
        return WOULD_BLOCK;
    }
    Buffer frame = {0};
    Err e = frame_encode(m, &frame);
    if(e == OK){
        if(c->sent){
            memmove(c->output.data, c->output.data + c->sent, c->output.len - c->sent);
        }
        c->output.len -= c->sent;
        c->sent = 0;
        e = buffer_append(&c->output, frame.data, frame.len);
    }
    buffer_free(&frame);
    return e;
}

// sends a bounded amount of queued bytes and remembers where a partial write stopped
Err flush_tx(Connection *c){
    size_t budget = MAX_FRAME_BYTES;
    while(budget && c->sent < c->output.len){
        size_t remaining = c->output.len - c->sent;
        if(remaining > budget){
            remaining = budget;
        }
        ssize_t n = send(c->fd, c->output.data + c->sent, remaining, MSG_NOSIGNAL);
        if(n < 0 && errno == EINTR){
            continue;
        }
        if(n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)){
            return OK;
        }
        if(n <= 0){
            return DISCONNECTED;
        }
        c->sent += (size_t)n;
        budget -= (size_t)n;
    }
    if(c->sent == c->output.len){
        c->sent = c->output.len = 0;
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

Err send_text(Connection *c, uint16_t type, const char *text){
    Message m = {.type = type};
    Err e = put_string(&m.payload, text);
    if(e == OK) e = net_enqueue(c, &m, TX_CONTROL);
    frame_free(&m);
    return e;
}

Err send_u64(Connection *c, uint16_t type, uint64_t value){
    Message m = {.type = type};
    Err e = put_u64(&m.payload, value);
    if(e == OK) e = net_enqueue(c, &m, TX_CONTROL);
    frame_free(&m);
    return e;
}