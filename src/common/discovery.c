#include "../../include/discovery.h"
#include "../../include/time.h"
#include <arpa/inet.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#include <errno.h>

Err udp_open(uint16_t port, bool responder, int *out){
    int fd = socket(AF_INET, SOCK_DGRAM, 0), one = 1;
    if(fd < 0){
        return IO_ERROR;
    }
    if(setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one) < 0){
        close(fd);
        return IO_ERROR;
    }
    if(responder && setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof one) < 0){
        close(fd);
        return IO_ERROR;
    }
    if(setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &one, sizeof one) < 0 ||
        fd_nonblocking_cloexec(fd) != OK){
        close(fd);
        return IO_ERROR;
    }
    struct sockaddr_in a;
    a.sin_family = AF_INET;
    a.sin_port = htons(responder ? port : 0);
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    if (bind(fd, (struct sockaddr *)&a, sizeof a) < 0) {
        close(fd);
        return IO_ERROR;
    }
    *out = fd;
    return OK;
    
}
Err discovery_responder_open(uint16_t port, int *out){
    return udp_open(port, true, out);
}


void broadcast_request(Discovery *d){
    uint8_t bytes[24] = {'W', 'H', 'O', 'S', 0, 1, 0, 1};
    memcpy(bytes + 8, d->nonce.bytes, 16);
    struct sockaddr_in dst;
    dst.sin_family =AF_INET;
    dst.sin_port = htons(d->port);
    dst.sin_addr.s_addr = htonl(INADDR_BROADCAST);
    sendto(d->fd, bytes, sizeof(bytes), 0, (struct sockaddr *)&dst, sizeof(dst));

    struct ifaddrs *all = NULL;
    if (getifaddrs(&all) < 0) {
        return;
    }
    for (struct ifaddrs *p = all; p; p = p->ifa_next) {
        if (!p->ifa_addr || !p->ifa_broadaddr || p->ifa_addr->sa_family != AF_INET || !(p->ifa_flags & IFF_UP) || !(p->ifa_flags & IFF_BROADCAST)) {
            continue;
        }
        dst = *(struct sockaddr_in *)p->ifa_broadaddr;
        dst.sin_port = htons(d->port);
        sendto(d->fd, bytes, sizeof(bytes), 0, (struct sockaddr *)&dst, sizeof(dst));
    }
    freeifaddrs(all);
}

void discovery_tick(Discovery *d, uint64_t now){
    if(d->done || now < d->deadline){
        return;
    }

    if(d->attempts < DISCOVERY_ATTEMPTS){
        d->attempts++;
        d->deadline = deadline_after(now , 2*NS_PER_SECOND);
        broadcast_request(d);
        return;
    }

    d->done = true;
    if(d->has_fallback){
        d->answer = d->fallback;
        d->result = OK;
    }else d->result = NOT_FOUND;
}

Err discovery_recieve(Discovery *d , uint8_t *data , size_t len , Endpoint *source ){
    if(d->done){
        return d->result;
    }
    if(len != 42 || memcmp(data, "WHOS", 4) || data[4] || data[5] != 1 || data[6] || data[7] != 2 || memcmp(data + 8, d->nonce.bytes, 16)) {
        return PENDING;
    }
    uint16_t port = (uint16_t)((uint16_t)data[24] << 8 | data[25]);
    if(!port){
        return PENDING;
    }
    d->answer = *source;
    d->answer.port = port;
    d->done = true;
    d->found_by_udp = true;
    d->result = OK;
    return OK;
}

Err discovery_result(Discovery *d , Endpoint *out){
    if(!d->done){
        return PENDING;
    }
    if(d->result == OK){
        *out = d->answer;
    }
    return d->result;
}

void discovery_close(Discovery *d){
    if(d->fd >= 0){
        close(d->fd);
    }
    d->fd = -1;
}

Err discovery_socket_recieve(Discovery *d){
    for(int i = 0; i < 16; i++){
        uint8_t bytes[512];
        struct sockaddr_in a;
        socklen_t length = sizeof(a);
        ssize_t n = recvfrom(d->fd, bytes, sizeof bytes, 0, (struct sockaddr *)&a, &length);
        if(n < 0 && errno == EINTR){
            continue;
        }
        if(n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)){
            return PENDING;
        }
        if(n < 0){
            return IO_ERROR;
        }
        Endpoint ep ;
        ep.port = ntohs(a.sin_port);
        if(!inet_ntop(AF_INET, &a.sin_addr, ep.ip, sizeof ep.ip)){
            continue;
        }
        Err e = discovery_recieve(d, bytes, (size_t)n, &ep);
        if(e == OK){
            return OK;
        }
    }
    return PENDING;
}

Err discovery_begin(Discovery *d , uint16_t port , Endpoint *fallback , uint64_t now){
    *d = (Discovery){.fd = -1 , .port = port , .result = PENDING};
    if(fallback){
        d->fallback = *fallback;
        d->has_fallback = true;
    }

    if(udp_open(port , false , &d->fd) != OK){
        return IO_ERROR;
    }

    if(random_bytes(d->nonce.bytes , 16) != OK){
        discovery_close(d);
        return IO_ERROR;
    }

    d->attempts = 1;
    d->deadline = deadline_after(now , 2*NS_PER_SECOND);
    broadcast_request(d);
    return OK;
}

Err discovery_respond(int fd, uint16_t tcp_port, Token epoch){
    for(int i = 0; i < 16; i++){
        uint8_t p[512], reply[42] = {'W', 'H', 'O', 'S', 0, 1, 0, 2};
        struct sockaddr_in source;
        socklen_t n = sizeof source;
        ssize_t got = recvfrom(fd, p, sizeof(p), 0, (struct sockaddr *)&source, &n);
        if (got < 0 && errno == EINTR) {
            continue;
        }
        if (got < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            return OK;
        }
        if (got < 0) {
            return IO_ERROR;
        }
        if (got != 24 || memcmp(p, "WHOS", 4) || p[4] || p[5] != 1 || p[6] || p[7] != 1) {
            continue;
        }
        memcpy(reply + 8, p + 8, 16);
        reply[24] = (uint8_t)(tcp_port >> 8);
        reply[25] = (uint8_t)tcp_port;
        memcpy(reply + 26, epoch.bytes, 16);
        ssize_t sent = sendto(fd, reply, sizeof(reply), 0, (struct sockaddr *)&source, n);
        if (sent < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
            return IO_ERROR;
        }
    }
    return OK;
}