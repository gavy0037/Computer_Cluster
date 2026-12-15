#include "discovery.h"
#include "time.h"
#include <arpa/inet.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#include <errno.h>
#include <stdio.h>
#include <poll.h>

#define DISCOVERY_MAGIC "CLUSTER_CLUSTER_V1"

static Err udp_open(uint16_t port, bool responder, int *out){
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
// opens the scheduler socket that answers discovery requests
Err discovery_responder_open(uint16_t port, int *out){
    return udp_open(port, true, out);
}


// sends to the local machine and the broadcast addresses used by the active interfaces
static void broadcast_request(int fd, uint16_t port){
    const char bytes[] = DISCOVERY_MAGIC;
    struct sockaddr_in dst;
    dst.sin_family =AF_INET;
    dst.sin_port = htons(port);
    dst.sin_addr.s_addr = htonl(INADDR_BROADCAST);
    sendto(fd, bytes, sizeof bytes - 1, 0, (struct sockaddr *)&dst, sizeof(dst));

    dst.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sendto(fd, bytes, sizeof bytes - 1, 0, (struct sockaddr *)&dst, sizeof dst);

    struct ifaddrs *all = NULL;
    if (getifaddrs(&all) < 0) {
        return;
    }
    for (struct ifaddrs *p = all; p; p = p->ifa_next) {
        if (!p->ifa_addr || !p->ifa_broadaddr || p->ifa_addr->sa_family != AF_INET || !(p->ifa_flags & IFF_UP) || !(p->ifa_flags & IFF_BROADCAST)) {
            continue;
        }
        dst = *(struct sockaddr_in *)p->ifa_broadaddr;
        dst.sin_port = htons(port);
        sendto(fd, bytes, sizeof bytes - 1, 0, (struct sockaddr *)&dst, sizeof(dst));
    }
    freeifaddrs(all);
}

// discovers an address in three attempts,out gets the fallback only after discovery fails
Err find_scheduler(uint16_t port, const Endpoint *fallback, Endpoint *out){
    int fd;
    Err e = udp_open(port, false, &fd);
    if(e != OK){
        return e;
    }
    for(unsigned attempt = 0; attempt < DISCOVERY_ATTEMPTS; attempt++){
        broadcast_request(fd, port);
        uint64_t now;
        if(monotonic_now(&now) != OK){
            close(fd);
            return IO_ERROR;
        }
        uint64_t deadline = deadline_after(now, 2 * NS_PER_SECOND);
        while(now < deadline){
            struct pollfd socket = {.fd = fd, .events = POLLIN};
            int ready = poll(&socket, 1, (int)((deadline - now + NS_PER_MS - 1) / NS_PER_MS));
            if(ready < 0 && errno != EINTR){
                close(fd);
                return IO_ERROR;
            }
            if(ready > 0 && (socket.revents & POLLIN)){
                char reply[64];
                struct sockaddr_in source;
                socklen_t length = sizeof source;
                ssize_t n = recvfrom(fd, reply, sizeof reply - 1, 0,
                                     (struct sockaddr *)&source, &length);
                if(n > 0 && !memchr(reply, 0, (size_t)n)){
                    reply[n] = 0;
                    unsigned tcp_port;
                    int consumed = 0;
                    if(sscanf(reply, DISCOVERY_MAGIC " %u%n", &tcp_port, &consumed) == 1 &&
                       consumed == n && tcp_port && tcp_port <= UINT16_MAX &&
                       inet_ntop(AF_INET, &source.sin_addr, out->ip, sizeof out->ip)){
                        out->port = (uint16_t)tcp_port;
                        close(fd);
                        return OK;
                    }
                }
            }
            if(monotonic_now(&now) != OK){
                close(fd);
                return IO_ERROR;
            }
        }
    }
    close(fd);
    if(fallback){
        *out = *fallback;
        return OK_ALREADY;
    }
    return NOT_FOUND;
}

// answers a bounded batch of requests with the scheduler tcp port
Err discovery_respond(int fd, uint16_t tcp_port){
    for(int i = 0; i < 16; i++){
        char p[64], reply[64];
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
        if(got != (ssize_t)(sizeof DISCOVERY_MAGIC - 1) ||
           memcmp(p, DISCOVERY_MAGIC, sizeof DISCOVERY_MAGIC - 1)){
            continue;
        }
        int length = snprintf(reply, sizeof reply, DISCOVERY_MAGIC " %u", (unsigned)tcp_port);
        ssize_t sent = sendto(fd, reply, (size_t)length, 0, (struct sockaddr *)&source, n);
        if (sent < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
            return IO_ERROR;
        }
    }
    return OK;
}
