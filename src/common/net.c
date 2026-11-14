#include "net.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>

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
    c->fd = fd;
    c->limit = limit;
}
Err tcp_listen(uint16_t port, int *out){
    int fd = socket(AF_INET, SOCK_STREAM, 0), one = 1;
    if (fd < 0) {
        return IO_ERROR;
    }
    struct sockaddr_in a = {};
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

