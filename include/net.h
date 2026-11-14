#ifndef CLUSTER_NET_H
#define CLUSTER_NET_H
#include "protocol.h"
#include <poll.h>

/* STEP B-M1.2-C4 */
typedef struct {
    int fd; // the file descriptor
    size_t queued_bytes, limit; // these are when we have to send something but the socket is not sending the message at the speed we want so it gets queued, and limit is the max bytes that can be queued
} Connection;

Err fd_nonblocking_cloexec(int fd); // cloexec means close on exec, this function just adds non blocking and close on exec flags
Err random_bytes(void *out, size_t n);
Err tcp_listen(uint16_t port, int *out);
void connection_init(Connection *c, int fd, size_t limit);


#endif