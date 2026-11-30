#ifndef CLUSTER_NET_H
#define CLUSTER_NET_H
#include "protocol.h"
#include <stdbool.h>

typedef struct{
    char ip[16];
    uint16_t port;
} Endpoint;

typedef enum{
    TX_CONTROL = 0,
    TX_DATA,
} TxClass;

struct Connection {
    int fd;
    size_t limit; // max bytes waiting to be sent
    bool closed, connecting;
    FrameDecoder decoder;
    Buffer output; // frames waiting in the order they were queued
    size_t sent; // bytes already sent from output
};

typedef Err (*FrameHandler)(void *context , Connection *c , Frame *frame); // A frame handler function signature, so that i can the name framehandler it self to handler frame recieved by the different types(sched, worker and client)

Err fd_nonblocking_cloexec(int fd); // cloexec means close on exec, this function just adds non blocking and close on exec flags
Err tcp_listen(uint16_t port, int *out);
Err tcp_connect(Endpoint address , Connection *out, size_t limit);
void connection_init(Connection *c, int fd, size_t limit);
void connection_close(Connection *c , Err reason);
int connection_events(Connection *c);
Err connection_service(Connection *c , int revents , FrameHandler handle , void *context); // context here is something that this function is going to require, for eg : for schedular some record of jobs or something like that


Err net_enqueue(Connection *c , Message *m , TxClass priority);
Err flush_tx(Connection *c);

Err send_text(Connection *c, uint16_t type , const char *text);
Err send_u64(Connection *c , uint16_t type , uint64_t value);


#endif
