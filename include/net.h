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

typedef struct TxItem { // TxItem -> Transition Item, stores the information for the item that we are currently sending, it is basically a node for a linked list: the raw bytes, how much has been sent, a linked list next pointer
    Buffer bytes;
    size_t sent;
    struct TxItem *next;
} TxItem;

typedef struct {
    int fd; // the file descriptor
    size_t queued_bytes, limit; // these are when we have to send something but the socket is not sending the message at the speed we want so it gets queued, and limit is the max bytes that can be queued

    bool closed , connecting;
    FrameDecoder decoder;
    TxItem *head[2] , *tail[2] , *active; // active is the current item being sent
} Connection;

typedef Err (*FrameHandler)(void *context , Connection *c , Frame *frame); // A frame handler function signature, so that i can the name framehandler it self to handler frame recieved by the different types(sched, worker and client)

Err fd_nonblocking_cloexec(int fd); // cloexec means close on exec, this function just adds non blocking and close on exec flags
Err random_bytes(void *out, size_t n);
Err tcp_listen(uint16_t port, int *out);
Err tcp_connect(Endpoint address , Connection *out, size_t limit);
void connection_init(Connection *c, int fd, size_t limit);
void connection_close(Connection *c , Err reason);
int connection_events(Connection *c);
Err connection_service(Connection *c , int revents , FrameHandler handle , void *context); // context here is something that this function is going to require, for eg : for schedular some record of jobs or something like that


Err net_enqueue(Connection *c , Message *m , TxClass priority);
Err flush_tx(Connection *c);


#endif