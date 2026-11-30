#ifndef CLUSTER_DISCOVERY_H
#define CLUSTER_DISCOVERY_H
#include "net.h"

// ok means discovered,ok already means fallback was used
Err find_scheduler(uint16_t port, const Endpoint *fallback, Endpoint *out);
Err discovery_responder_open(uint16_t port, int *out);
Err discovery_respond(int fd, uint16_t tcp_port);

#endif
