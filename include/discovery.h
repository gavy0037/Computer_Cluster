#ifndef CLUSTER_DISCOVERY_H
#define CLUSTER_DISCOVERY_H
#include "net.h"
#include "types.h"

typedef struct {
    int fd;
    uint16_t port;
    Token nonce; // no used once, here it is used as a sort of magic number to insure that the correct scheduler has connected
    unsigned attempts;
    uint64_t deadline; // the deadline for the next attempt
    
    bool has_fallback , done , found_by_udp; // has_fallback -> to see if a fallback ip and port were provided
    Endpoint answer , fallback; //  answer stores the response from the schedular and fallback stores the provided ip and port

    Err result;
} Discovery;

Err discovery_begin(Discovery *d , uint16_t port , Endpoint *fallback , uint64_t now);
void discovery_tick(Discovery *d , uint64_t now); // used to reattempt the discovery

Err discovery_result(Discovery *d , Endpoint *out); // puts the result into out
void discovery_close(Discovery *d);

Err discovery_recieve(Discovery *d , uint8_t *data, size_t len , Endpoint *source); // process the recieved udp reply
Err discovery_socket_recieve(Discovery *d); // recieves teh udp reply and pass it to the function discovery_reiecve to process it
Err discovery_responder_open(uint16_t port, int *out);

Err discovery_repond(int fd , uint16_t tcp_port , Token epoch);

#endif