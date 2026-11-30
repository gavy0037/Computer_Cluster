#include "common/net.h"
#include "common/protocol.h"
#include "common/util.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <poll.h>
#include <errno.h>

typedef struct {
    Connection connection;
    char user[32], fallback_ip[256];
    int discovery_port, fallback_port;
    bool logged_in, following, interactive, quit;
    double last_received;
} Client;
static volatile sig_atomic_t interrupted, terminated;
static void on_signal(int number) {
    if (number == SIGINT)
        interrupted = 1;
    else
        terminated = 1;
}
static void prompt(Client *c) {
    if (!c->following && c->interactive) {
        fputs("client> ", stdout);
        fflush(stdout);
    }
}

static bool
parse_options(Client *c, int argc, char **argv, char *initial_user, size_t user_capacity) {
    int i = 1;
    unsigned seen = 0;
    if (i < argc && argv[i][0] != '-') {
        if (i + 1 >= argc || strlen(argv[i]) >= sizeof(c->fallback_ip) ||
            !positive_int(argv[i + 1], &c->fallback_port) || c->fallback_port > 65535)
            return false;
        snprintf(c->fallback_ip, sizeof(c->fallback_ip), "%s", argv[i]);
        i += 2;
    }
    for (; i < argc; i += 2) {
        if (i + 1 >= argc)
            return false;
        if (!strcmp(argv[i], "-user") && !(seen & 1)) {
            snprintf(initial_user, user_capacity, "%s", argv[i + 1]);
            seen |= 1;
        } else if (!strcmp(argv[i], "-discovery-port") && !(seen & 2)) {
            if (!positive_int(argv[i + 1], &c->discovery_port) || c->discovery_port > 65535)
                return false;
            seen |= 2;
        } else
            return false;
    }
    return true;
}

int main(int argc, char **argv) {
    Client c = {.connection.fd = -1, .discovery_port = DEFAULT_DISCOVERY_PORT};
    char initial_user[16384] = "";
    if (!parse_options(&c, argc, argv, initial_user, sizeof(initial_user))) {
        fprintf(stderr,
                "Usage: ./client [<scheduler_ip> <scheduler_port>] [-user <username>] "
                "[-discovery-port <port>]\n");
        return 1;
    }
    c.interactive = isatty(STDIN_FILENO);
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);
    if (*initial_user && !username_valid(initial_user)) {
        puts("Invalid username: use 1-31 letters, digits, _, - or .");
        initial_user[0] = 0;
    }
  