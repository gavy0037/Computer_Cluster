#include "internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <poll.h>
#include <errno.h>

enum { DEFAULT_DISCOVERY_PORT = 9999 };

typedef struct {
    Connection connection;
    char user[USERNAME_BYTES];
    Endpoint fallback;
    uint16_t discovery_port;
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
static inline void prompt(Client *c) {
    if (!c->following && c->interactive) {
        fputs("client> ", stdout);
        fflush(stdout);
    }
}

static bool parse_port(const char *text, uint16_t *port) {
    if (!*text || text[strspn(text, "0123456789")])
        return false;
    unsigned long value = strtoul(text, NULL, 10);
    if (!value || value > UINT16_MAX)
        return false;
    *port = (uint16_t)value;
    return true;
}

static bool parse_options(Client *c, int argc, char **argv, char *initial_user, size_t user_capacity) {
    int i = 1;
    unsigned seen = 0;
    if (i < argc && argv[i][0] != '-') {
        if (i + 1 >= argc || strlen(argv[i]) >= sizeof(c->fallback.ip) ||
            !parse_port(argv[i + 1], &c->fallback.port))
            return false;
        snprintf(c->fallback.ip, sizeof(c->fallback.ip), "%s", argv[i]);
        i += 2;
    }
    for (; i < argc; i += 2) {
        if (i + 1 >= argc)
            return false;
        if (!strcmp(argv[i], "-user") && !(seen & 1)) {
            snprintf(initial_user, user_capacity, "%s", argv[i + 1]);
            seen |= 1;
        } else if (!strcmp(argv[i], "-discovery-port") && !(seen & 2)) {
            if (!parse_port(argv[i + 1], &c->discovery_port))
                return false;
            seen |= 2;
        } else
            return false;
    }
    return true;
}

/* Read only this line, so piped commands after the username stay on stdin. */
static bool read_username(char *out, size_t capacity) {
    size_t n = 0;
    bool overflow = false;
    for (;;) {
        char ch;
        ssize_t got = read(STDIN_FILENO, &ch, 1);
        if (got < 0 && errno == EINTR) {
            if (terminated)
                return false;
            continue;
        }
        if (got <= 0)
            return false;
        if (ch == '\n')
            break;
        if (ch == '\0')
            overflow = true;
        else if (n + 1 < capacity)
            out[n++] = ch;
        else
            overflow = true;
    }
    if (n && out[n - 1] == '\r')
        n--;
    out[n] = 0;
    if (overflow)
        out[0] = 0;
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
    struct sigaction action = {.sa_handler = on_signal};
    sigemptyset(&action.sa_mask);
    sigaction(SIGTERM, &action, NULL);
    if (*initial_user && !username_valid(initial_user)) {
        puts("Invalid username: use 1-31 letters, digits, _, - or .");
        initial_user[0] = 0;
    }

    Endpoint address;
    Err error = find_scheduler(c.discovery_port, c.fallback.port ? &c.fallback : NULL, &address);
    if (terminated)
        return 1;
    if (error == OK || error == OK_ALREADY)
        error = tcp_connect(address, &c.connection, MAX_FRAME_BYTES);
    if (error != OK && error != WOULD_BLOCK) {
        fputs("Unable to connect to scheduler.\n", stderr);
        return 1;
    }

    while (!*c.user && !terminated) {
        if (username_valid(initial_user)) {
            memcpy(c.user, initial_user, strlen(initial_user) + 1);
            break;
        }
        fputs("Username: ", stdout);
        fflush(stdout);
        if (!read_username(initial_user, sizeof(initial_user)))
            break;
        if (!username_valid(initial_user))
            puts("Invalid username: use 1-31 letters, digits, _, - or .");
    }

    error = INVALID_ARGUMENT;
    if (*c.user && !terminated)
        error = send_text(&c.connection, CLIENT_LOGIN, c.user);
    while (error == OK && !terminated && c.connection.output.len) {
        struct pollfd socket = {.fd = c.connection.fd, .events = POLLOUT};
        int ready = poll(&socket, 1, 250);
        if (ready < 0 && errno != EINTR)
            error = IO_ERROR;
        if (ready > 0)
            error = connection_service(&c.connection, socket.revents, NULL, NULL);
    }
    if (*c.user && error != OK)
        fputs("Unable to send scheduler login.\n", stderr);
    connection_close(&c.connection, error);
    return error == OK && !terminated ? 0 : 1;
}
