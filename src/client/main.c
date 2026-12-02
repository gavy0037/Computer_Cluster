#include "internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <poll.h>
#include <sys/socket.h>
#include <errno.h>

enum { DEFAULT_DISCOVERY_PORT = 9999 };

typedef struct {
    Connection connection;
    char user[USERNAME_BYTES];
    Endpoint fallback;
    uint16_t discovery_port;
    bool logged_in, following, interactive, quit;
    uint64_t last_received;
    unsigned waiting;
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

// waits for a non-blocking connect to finish, so we know the scheduler is really there
static Err wait_connected(int fd) {
    struct pollfd p = {.fd = fd, .events = POLLOUT};
    int error = 0;
    socklen_t len = sizeof error;
    if (poll(&p, 1, 3000) != 1 || getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &len) < 0 || error) {
        return DISCONNECTED;
    }
    return OK;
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

// turns ./prog into an absolute path using the clients folder. the scheduler can be running somewhere else, so a relative path would point at the wrong place. bare names like "ls" are left alone
static Err absolute_binary(SubmitRequest *r) {
    if (!strchr(r->binary, '/') || r->binary[0] == '/') {
        return OK;
    }
    const char *rel = r->binary;
    while (rel[0] == '.' && rel[1] == '/') {
        rel += 2; // ./prog -> prog
    }
    char cwd[MAX_PATH_BYTES];
    if (!getcwd(cwd, sizeof cwd)) {
        return IO_ERROR;
    }
    size_t n = strlen(cwd) + strlen(rel) + 2;
    char *path = n > MAX_PATH_BYTES ? NULL : malloc(n);
    if (!path) {
        return LIMIT_ERROR;
    }
    if (snprintf(path, n, "%s/%s", cwd, rel) >= (int)n) {
        free(path);
        return LIMIT_ERROR;
    }
    free(r->binary);
    r->binary = path;
    return OK;
}

static Err client_message(void *context, Connection *connection, Frame *frame) {
    (void)connection;
    Client *c = context;
    Err time_err = monotonic_now(&c->last_received);
    if (time_err != OK)
        return time_err;
    Reader r = {.data = frame->payload.data, .len = frame->payload.len};

    if (!c->logged_in && frame->type != LOGIN_OK && frame->type != MSG_ERROR)
        return PROTOCOL_ERROR;
    if (c->logged_in && frame->type == LOGIN_OK)
        return PROTOCOL_ERROR;

    if (frame->type == LOGS_BEGIN || frame->type == LOG_DATA || frame->type == LOGS_END) {
        (void)get_u64(&r);
        Buffer data = {0};
        Err err = get_bytes(&r, &data, MAX_FRAME_BYTES);
        if (err == OK)
            err = reader_done(&r);
        if (err != OK) {
            buffer_free(&data);
            return err;
        }
        if (frame->type == LOGS_BEGIN || frame->type == LOG_DATA) { // BEGIN carries the "--- Job N output ---" header line
            if (data.len) {
                fwrite(data.data, 1, data.len, stdout);
                fflush(stdout);
            }
        } else if (frame->type == LOGS_END) {
            c->following = false;
            if (c->waiting)
                c->waiting--;
            if (data.len) {
                putchar('\n');
                fwrite(data.data, 1, data.len, stdout);
                if (data.data[data.len - 1] != '\n')
                    putchar('\n');
            } else {
                putchar('\n');
            }
            prompt(c);
            fflush(stdout);
        }
        buffer_free(&data);
        return OK;
    }

    if (frame->type == MSG_ERROR) {
        ErrorDetail detail = {0};
        Err err = get_status(&r, &detail);
        if (err == OK)
            err = reader_done(&r);
        if (err != OK)
            return err;
        if (c->waiting)
            c->waiting--;
        c->following = false;
        if (detail.code == QUEUE_FULL || !strncmp(detail.text, "ERROR:", 6))
            printf("%s\n", detail.text);
        else
            printf("ERROR: %s\n", detail.text);
        prompt(c);
        fflush(stdout);
        return OK;
    }

    if (frame->type != LOGIN_OK && frame->type != EVENT && frame->type != NODES_REPLY &&
        frame->type != SUBMIT_REPLY && frame->type != STATUS_REPLY &&
        frame->type != CANCEL_REPLY && frame->type != MIGRATE_REPLY &&
        frame->type != CRONS_REPLY && frame->type != CANCEL_CRON_REPLY)
        return PROTOCOL_ERROR;

    char *text = NULL;
    Err err = get_string(&r, &text, MAX_FRAME_BYTES);
    if (err == OK)
        err = reader_done(&r);
    if (err != OK) {
        free(text);
        return err;
    }

    if (frame->type == LOGIN_OK) {
        c->logged_in = true;
        printf("Logged in as %s.\n", text);
        prompt(c);
    } else if (frame->type == EVENT) {
        printf("%s[Event] %s\n", c->interactive && !c->following ? "\n" : "", text); // blank line only on a terminal
        prompt(c);
    } else {
        if (!strncmp(text, "ERROR:", 6))
            c->following = false;
        bool tag_all = frame->type == SUBMIT_REPLY || frame->type == CANCEL_REPLY ||
                       frame->type == MIGRATE_REPLY || frame->type == CANCEL_CRON_REPLY;
        if (tag_all || !strchr(text, '\n')) {
            if (!*text) {
                puts("[Client] ");
            } else {
                for (char *line = strtok(text, "\n"); line; line = strtok(NULL, "\n"))
                    printf("[Client] %s\n", line);
            }
        } else {
            printf("%s\n", text); // tables go untagged
        }
        if (c->waiting)
            c->waiting--;
        prompt(c);
    }
    free(text);
    fflush(stdout);
    return OK;
}

static void command(Client *c, const char *line) {
    if (!*line || !line[strspn(line, " \t")]) {
        prompt(c);
        return;
    }
    if (!strcmp(line, "quit") || !strcmp(line, "exit")) {
        c->quit = true;
        return;
    }
    Command cmd = {0};
    ErrorDetail why = {0};
    Err err = parse_command(line, &cmd, &why);
    if (err != OK) {
        printf("ERROR: %s\n",
               why.text[0] ? why.text
                           : "Expected nodes, submit, status ID, logs ID [-f], cancel ID, "
                             "migrate ID, crons, cancel-cron ID, or exit.");
        prompt(c);
        return;
    }
    Err send_err = OK;
    Message m = {0};
    switch (cmd.kind) {
    case CMD_EXIT:
        c->quit = true;
        break;
    case CMD_NODES:
        m.type = NODES_REQ;
        send_err = net_enqueue(&c->connection, &m, TX_CONTROL);
        break;
    case CMD_SUBMIT:
        m.type = SUBMIT_REQ;
        send_err = absolute_binary(&cmd.submit); // fix the path first, then encode
        if (send_err == OK)
            send_err = put_submit(&m.payload, &cmd.submit);
        if (send_err == OK)
            send_err = net_enqueue(&c->connection, &m, TX_CONTROL);
        break;
    case CMD_STATUS:
        send_err = send_u64(&c->connection, STATUS_REQ, cmd.id);
        break;
    case CMD_LOGS:
        m.type = LOGS_REQ;
        send_err = put_u64(&m.payload, cmd.id);
        if (send_err == OK)
            send_err = put_u8(&m.payload, cmd.follow ? 1 : 0);
        if (send_err == OK)
            send_err = net_enqueue(&c->connection, &m, TX_CONTROL);
        if (send_err == OK && cmd.follow)
            c->following = true;
        break;
    case CMD_CANCEL:
        send_err = send_u64(&c->connection, CANCEL_REQ, cmd.id);
        break;
    case CMD_MIGRATE:
        send_err = send_u64(&c->connection, MIGRATE_REQ, cmd.id);
        break;
    case CMD_CRONS:
        m.type = CRONS_REQ;
        send_err = net_enqueue(&c->connection, &m, TX_CONTROL);
        break;
    case CMD_CANCEL_CRON:
        send_err = send_u64(&c->connection, CANCEL_CRON_REQ, cmd.id);
        break;
    }
    if (send_err == OK && cmd.kind != CMD_EXIT)
        c->waiting++;
    frame_free(&m);
    command_free(&cmd);
    if (send_err != OK)
        connection_close(&c->connection, send_err);
}

int main(int argc, char **argv) {
    Client c = {
        .connection.fd = -1, .connection.closed = true, .discovery_port = DEFAULT_DISCOVERY_PORT};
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

    char input[16384];
    size_t used = 0;
    bool overflow = false, eof = false, first = true;
    int result = 0;
    while (!terminated && !c.quit) {
        Endpoint address;
        Err error = find_scheduler(c.discovery_port, c.fallback.port ? &c.fallback : NULL, &address);
        if (terminated)
            break;
        if (error == OK || error == OK_ALREADY)
            error = tcp_connect(address, &c.connection, MAX_FRAME_BYTES);
        else if (first) {
            fprintf(stderr, "ERROR: Discovery failed after 3 attempts; no fallback address.\n");
            result = 1;
            break;
        }
        if (error == WOULD_BLOCK)
            error = wait_connected(c.connection.fd);
        if (error != OK && error != WOULD_BLOCK) {
            connection_close(&c.connection, error);
            if (first) {
                fputs("Unable to connect to scheduler.\n", stderr);
                result = 1;
                break;
            }
            poll(NULL, 0, 1000);
            continue;
        }
        first = false;
        puts("[Client] Connected to Scheduler.");
        fflush(stdout);
        c.logged_in = false;
        c.waiting = 0;
        while (!*c.user && !terminated) {
            if (username_valid(initial_user)) {
                memcpy(c.user, initial_user, strlen(initial_user) + 1);
                break;
            }
            fputs("Username: ", stdout);
            fflush(stdout);
            if (!read_username(initial_user, sizeof(initial_user))) {
                connection_close(&c.connection, DISCONNECTED);
                return 1;
            }
            if (!username_valid(initial_user))
                puts("Invalid username: use 1-31 letters, digits, _, - or .");
        }
        if (terminated)
            break;
        if (send_text(&c.connection, CLIENT_LOGIN, c.user) != OK) {
            connection_close(&c.connection, IO_ERROR);
            poll(NULL, 0, 1000);
            continue;
        }
        uint64_t handshake_at = 0;
        if (monotonic_now(&handshake_at) != OK) {
            connection_close(&c.connection, IO_ERROR);
            result = 1;
            break;
        }
        c.last_received = handshake_at;
        while (!c.connection.closed && !terminated && !c.quit) {
            if (interrupted) {
                interrupted = 0;
                used = 0;
                overflow = false;
                if (c.following) {
                    Message m = {.type = UNFOLLOW_REQ};
                    Err unfollow_err = net_enqueue(&c.connection, &m, TX_CONTROL);
                    if (unfollow_err != OK)
                        connection_close(&c.connection, unfollow_err);
                } else {
                    putchar('\n');
                    prompt(&c);
                }
            }
            struct pollfd fds[2] = {
                {.fd = c.connection.fd, .events = (short)connection_events(&c.connection)},
                {.fd = c.logged_in && !eof ? STDIN_FILENO : -1, .events = POLLIN}};
            int ready = poll(fds, 2, 100);
            if (ready < 0 && errno != EINTR) {
                connection_close(&c.connection, IO_ERROR);
                break;
            }
            if (ready > 0 && fds[0].revents) {
                Err svc = connection_service(&c.connection, fds[0].revents, client_message, &c);
                if (svc != OK) {
                    connection_close(&c.connection, svc);
                    break;
                }
            }
            if (ready > 0 && (fds[1].revents & POLLNVAL)) {
                eof = true;
            } else if (ready > 0 && (fds[1].revents & (POLLIN | POLLHUP))) {
                char data[4096];
                ssize_t n = read(STDIN_FILENO, data, sizeof(data));
                if (!n) {
                    eof = true;
                    (void)monotonic_now(&c.last_received);
                    if (used && !overflow) {
                        input[used] = 0;
                        command(&c, input);
                        used = 0;
                    }
                } else if (n < 0 && errno != EINTR) {
                    eof = true;
                } else if (n > 0) {
                    for (ssize_t i = 0; i < n; i++) {
                        if (data[i] == '\n') {
                            if (used && input[used - 1] == '\r')
                                used--;
                            input[used] = 0;
                            if (overflow) {
                                puts("ERROR: Command exceeds 16383 bytes.");
                                prompt(&c);
                            } else {
                                command(&c, input);
                            }
                            used = 0;
                            overflow = false;
                        } else if (used + 1 < sizeof(input)) {
                            input[used++] = data[i];
                        } else {
                            overflow = true;
                        }
                    }
                }
            }
            if (!c.connection.closed && !c.connection.connecting &&
                c.connection.output.len > c.connection.sent) {
                Err flush_err = flush_tx(&c.connection);
                if (flush_err != OK) {
                    connection_close(&c.connection, flush_err);
                    break;
                }
            }
            uint64_t now = 0;
            if (monotonic_now(&now) != OK) {
                connection_close(&c.connection, IO_ERROR);
                break;
            }
            if (!c.logged_in && now - handshake_at > 10 * NS_PER_SECOND) {
                connection_close(&c.connection, DISCONNECTED);
                break;
            }
            if (eof && !c.waiting && !c.following && c.connection.output.len == c.connection.sent)
                c.quit = true;
        }
        connection_close(&c.connection, DISCONNECTED);
        if (!terminated && !c.quit) {
            puts("[Client] Scheduler disconnected; rediscovering and logging in again.");
            c.following = false;
        }
    }
    connection_close(&c.connection, OK);
    return result;
}
