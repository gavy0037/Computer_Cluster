#include "internal.h"
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static bool username_valid(const char *s) {
    size_t n = strlen(s);
    if (n < 1 || n >= USERNAME_BYTES) {
        return false;
    }
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)s[i];
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
              c == '_' || c == '-' || c == '.')) {
            return false;
        }
    }
    return true;
}

Err scheduler_client_login(void *context, Connection *connection, Frame *frame) {
    Peer *peer = context;
    if (peer->user[0] || frame->type != CLIENT_LOGIN)
        return PROTOCOL_ERROR;

    Reader reader = {.data = frame->payload.data, .len = frame->payload.len};
    char *username = NULL;
    Err error = get_string(&reader, &username, sizeof(peer->user) - 1);
    if (error != OK)
        return error;
    if (reader_done(&reader) != OK || !username_valid(username)) {
        free(username);
        return PROTOCOL_ERROR;
    }

    error = send_text(connection, LOGIN_OK, username);
    if (error == OK) {
        memcpy(peer->user, username, strlen(username) + 1);
        log_line(&peer->scheduler->log, "SCHEDULER", 0, "Client '%s' logged in", username);
    }
    free(username);
    return error;
}

Err reply(Peer *p, uint16_t type, const char *format, ...) {
    char text[8192];
    va_list args;
    va_start(args, format);
    vsnprintf(text, sizeof text, format, args);
    va_end(args);
    Err error = send_text(&p->io, type, text);
    if (error != OK) {
        connection_close(&p->io, error);
    }
    return error;
}

Err reply_error(Peer *p, Err code, ErrorStage stage, int saved, const char *format, ...) {
    char text[256];
    va_list args;
    va_start(args, format);
    vsnprintf(text, sizeof text, format, args);
    va_end(args);
    Message m = {.type = MSG_ERROR};
    Err error = put_status(&m.payload, code, stage, saved, text);
    if (error == OK) {
        error = net_enqueue(&p->io, &m, TX_CONTROL);
    }
    frame_free(&m);
    if (error != OK) {
        connection_close(&p->io, error);
    }
    return error;
}

Err scheduler_client_message(void *context, Connection *connection, Frame *frame) {
    Peer *peer = context;
    if (!peer->user[0]) {
        return scheduler_client_login(context, connection, frame);
    }
    uint64_t now = 0;
    Err error = monotonic_now(&now);
    if (error != OK) {
        return error;
    }
    return handle_command(peer, frame, now);
}
