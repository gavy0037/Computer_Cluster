#include "internal.h"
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
