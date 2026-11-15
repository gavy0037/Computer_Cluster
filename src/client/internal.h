#ifndef CLUSTER_CLIENT_INTERNAL_H
#define CLUSTER_CLIENT_INTERNAL_H

#include "protocol.h"
#include "net.h"
#include "discovery.h"
#include "time.h"

typedef enum {
    CMD_NODES, // List all workers and their current resource usage/status
    CMD_SUBMIT,  // Submit a new job to the cluster
    CMD_STATUS,  // Check the current state and location of a specific job ID
    CMD_LOGS,    // Retrieve or stream the output (stdout/stderr) of a job
    CMD_CANCEL,    // Kill or remove a specific job from the queue
    CMD_MIGRATE,  // Move a running job to another worker using a checkpoint
    CMD_CRONS,     // List all active recurring job templates
    CMD_CANCEL_CRON, // Stop a recurring job template from spawning new jobs
    CMD_EXIT      // Close the client and disconnect
} CommandKind;

typedef struct {
    CommandKind kind;      // The actual command the user typed 
    SubmitRequest submit;  // The parsed options and limits (only valid if kind is CMD_SUBMIT)
    uint64_t id;           // The target job or template ID 
    bool follow;           // True if the user used '-f' with 'logs' to stream output live
} Command;

bool username_valid(const char *name);
Err parse_submit(const char *line, SubmitRequest *out, ErrorDetail *why);
Err validate_submit(const SubmitRequest *in, ErrorDetail *why);
Err parse_command(const char *line, Command *out, ErrorDetail *why);
void command_free(Command *command);

#endif