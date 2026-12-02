// cooperative checkpointing job: resumes from $OSN_CHECKPOINT_DIR/state and saves after every step
#define _POSIX_C_SOURCE 200809L
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

static volatile sig_atomic_t stop;
static void on_term(int n){ (void)n; stop = 1; }

static void save(const char *dir, int step){
    char tmp[4096], path[4096];
    snprintf(tmp, sizeof tmp, "%s/state.tmp", dir);
    snprintf(path, sizeof path, "%s/state", dir);
    FILE *f = fopen(tmp, "w");
    if(!f) return;
    fprintf(f, "%d\n", step);
    if(fclose(f) == 0) rename(tmp, path); // atomic replace,never a half-written state
}

int main(void){
    const char *dir = getenv("OSN_CHECKPOINT_DIR");
    const char *env = getenv("OSN_EXAMPLE_STEPS");
    int steps = env ? atoi(env) : 20, step = 0;
    signal(SIGTERM, on_term);
    setvbuf(stdout, NULL, _IOLBF, 0);
    if(dir){
        char path[4096];
        snprintf(path, sizeof path, "%s/state", dir);
        FILE *f = fopen(path, "r");
        if(f){
            if(fscanf(f, "%d", &step) == 1) printf("resuming from step %d\n", step);
            fclose(f);
        }
    }
    struct timespec pause = {0, 250000000};
    while(step < steps){
        if(stop){
            if(dir) save(dir, step);
            printf("final checkpoint saved for migration\n");
            return 0;
        }
        printf("step %d\n", ++step);
        if(dir) save(dir, step);
        nanosleep(&pause, NULL);
    }
    printf("all steps completed\n");
    return 0;
}
