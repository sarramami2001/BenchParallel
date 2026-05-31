#define _POSIX_C_SOURCE 200809L
#include "bench.h"
#include <time.h>
#include <stdlib.h>
#include <string.h>
#include <dirent.h>
#include <sys/stat.h>

double bench_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000.0 + ts.tv_nsec / 1.0e6;
}

int parse_args(int argc, char **argv, cli_args_t *args) {
    memset(args, 0, sizeof(*args));
    args->workers    = 1;
    args->chunk_size = 4 * 1024 * 1024;
    args->output_csv = NULL;

    for (int i = 1; i < argc; ++i) {
        if (strcmp(argv[i], "--workers") == 0 && i + 1 < argc) {
            args->workers = atoi(argv[++i]);
            if (args->workers < 1) args->workers = 1;
            if (args->workers > 64) args->workers = 64;
        } else if (strcmp(argv[i], "--chunk-size") == 0 && i + 1 < argc) {
            args->chunk_size = (size_t)atol(argv[++i]);
            if (args->chunk_size < 4096) args->chunk_size = 4096;
        } else if (strcmp(argv[i], "--csv") == 0 && i + 1 < argc) {
            args->output_csv = argv[++i];
        } else if (argv[i][0] != '-') {
            /* Could be a file or directory */
            struct stat st;
            if (stat(argv[i], &st) == 0) {
                if (S_ISDIR(st.st_mode)) {
                    discover_log_files(argv[i], args);
                } else if (args->num_files < MAX_FILES) {
                    args->files[args->num_files++] = argv[i];
                }
            }
        }
    }
    if (args->num_files == 0) {
        fprintf(stderr, "usage: %s <file|dir>... [--workers N] [--chunk-size X] [--csv out.csv]\n", argv[0]);
        return -1;
    }
    return 0;
}

int discover_log_files(const char *dir, cli_args_t *args) {
    DIR *d = opendir(dir);
    if (!d) return -1;

    struct dirent *ent;
    static char paths[MAX_FILES][512];
    int idx = 0;

    while ((ent = readdir(d)) != NULL && args->num_files < MAX_FILES) {
        size_t len = strlen(ent->d_name);
        if (len > 4 && strcmp(ent->d_name + len - 4, ".log") == 0) {
            snprintf(paths[args->num_files], 512, "%s/%s", dir, ent->d_name);
            args->files[args->num_files] = paths[args->num_files];
            args->num_files++;
            idx++;
        }
    }
    closedir(d);
    return idx;
}
