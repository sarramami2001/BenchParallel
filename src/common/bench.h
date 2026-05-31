#ifndef BENCH_H
#define BENCH_H
/*
 * bench.h — CLI parsing, high-resolution timing, structured JSON output.
 * Supports multi-file input (directory or file list).
 */
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

#define MAX_FILES 64

double bench_now_ms(void);

typedef struct {
    const char *files[MAX_FILES];
    int         num_files;
    int         workers;
    size_t      chunk_size;
    const char *output_csv;   /* optional CSV output path */
} cli_args_t;

int parse_args(int argc, char **argv, cli_args_t *args);

/* Discover .log files in a directory */
int discover_log_files(const char *dir, cli_args_t *args);

#endif
