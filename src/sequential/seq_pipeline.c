/* seq_pipeline — Sequential baseline for multi-file log analysis.
 * Processes all files sequentially, one chunk at a time.
 * No parallelism, no synchronization. Performance baseline. */
#define _POSIX_C_SOURCE 200809L
#include "bench.h"
#include "pipeline.h"
#include "parser.h"
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static size_t process_file(const char *path, size_t chunk_size,
                           partial_result_t *pr) {
    int fd = open(path, O_RDONLY);
    if (fd < 0) { perror(path); return 0; }
    struct stat st;
    if (fstat(fd, &st) < 0) { close(fd); return 0; }
    size_t file_size = (size_t)st.st_size;

    char *buf = malloc(chunk_size + MAX_LINE_LEN);
    if (!buf) { close(fd); return 0; }

    size_t total_read = 0, leftover = 0;
    while (total_read < file_size) {
        size_t to_read = chunk_size;
        if (total_read + to_read > file_size) to_read = file_size - total_read;
        ssize_t n = read(fd, buf + leftover, to_read);
        if (n <= 0) break;
        total_read += (size_t)n;
        size_t avail = leftover + (size_t)n;
        size_t use = avail;
        if (total_read < file_size) {
            while (use > 0 && buf[use - 1] != '\n') use--;
        }
        process_chunk(buf, use, pr);
        leftover = avail - use;
        if (leftover > 0) memmove(buf, buf + use, leftover);
    }
    if (leftover > 0) process_chunk(buf, leftover, pr);

    free(buf);
    close(fd);
    return file_size;
}

int main(int argc, char **argv) {
    cli_args_t args;
    if (parse_args(argc, argv, &args) < 0) return 1;

    partial_result_t pr;
    partial_init(&pr);
    final_result_t result;
    final_init(&result);

    double t0 = bench_now_ms();

    size_t total_bytes = 0;
    for (int i = 0; i < args.num_files; ++i) {
        total_bytes += process_file(args.files[i], args.chunk_size, &pr);
    }

    double t1 = bench_now_ms();

    result_reduce(&result, &pr);
    result.total_bytes = total_bytes;
    result.num_files = args.num_files;
    result.elapsed_ms = t1 - t0;
    result.time_read_ms = t1 - t0;  /* sequential: all time is combined */
    result.time_parse_ms = t1 - t0;
    result.time_aggregate_ms = 0;

    print_result_json("seq_pipeline", 1, args.num_files, &result);

    if (args.output_csv)
        export_result_csv(args.output_csv, "seq_pipeline", 1, &result);

    return 0;
}
