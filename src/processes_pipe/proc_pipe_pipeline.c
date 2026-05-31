/* proc_pipe_pipeline — Multi-process log analysis with anonymous pipes.
 *
 * PRODUCER/CONSUMER: Parent reads files and distributes chunks to N children
 *   via pipes. Pipe buffer capacity = bounded buffer.
 *
 * SLEEPING BARBER: Each child blocks on read() (sleeping) until parent sends
 *   a chunk (customer arrives). Round-robin dispatch.
 *
 * DINING PHILOSOPHERS: Results flow back sequentially via result pipes.
 *   No concurrent contention on shared state (serialized by pipe ordering).
 */
#define _POSIX_C_SOURCE 200809L
#include "bench.h"
#include "pipeline.h"
#include "parser.h"
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

int main(int argc, char **argv) {
    cli_args_t args;
    if (parse_args(argc, argv, &args) < 0) return 1;

    int (*data_pipe)[2]   = calloc(args.workers, sizeof(int[2]));
    int (*result_pipe)[2] = calloc(args.workers, sizeof(int[2]));
    pid_t *pids = calloc(args.workers, sizeof(pid_t));
    if (!data_pipe || !result_pipe || !pids) { perror("calloc"); return 1; }

    for (int i = 0; i < args.workers; ++i) {
        if (pipe(data_pipe[i]) < 0 || pipe(result_pipe[i]) < 0) {
            perror("pipe"); return 1;
        }
    }

    double t0 = bench_now_ms();

    for (int i = 0; i < args.workers; ++i) {
        pid_t pid = fork();
        if (pid < 0) { perror("fork"); return 1; }
        if (pid == 0) {
            close(data_pipe[i][1]);
            close(result_pipe[i][0]);
            for (int j = 0; j < args.workers; ++j) {
                if (j != i) {
                    close(data_pipe[j][0]); close(data_pipe[j][1]);
                    close(result_pipe[j][0]); close(result_pipe[j][1]);
                }
            }

            /* CONSUMER/BARBER: child sleeps on read(), wakes on chunk */
            partial_result_t pr;
            partial_init(&pr);
            char *buf = malloc(args.chunk_size + MAX_LINE_LEN);
            if (!buf) _exit(1);

            while (1) {
                uint32_t chunk_len;
                ssize_t n = read(data_pipe[i][0], &chunk_len, sizeof(chunk_len));
                if (n <= 0 || chunk_len == 0) break;

                size_t got = 0;
                while (got < chunk_len) {
                    n = read(data_pipe[i][0], buf + got, chunk_len - got);
                    if (n <= 0) break;
                    got += (size_t)n;
                }
                if (got > 0) process_chunk(buf, got, &pr);
            }

            ssize_t w = write(result_pipe[i][1], &pr, sizeof(pr));
            (void)w;
            close(data_pipe[i][0]);
            close(result_pipe[i][1]);
            free(buf);
            _exit(0);
        }
        pids[i] = pid;
    }

    for (int i = 0; i < args.workers; ++i) {
        close(data_pipe[i][0]);
        close(result_pipe[i][1]);
    }

    /* PRODUCER: read all files, distribute chunks round-robin */
    char *read_buf = malloc(args.chunk_size + MAX_LINE_LEN);
    if (!read_buf) { perror("malloc"); return 1; }
    size_t total_bytes = 0;
    int next_worker = 0;

    for (int fi = 0; fi < args.num_files; ++fi) {
        int fd = open(args.files[fi], O_RDONLY);
        if (fd < 0) { perror(args.files[fi]); continue; }
        struct stat st;
        if (fstat(fd, &st) < 0) { close(fd); continue; }
        size_t file_size = (size_t)st.st_size;
        total_bytes += file_size;

        size_t file_read = 0, leftover = 0;
        while (file_read < file_size) {
            size_t to_read = args.chunk_size;
            if (file_read + to_read > file_size) to_read = file_size - file_read;
            ssize_t n = read(fd, read_buf + leftover, to_read);
            if (n <= 0) break;
            file_read += (size_t)n;
            size_t avail = leftover + (size_t)n;
            size_t use = avail;
            if (file_read < file_size) {
                while (use > 0 && read_buf[use - 1] != '\n') use--;
            }

            uint32_t chunk_len = (uint32_t)use;
            ssize_t w = write(data_pipe[next_worker][1], &chunk_len, sizeof(chunk_len));
            (void)w;
            size_t sent = 0;
            while (sent < use) {
                w = write(data_pipe[next_worker][1], read_buf + sent, use - sent);
                if (w <= 0) break;
                sent += (size_t)w;
            }
            next_worker = (next_worker + 1) % args.workers;
            leftover = avail - use;
            if (leftover > 0) memmove(read_buf, read_buf + use, leftover);
        }

        if (leftover > 0) {
            uint32_t chunk_len = (uint32_t)leftover;
            ssize_t w = write(data_pipe[next_worker][1], &chunk_len, sizeof(chunk_len));
            (void)w;
            w = write(data_pipe[next_worker][1], read_buf, leftover);
            (void)w;
            next_worker = (next_worker + 1) % args.workers;
            leftover = 0;
        }
        close(fd);
    }

    double t_read_done = bench_now_ms();

    for (int i = 0; i < args.workers; ++i) {
        uint32_t zero = 0;
        ssize_t w = write(data_pipe[i][1], &zero, sizeof(zero));
        (void)w;
        close(data_pipe[i][1]);
    }

    /* REDUCE: collect results */
    final_result_t final;
    final_init(&final);
    for (int i = 0; i < args.workers; ++i) {
        partial_result_t pr;
        ssize_t n = read(result_pipe[i][0], &pr, sizeof(pr));
        if (n == sizeof(pr)) result_reduce(&final, &pr);
        close(result_pipe[i][0]);
    }

    for (int i = 0; i < args.workers; ++i) { int s; waitpid(pids[i], &s, 0); }
    double t1 = bench_now_ms();

    final.total_bytes = total_bytes;
    final.num_files = args.num_files;
    final.elapsed_ms = t1 - t0;
    final.time_read_ms = t_read_done - t0;
    final.time_parse_ms = t1 - t0;
    final.time_aggregate_ms = t1 - t_read_done;

    print_result_json("proc_pipe_pipeline", args.workers, args.num_files, &final);

    if (args.output_csv)
        export_result_csv(args.output_csv, "proc_pipe_pipeline", args.workers, &final);

    free(read_buf); free(data_pipe); free(result_pipe); free(pids);
    return 0;
}
