/* proc_mq_pipeline — Multi-process log analysis with POSIX message queues.
 *
 * PRODUCER/CONSUMER: Parent sends work messages (offsets) via bounded MQ.
 *   Children consume work messages. MQ max depth = bounded buffer.
 *
 * SLEEPING BARBER: Children block on mq_receive() (sleeping barber).
 *   Parent mq_send() wakes one child. Poison pill = shop closing.
 *   MQ capacity = waiting room chairs.
 *
 * DINING PHILOSOPHERS: Results stored in shared memory (one slot per worker).
 *   No lock contention since each worker writes its own slot;
 *   parent reduces sequentially after join.
 *
 * IPC combination: MQ (dispatch) + mmap shared memory (results).
 */
#define _POSIX_C_SOURCE 200809L
#include "bench.h"
#include "pipeline.h"
#include "parser.h"
#include <fcntl.h>
#include <unistd.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <mqueue.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MQ_WORK   "/logpipe_mq_work"
#define SHM_RES   "/logpipe_mq_results"

typedef struct {
    int    file_idx;
    size_t offset;
    size_t length;
    int    stop;
} work_msg_t;

static void cleanup(void) {
    mq_unlink(MQ_WORK);
    shm_unlink(SHM_RES);
}

int main(int argc, char **argv) {
    cli_args_t args;
    if (parse_args(argc, argv, &args) < 0) return 1;

    /* mmap all files (children inherit mappings after fork) */
    char  *file_maps[MAX_FILES];
    size_t file_sizes[MAX_FILES];
    size_t total_bytes = 0;

    for (int i = 0; i < args.num_files; ++i) {
        int fd = open(args.files[i], O_RDONLY);
        if (fd < 0) { perror(args.files[i]); return 1; }
        struct stat st;
        if (fstat(fd, &st) < 0) { close(fd); return 1; }
        file_sizes[i] = (size_t)st.st_size;
        total_bytes += file_sizes[i];
        file_maps[i] = mmap(NULL, file_sizes[i], PROT_READ, MAP_PRIVATE, fd, 0);
        if (file_maps[i] == MAP_FAILED) { perror("mmap"); return 1; }
        close(fd);
    }

    cleanup();
    atexit(cleanup);

    /* Work queue (small messages only) */
    struct mq_attr work_attr = { .mq_maxmsg = 10, .mq_msgsize = sizeof(work_msg_t) };
    mqd_t mq_work = mq_open(MQ_WORK, O_CREAT | O_RDWR, 0600, &work_attr);
    if (mq_work == (mqd_t)-1) { perror("mq_open"); return 1; }

    /* Shared memory for results (one partial_result_t per worker) */
    size_t res_shm_size = sizeof(partial_result_t) * args.workers;
    int res_fd = shm_open(SHM_RES, O_CREAT | O_RDWR, 0600);
    if (res_fd < 0) { perror("shm_open results"); return 1; }
    if (ftruncate(res_fd, res_shm_size) < 0) { perror("ftruncate"); return 1; }
    partial_result_t *results = mmap(NULL, res_shm_size,
                                     PROT_READ|PROT_WRITE, MAP_SHARED, res_fd, 0);
    if (results == MAP_FAILED) { perror("mmap results"); return 1; }
    for (int i = 0; i < args.workers; ++i) partial_init(&results[i]);

    pid_t *pids = calloc(args.workers, sizeof(pid_t));
    double t0 = bench_now_ms();

    for (int i = 0; i < args.workers; ++i) {
        pid_t pid = fork();
        if (pid < 0) { perror("fork"); return 1; }
        if (pid == 0) {
            partial_result_t *my_result = &results[i];

            /* SLEEPING BARBER: child sleeps on mq_receive() */
            while (1) {
                work_msg_t msg;
                unsigned prio;
                ssize_t n = mq_receive(mq_work, (char *)&msg, sizeof(msg), &prio);
                if (n < (ssize_t)sizeof(msg)) break;
                if (msg.stop) break;

                process_chunk(file_maps[msg.file_idx] + msg.offset,
                              msg.length, my_result);
            }

            mq_close(mq_work);
            for (int j = 0; j < args.num_files; ++j)
                munmap(file_maps[j], file_sizes[j]);
            munmap(results, res_shm_size);
            _exit(0);
        }
        pids[i] = pid;
    }

    /* PRODUCER: divide all files into chunks, send work messages */
    for (int fi = 0; fi < args.num_files; ++fi) {
        size_t offset = 0;
        while (offset < file_sizes[fi]) {
            size_t end = offset + args.chunk_size;
            if (end > file_sizes[fi]) end = file_sizes[fi];
            if (end < file_sizes[fi]) {
                while (end < file_sizes[fi] && file_maps[fi][end] != '\n') end++;
                if (end < file_sizes[fi]) end++;
            }
            work_msg_t msg = { fi, offset, end - offset, 0 };
            mq_send(mq_work, (const char *)&msg, sizeof(msg), 0);
            offset = end;
        }
    }

    double t_read_done = bench_now_ms();

    /* SLEEPING BARBER: poison pills (shop closing) */
    for (int i = 0; i < args.workers; ++i) {
        work_msg_t poison = { 0, 0, 0, 1 };
        mq_send(mq_work, (const char *)&poison, sizeof(poison), 0);
    }

    for (int i = 0; i < args.workers; ++i) { int s; waitpid(pids[i], &s, 0); }
    double t1 = bench_now_ms();

    /* REDUCE: merge all partial results */
    final_result_t final;
    final_init(&final);
    for (int i = 0; i < args.workers; ++i)
        result_reduce(&final, &results[i]);

    final.total_bytes = total_bytes;
    final.num_files = args.num_files;
    final.elapsed_ms = t1 - t0;
    final.time_read_ms = t_read_done - t0;
    final.time_parse_ms = t1 - t0;
    final.time_aggregate_ms = t1 - t_read_done;

    print_result_json("proc_mq_pipeline", args.workers, args.num_files, &final);

    if (args.output_csv)
        export_result_csv(args.output_csv, "proc_mq_pipeline", args.workers, &final);

    mq_close(mq_work);
    munmap(results, res_shm_size);
    for (int i = 0; i < args.num_files; ++i) munmap(file_maps[i], file_sizes[i]);
    free(pids);
    return 0;
}
