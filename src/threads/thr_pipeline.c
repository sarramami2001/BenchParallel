/* thr_pipeline — Multi-threaded log analysis with integrated sync patterns.
 *
 * PRODUCER/CONSUMER: Reader thread fills bounded ring buffer with chunks
 *   from multiple files. Worker threads consume and analyze.
 *
 * SLEEPING BARBER: Workers sleep on cond_wait (empty ring). Reader signals
 *   one worker per chunk deposited. Ring capacity = waiting room chairs.
 *   All workers idle when no data → no CPU waste.
 *
 * DINING PHILOSOPHERS: Workers merge partial results into shared final_result.
 *   Asymmetric mutex ordering (even: left→right, odd: right→left) prevents
 *   deadlock during concurrent aggregation.
 */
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
#include <pthread.h>

/* ───── Producer/Consumer + Sleeping Barber state ───── */
static ring_buffer_t     ring;
static pthread_mutex_t   ring_mtx = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t    cond_full  = PTHREAD_COND_INITIALIZER;
static pthread_cond_t    cond_empty = PTHREAD_COND_INITIALIZER;

/* ───── Dining Philosophers state ───── */
static pthread_mutex_t  *phil_forks;
static final_result_t    shared_result;

static void phil_lock(void *locks, int i)   { pthread_mutex_lock(&((pthread_mutex_t *)locks)[i]); }
static void phil_unlock(void *locks, int i) { pthread_mutex_unlock(&((pthread_mutex_t *)locks)[i]); }

typedef struct { int id; int n_workers; size_t buf_size; } worker_arg_t;

/* ───── Worker (Barber) thread ───── */
static void *worker_thread(void *arg) {
    worker_arg_t *wa = (worker_arg_t *)arg;
    partial_result_t pr;
    partial_init(&pr);

    /* Local buffer: copy slot data before releasing slot to avoid
       producer overwriting it when ring wraps around */
    char *local_buf = malloc(wa->buf_size);
    if (!local_buf) { perror("malloc worker buf"); return NULL; }

    while (1) {
        /* SLEEPING BARBER: sleep until work arrives */
        pthread_mutex_lock(&ring_mtx);
        while (ring.count == 0 && !ring.done)
            pthread_cond_wait(&cond_empty, &ring_mtx);

        if (ring.count == 0 && ring.done) {
            pthread_mutex_unlock(&ring_mtx);
            break;
        }

        /* PRODUCER/CONSUMER: dequeue from bounded buffer */
        int slot = ring.tail;
        size_t len = ring.used[slot];
        memcpy(local_buf, ring.slots[slot], len);
        ring.tail = (ring.tail + 1) % RING_SLOTS;
        ring.count--;
        pthread_cond_signal(&cond_full);
        pthread_mutex_unlock(&ring_mtx);

        /* CPU-intensive analysis */
        process_chunk(local_buf, len, &pr);
    }

    free(local_buf);

    /* DINING PHILOSOPHERS: merge partial → shared with anti-deadlock */
    philosophers_merge(&shared_result, &pr,
                       wa->id, wa->n_workers,
                       phil_forks, phil_lock, phil_unlock);
    return NULL;
}

int main(int argc, char **argv) {
    cli_args_t args;
    if (parse_args(argc, argv, &args) < 0) return 1;

    size_t slot_size = args.chunk_size + MAX_LINE_LEN;
    if (ring_init(&ring, slot_size) < 0) { perror("ring_init"); return 1; }
    final_init(&shared_result);

    phil_forks = calloc(args.workers, sizeof(pthread_mutex_t));
    for (int i = 0; i < args.workers; ++i)
        pthread_mutex_init(&phil_forks[i], NULL);

    pthread_t *threads = calloc(args.workers, sizeof(pthread_t));
    worker_arg_t *wargs = calloc(args.workers, sizeof(worker_arg_t));
    for (int i = 0; i < args.workers; ++i) {
        wargs[i] = (worker_arg_t){ i, args.workers, slot_size };
        pthread_create(&threads[i], NULL, worker_thread, &wargs[i]);
    }

    double t0 = bench_now_ms();
    size_t total_bytes = 0;

    /* PRODUCER: read all files, feed ring buffer */
    for (int fi = 0; fi < args.num_files; ++fi) {
        int fd = open(args.files[fi], O_RDONLY);
        if (fd < 0) { perror(args.files[fi]); continue; }
        struct stat st;
        if (fstat(fd, &st) < 0) { close(fd); continue; }
        size_t file_size = (size_t)st.st_size;
        total_bytes += file_size;

        size_t file_read = 0, leftover = 0;
        char leftover_buf[MAX_LINE_LEN];

        while (file_read < file_size) {
            pthread_mutex_lock(&ring_mtx);
            while (ring.count == RING_SLOTS)
                pthread_cond_wait(&cond_full, &ring_mtx);
            int slot = ring.head;
            pthread_mutex_unlock(&ring_mtx);

            char *dst = ring.slots[slot];
            if (leftover > 0) memcpy(dst, leftover_buf, leftover);

            size_t to_read = args.chunk_size;
            if (file_read + to_read > file_size) to_read = file_size - file_read;
            ssize_t n = read(fd, dst + leftover, to_read);
            if (n <= 0) break;
            file_read += (size_t)n;
            size_t avail = leftover + (size_t)n;

            size_t use = avail;
            if (file_read < file_size) {
                while (use > 0 && dst[use - 1] != '\n') use--;
            }
            leftover = avail - use;
            if (leftover > 0 && leftover < MAX_LINE_LEN)
                memcpy(leftover_buf, dst + use, leftover);
            else leftover = 0;

            pthread_mutex_lock(&ring_mtx);
            ring.used[slot] = use;
            ring.head = (ring.head + 1) % RING_SLOTS;
            ring.count++;
            /* SLEEPING BARBER: wake one sleeping worker */
            pthread_cond_signal(&cond_empty);
            pthread_mutex_unlock(&ring_mtx);
        }

        /* Flush final leftover for this file */
        if (leftover > 0) {
            pthread_mutex_lock(&ring_mtx);
            while (ring.count == RING_SLOTS)
                pthread_cond_wait(&cond_full, &ring_mtx);
            int slot = ring.head;
            memcpy(ring.slots[slot], leftover_buf, leftover);
            ring.used[slot] = leftover;
            ring.head = (ring.head + 1) % RING_SLOTS;
            ring.count++;
            pthread_cond_signal(&cond_empty);
            pthread_mutex_unlock(&ring_mtx);
        }
        close(fd);
    }

    double t_read_done = bench_now_ms();

    /* Signal completion */
    pthread_mutex_lock(&ring_mtx);
    ring.done = 1;
    pthread_cond_broadcast(&cond_empty);
    pthread_mutex_unlock(&ring_mtx);

    for (int i = 0; i < args.workers; ++i)
        pthread_join(threads[i], NULL);

    double t1 = bench_now_ms();

    shared_result.total_bytes = total_bytes;
    shared_result.num_files = args.num_files;
    shared_result.elapsed_ms = t1 - t0;
    shared_result.time_read_ms = t_read_done - t0;
    shared_result.time_parse_ms = t1 - t0;
    shared_result.time_aggregate_ms = t1 - t_read_done;

    print_result_json("thr_pipeline", args.workers, args.num_files, &shared_result);

    if (args.output_csv)
        export_result_csv(args.output_csv, "thr_pipeline", args.workers, &shared_result);

    for (int i = 0; i < args.workers; ++i) pthread_mutex_destroy(&phil_forks[i]);
    free(phil_forks); free(threads); free(wargs);
    ring_destroy(&ring);
    return 0;
}
