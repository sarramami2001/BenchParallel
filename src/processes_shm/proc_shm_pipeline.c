/* proc_shm_pipeline — Multi-process log analysis with shared memory.
 *
 * All 3 synchronization patterns are explicit and concurrent:
 *
 * PRODUCER/CONSUMER: Parent streams file chunks into shared ring buffer.
 *   N children consume from ring. Named semaphores enforce bounded buffer.
 *
 * SLEEPING BARBER: Children are barbers (sem_wait on full = sleeping).
 *   Parent sem_post(full) = customer arrives → wakes one barber.
 *   RING_SLOTS = waiting room chairs.
 *
 * DINING PHILOSOPHERS: Children merge results into shared final_result.
 *   Named fork semaphores with asymmetric ordering prevent deadlock
 *   during concurrent writes to shared statistics structures.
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
#include <semaphore.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define SHM_NAME   "/logpipe_shm"
#define SEM_FULL   "/logpipe_full"
#define SEM_EMPTY  "/logpipe_empty"
#define SEM_MTX    "/logpipe_mtx"
#define SEM_FORK   "/logpipe_fork_"

typedef struct {
    int             head;
    int             tail;
    int             done;
    int             count;
    size_t          slot_used[RING_SLOTS];
    final_result_t  shared_result;
} shm_layout_t;

static void cleanup(void) {
    shm_unlink(SHM_NAME);
    sem_unlink(SEM_FULL);
    sem_unlink(SEM_EMPTY);
    sem_unlink(SEM_MTX);
    char name[64];
    for (int i = 0; i < 64; ++i) {
        snprintf(name, sizeof(name), "%s%d", SEM_FORK, i);
        sem_unlink(name);
    }
}

int main(int argc, char **argv) {
    cli_args_t args;
    if (parse_args(argc, argv, &args) < 0) return 1;

    cleanup();
    atexit(cleanup);

    size_t slot_size = args.chunk_size + MAX_LINE_LEN;
    size_t shm_size = sizeof(shm_layout_t) + RING_SLOTS * slot_size;

    int shm_fd = shm_open(SHM_NAME, O_CREAT | O_RDWR, 0600);
    if (shm_fd < 0) { perror("shm_open"); return 1; }
    if (ftruncate(shm_fd, shm_size) < 0) { perror("ftruncate"); return 1; }
    void *shm_ptr = mmap(NULL, shm_size, PROT_READ|PROT_WRITE, MAP_SHARED, shm_fd, 0);
    if (shm_ptr == MAP_FAILED) { perror("mmap"); return 1; }

    shm_layout_t *layout = (shm_layout_t *)shm_ptr;
    memset(layout, 0, sizeof(*layout));
    final_init(&layout->shared_result);
    char *ring_data = (char *)shm_ptr + sizeof(shm_layout_t);

    /* PRODUCER/CONSUMER semaphores (bounded buffer) */
    sem_t *sem_full  = sem_open(SEM_FULL, O_CREAT, 0600, 0);
    sem_t *sem_empty = sem_open(SEM_EMPTY, O_CREAT, 0600, RING_SLOTS);
    sem_t *sem_mtx   = sem_open(SEM_MTX, O_CREAT, 0600, 1);
    if (sem_full == SEM_FAILED || sem_empty == SEM_FAILED || sem_mtx == SEM_FAILED) {
        perror("sem_open"); return 1;
    }

    /* DINING PHILOSOPHERS fork semaphores */
    sem_t **phil_fork = calloc(args.workers, sizeof(sem_t *));
    for (int i = 0; i < args.workers; ++i) {
        char name[64];
        snprintf(name, sizeof(name), "%s%d", SEM_FORK, i);
        phil_fork[i] = sem_open(name, O_CREAT, 0600, 1);
        if (phil_fork[i] == SEM_FAILED) { perror("sem_open fork"); return 1; }
    }

    pid_t *pids = calloc(args.workers, sizeof(pid_t));
    double t0 = bench_now_ms();

    for (int i = 0; i < args.workers; ++i) {
        pid_t pid = fork();
        if (pid < 0) { perror("fork"); return 1; }
        if (pid == 0) {
            partial_result_t pr;
            partial_init(&pr);

            /* Local buffer: copy slot data before releasing to avoid
               producer overwriting when ring wraps around */
            char *local_buf = malloc(slot_size);
            if (!local_buf) { perror("malloc worker buf"); _exit(1); }

            /* SLEEPING BARBER: worker sleeps on sem_wait(sem_full) */
            while (1) {
                sem_wait(sem_full);
                sem_wait(sem_mtx);
                if (layout->count == 0 && layout->done) {
                    sem_post(sem_mtx);
                    sem_post(sem_full);
                    break;
                }
                int slot = layout->tail;
                size_t len = layout->slot_used[slot];
                memcpy(local_buf, ring_data + slot * slot_size, len);
                layout->tail = (layout->tail + 1) % RING_SLOTS;
                layout->count--;
                sem_post(sem_mtx);
                sem_post(sem_empty);

                /* CPU-intensive log analysis */
                process_chunk(local_buf, len, &pr);
            }

            free(local_buf);

            /* DINING PHILOSOPHERS: merge with asymmetric fork ordering */
            int left  = i;
            int right = (i + 1) % args.workers;
            if (i % 2 == 0) {
                sem_wait(phil_fork[left]);
                sem_wait(phil_fork[right]);
            } else {
                sem_wait(phil_fork[right]);
                sem_wait(phil_fork[left]);
            }
            result_reduce(&layout->shared_result, &pr);
            sem_post(phil_fork[left]);
            sem_post(phil_fork[right]);

            for (int j = 0; j < args.workers; ++j) sem_close(phil_fork[j]);
            free(phil_fork);
            sem_close(sem_full); sem_close(sem_empty); sem_close(sem_mtx);
            munmap(shm_ptr, shm_size);
            _exit(0);
        }
        pids[i] = pid;
    }

    /* PRODUCER: stream all files into shared ring */
    size_t total_bytes = 0;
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
            sem_wait(sem_empty);
            sem_wait(sem_mtx);
            int slot = layout->head;
            sem_post(sem_mtx);

            char *slot_ptr = ring_data + slot * slot_size;
            if (leftover > 0) memcpy(slot_ptr, leftover_buf, leftover);

            size_t to_read = args.chunk_size;
            if (file_read + to_read > file_size) to_read = file_size - file_read;
            ssize_t n = read(fd, slot_ptr + leftover, to_read);
            if (n <= 0) break;
            file_read += (size_t)n;
            size_t avail = leftover + (size_t)n;

            size_t use = avail;
            if (file_read < file_size) {
                while (use > 0 && slot_ptr[use - 1] != '\n') use--;
            }
            leftover = avail - use;
            if (leftover > 0 && leftover < MAX_LINE_LEN)
                memcpy(leftover_buf, slot_ptr + use, leftover);
            else leftover = 0;

            layout->slot_used[slot] = use;
            sem_wait(sem_mtx);
            layout->head = (layout->head + 1) % RING_SLOTS;
            layout->count++;
            sem_post(sem_mtx);
            /* SLEEPING BARBER: wake one sleeping worker */
            sem_post(sem_full);
        }

        if (leftover > 0) {
            sem_wait(sem_empty);
            sem_wait(sem_mtx);
            int slot = layout->head;
            char *slot_ptr = ring_data + slot * slot_size;
            memcpy(slot_ptr, leftover_buf, leftover);
            layout->slot_used[slot] = leftover;
            layout->head = (layout->head + 1) % RING_SLOTS;
            layout->count++;
            sem_post(sem_mtx);
            sem_post(sem_full);
        }
        close(fd);
    }

    double t_read_done = bench_now_ms();

    /* Signal done + wake all workers */
    sem_wait(sem_mtx);
    layout->done = 1;
    sem_post(sem_mtx);
    for (int i = 0; i < args.workers; ++i) sem_post(sem_full);

    for (int i = 0; i < args.workers; ++i) { int s; waitpid(pids[i], &s, 0); }
    double t1 = bench_now_ms();

    final_result_t *r = &layout->shared_result;
    r->total_bytes = total_bytes;
    r->num_files = args.num_files;
    r->elapsed_ms = t1 - t0;
    r->time_read_ms = t_read_done - t0;
    r->time_parse_ms = t1 - t0;
    r->time_aggregate_ms = t1 - t_read_done;

    print_result_json("proc_shm_pipeline", args.workers, args.num_files, r);

    if (args.output_csv)
        export_result_csv(args.output_csv, "proc_shm_pipeline", args.workers, r);

    for (int i = 0; i < args.workers; ++i) sem_close(phil_fork[i]);
    free(phil_fork); free(pids);
    sem_close(sem_full); sem_close(sem_empty); sem_close(sem_mtx);
    munmap(shm_ptr, shm_size);
    return 0;
}
