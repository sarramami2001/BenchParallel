#ifndef PIPELINE_H
#define PIPELINE_H
/*
 * pipeline.h — Core pipeline infrastructure with integrated sync patterns.
 *
 * THREE SYNCHRONIZATION MODELS (structural, not demos):
 *
 * 1. PRODUCER/CONSUMER — Bounded ring buffer for I/O→Analysis overlap.
 *    Reader produces file chunks; workers consume and analyze.
 *    Semaphores: empty_slots, full_slots, mutex.
 *
 * 2. SLEEPING BARBER — Worker dispatch under variable load.
 *    Workers sleep when no work; chunk arrival wakes one worker.
 *    Ring capacity = waiting room chairs.
 *
 * 3. DINING PHILOSOPHERS — Contention-free parallel aggregation.
 *    Multiple workers merge into shared stats (error dict, service dict).
 *    Asymmetric lock ordering prevents deadlock.
 */
#include <stddef.h>
#include <stdint.h>

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        CONSTANTS & LIMITS                                  */
/* ═══════════════════════════════════════════════════════════════════════════ */

#define RING_SLOTS      8
#define MAX_LINE_LEN    4096
#define MAX_TOP_ENTRIES 32      /* top errors / top services */
#define MAX_SERVICES    64
#define MAX_HOSTS       32
#define NUM_SEVERITY    5       /* DEBUG, INFO, WARNING, ERROR, CRITICAL */
#define NUM_ANOMALIES   9       /* anomaly types */
#define HOURS_IN_DAY    24

/* Severity levels */
#define SEV_DEBUG    0
#define SEV_INFO     1
#define SEV_WARNING  2
#define SEV_ERROR    3
#define SEV_CRITICAL 4

/* Anomaly types */
#define ANOMALY_TIMEOUT          0
#define ANOMALY_CONN_REFUSED     1
#define ANOMALY_AUTH_FAILED      2
#define ANOMALY_OOM              3
#define ANOMALY_DISK_FULL        4
#define ANOMALY_SEGFAULT         5
#define ANOMALY_SVC_UNAVAIL      6
#define ANOMALY_NET_FAILURE      7
#define ANOMALY_DB_FAILURE       8

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                           DATA STRUCTURES                                  */
/* ═══════════════════════════════════════════════════════════════════════════ */

/* Parsed log event */
typedef struct {
    double   timestamp;          /* epoch seconds */
    int      hour;               /* 0-23 */
    int      severity;           /* SEV_* */
    uint32_t host_hash;
    uint32_t service_hash;
    uint32_t message_hash;
    int      anomaly_type;       /* -1 if none, else ANOMALY_* */
    char     host[64];
    char     service[64];
    char     message[256];
    int      valid;
} log_event_t;

/* Top-N entry (error message or service) */
typedef struct {
    uint32_t hash;
    uint64_t count;
    char     name[128];
} top_entry_t;

/* Per-worker partial result (MAP output) */
typedef struct {
    uint64_t    lines;
    uint64_t    events;
    uint64_t    severity_counts[NUM_SEVERITY];
    uint64_t    anomaly_counts[NUM_ANOMALIES];
    uint64_t    hourly_events[HOURS_IN_DAY];
    uint64_t    hourly_errors[HOURS_IN_DAY];
    size_t      bytes_processed;

    /* Top errors */
    top_entry_t top_errors[MAX_TOP_ENTRIES];
    int         top_errors_used;

    /* Top impacted services */
    top_entry_t top_services[MAX_TOP_ENTRIES];
    int         top_services_used;

    /* Top hosts with errors */
    top_entry_t top_hosts[MAX_TOP_ENTRIES];
    int         top_hosts_used;
} partial_result_t;

/* Global aggregated result (REDUCE output) */
typedef struct {
    uint64_t    total_lines;
    uint64_t    total_events;
    uint64_t    total_bytes;
    uint64_t    severity_counts[NUM_SEVERITY];
    uint64_t    anomaly_counts[NUM_ANOMALIES];
    uint64_t    hourly_events[HOURS_IN_DAY];
    uint64_t    hourly_errors[HOURS_IN_DAY];
    int         num_files;

    /* Top errors */
    top_entry_t top_errors[MAX_TOP_ENTRIES];
    int         top_errors_used;

    /* Top services */
    top_entry_t top_services[MAX_TOP_ENTRIES];
    int         top_services_used;

    /* Top hosts */
    top_entry_t top_hosts[MAX_TOP_ENTRIES];
    int         top_hosts_used;

    /* Timing breakdown */
    double      time_read_ms;
    double      time_parse_ms;
    double      time_aggregate_ms;
    double      elapsed_ms;
} final_result_t;

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        RING BUFFER (Producer/Consumer)                     */
/* ═══════════════════════════════════════════════════════════════════════════ */

typedef struct {
    char   *slots[RING_SLOTS];
    size_t  slot_size;
    size_t  used[RING_SLOTS];
    int     head;
    int     tail;
    int     done;
    int     count;
} ring_buffer_t;

int  ring_init(ring_buffer_t *rb, size_t slot_size);
void ring_destroy(ring_buffer_t *rb);

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        RESULT OPERATIONS                                   */
/* ═══════════════════════════════════════════════════════════════════════════ */

void partial_init(partial_result_t *p);
void final_init(final_result_t *f);
void result_reduce(final_result_t *dst, const partial_result_t *src);

/* Dining Philosophers merge with anti-deadlock */
typedef void (*lock_fn)(void *locks, int index);
typedef void (*unlock_fn)(void *locks, int index);

void philosophers_merge(final_result_t *dst, const partial_result_t *src,
                        int id, int n, void *locks,
                        lock_fn do_lock, unlock_fn do_unlock);

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        JSON OUTPUT                                          */
/* ═══════════════════════════════════════════════════════════════════════════ */

void print_result_json(const char *variant, int workers, int num_files,
                       const final_result_t *result);

void export_result_csv(const char *path, const char *variant, int workers,
                       const final_result_t *result);

#endif
