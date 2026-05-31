#define _POSIX_C_SOURCE 200809L
#include "pipeline.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <float.h>

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        RING BUFFER                                          */
/* ═══════════════════════════════════════════════════════════════════════════ */

int ring_init(ring_buffer_t *rb, size_t slot_size) {
    memset(rb, 0, sizeof(*rb));
    rb->slot_size = slot_size;
    for (int i = 0; i < RING_SLOTS; ++i) {
        rb->slots[i] = malloc(slot_size);
        if (!rb->slots[i]) return -1;
    }
    return 0;
}

void ring_destroy(ring_buffer_t *rb) {
    for (int i = 0; i < RING_SLOTS; ++i) {
        free(rb->slots[i]);
        rb->slots[i] = NULL;
    }
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        RESULT INIT                                          */
/* ═══════════════════════════════════════════════════════════════════════════ */

void partial_init(partial_result_t *p) {
    memset(p, 0, sizeof(*p));
}

void final_init(final_result_t *f) {
    memset(f, 0, sizeof(*f));
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        TOP-N MERGE HELPER                                   */
/* ═══════════════════════════════════════════════════════════════════════════ */

static void merge_top_entries(top_entry_t *dst, int *dst_used,
                              const top_entry_t *src, int src_used) {
    for (int i = 0; i < src_used; ++i) {
        int found = 0;
        for (int j = 0; j < *dst_used; ++j) {
            if (dst[j].hash == src[i].hash) {
                dst[j].count += src[i].count;
                found = 1;
                break;
            }
        }
        if (!found && *dst_used < MAX_TOP_ENTRIES) {
            dst[*dst_used] = src[i];
            (*dst_used)++;
        }
    }
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        REDUCE (map-reduce merge)                            */
/* ═══════════════════════════════════════════════════════════════════════════ */

void result_reduce(final_result_t *dst, const partial_result_t *src) {
    dst->total_lines  += src->lines;
    dst->total_events += src->events;
    dst->total_bytes  += src->bytes_processed;

    for (int i = 0; i < NUM_SEVERITY; ++i)
        dst->severity_counts[i] += src->severity_counts[i];
    for (int i = 0; i < NUM_ANOMALIES; ++i)
        dst->anomaly_counts[i] += src->anomaly_counts[i];
    for (int i = 0; i < HOURS_IN_DAY; ++i) {
        dst->hourly_events[i] += src->hourly_events[i];
        dst->hourly_errors[i] += src->hourly_errors[i];
    }

    merge_top_entries(dst->top_errors, &dst->top_errors_used,
                      src->top_errors, src->top_errors_used);
    merge_top_entries(dst->top_services, &dst->top_services_used,
                      src->top_services, src->top_services_used);
    merge_top_entries(dst->top_hosts, &dst->top_hosts_used,
                      src->top_hosts, src->top_hosts_used);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        DINING PHILOSOPHERS MERGE                            */
/* ═══════════════════════════════════════════════════════════════════════════ */

void philosophers_merge(final_result_t *dst, const partial_result_t *src,
                        int id, int n, void *locks,
                        lock_fn do_lock, unlock_fn do_unlock) {
    int left  = id;
    int right = (id + 1) % n;

    /* Asymmetric ordering: even→(left,right), odd→(right,left) */
    if (id % 2 == 0) {
        do_lock(locks, left);
        do_lock(locks, right);
    } else {
        do_lock(locks, right);
        do_lock(locks, left);
    }

    result_reduce(dst, src);

    do_unlock(locks, left);
    do_unlock(locks, right);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        JSON OUTPUT                                          */
/* ═══════════════════════════════════════════════════════════════════════════ */

static int cmp_top_desc(const void *a, const void *b) {
    const top_entry_t *ea = (const top_entry_t *)a;
    const top_entry_t *eb = (const top_entry_t *)b;
    if (eb->count > ea->count) return 1;
    if (eb->count < ea->count) return -1;
    return 0;
}

void print_result_json(const char *variant, int workers, int num_files,
                       const final_result_t *r) {
    double mb = r->total_bytes / (1024.0 * 1024.0);
    double throughput = (r->elapsed_ms > 0) ? (mb / (r->elapsed_ms / 1000.0)) : 0.0;

    printf("{\"variant\":\"%s\",\"workers\":%d,\"num_files\":%d,"
           "\"total_bytes\":%llu,\"total_lines\":%llu,\"total_events\":%llu,"
           "\"elapsed_ms\":%.3f,\"throughput_mbps\":%.3f,"
           "\"time_read_ms\":%.3f,\"time_parse_ms\":%.3f,\"time_aggregate_ms\":%.3f,",
           variant, workers, num_files,
           (unsigned long long)r->total_bytes,
           (unsigned long long)r->total_lines,
           (unsigned long long)r->total_events,
           r->elapsed_ms, throughput,
           r->time_read_ms, r->time_parse_ms, r->time_aggregate_ms);

    /* Severity counts */
    printf("\"severity\":{\"DEBUG\":%llu,\"INFO\":%llu,\"WARNING\":%llu,"
           "\"ERROR\":%llu,\"CRITICAL\":%llu},",
           (unsigned long long)r->severity_counts[0],
           (unsigned long long)r->severity_counts[1],
           (unsigned long long)r->severity_counts[2],
           (unsigned long long)r->severity_counts[3],
           (unsigned long long)r->severity_counts[4]);

    /* Anomaly counts */
    printf("\"anomalies\":{\"timeout\":%llu,\"conn_refused\":%llu,"
           "\"auth_failed\":%llu,\"oom\":%llu,\"disk_full\":%llu,"
           "\"segfault\":%llu,\"svc_unavail\":%llu,\"net_failure\":%llu,"
           "\"db_failure\":%llu},",
           (unsigned long long)r->anomaly_counts[0],
           (unsigned long long)r->anomaly_counts[1],
           (unsigned long long)r->anomaly_counts[2],
           (unsigned long long)r->anomaly_counts[3],
           (unsigned long long)r->anomaly_counts[4],
           (unsigned long long)r->anomaly_counts[5],
           (unsigned long long)r->anomaly_counts[6],
           (unsigned long long)r->anomaly_counts[7],
           (unsigned long long)r->anomaly_counts[8]);

    /* Hourly distribution */
    printf("\"hourly_events\":[");
    for (int i = 0; i < 24; ++i)
        printf("%s%llu", i ? "," : "", (unsigned long long)r->hourly_events[i]);
    printf("],\"hourly_errors\":[");
    for (int i = 0; i < 24; ++i)
        printf("%s%llu", i ? "," : "", (unsigned long long)r->hourly_errors[i]);
    printf("],");

    /* Top errors (sorted) */
    top_entry_t sorted_errors[MAX_TOP_ENTRIES];
    memcpy(sorted_errors, r->top_errors, sizeof(sorted_errors));
    qsort(sorted_errors, r->top_errors_used, sizeof(top_entry_t), cmp_top_desc);
    printf("\"top_errors\":[");
    int n = r->top_errors_used < 10 ? r->top_errors_used : 10;
    for (int i = 0; i < n; ++i) {
        printf("%s{\"msg\":\"%s\",\"count\":%llu}",
               i ? "," : "", sorted_errors[i].name,
               (unsigned long long)sorted_errors[i].count);
    }
    printf("],");

    /* Top services */
    top_entry_t sorted_svcs[MAX_TOP_ENTRIES];
    memcpy(sorted_svcs, r->top_services, sizeof(sorted_svcs));
    qsort(sorted_svcs, r->top_services_used, sizeof(top_entry_t), cmp_top_desc);
    printf("\"top_services\":[");
    n = r->top_services_used < 10 ? r->top_services_used : 10;
    for (int i = 0; i < n; ++i) {
        printf("%s{\"name\":\"%s\",\"errors\":%llu}",
               i ? "," : "", sorted_svcs[i].name,
               (unsigned long long)sorted_svcs[i].count);
    }
    printf("],");

    /* Top hosts */
    top_entry_t sorted_hosts[MAX_TOP_ENTRIES];
    memcpy(sorted_hosts, r->top_hosts, sizeof(sorted_hosts));
    qsort(sorted_hosts, r->top_hosts_used, sizeof(top_entry_t), cmp_top_desc);
    printf("\"top_hosts\":[");
    n = r->top_hosts_used < 10 ? r->top_hosts_used : 10;
    for (int i = 0; i < n; ++i) {
        printf("%s{\"name\":\"%s\",\"errors\":%llu}",
               i ? "," : "", sorted_hosts[i].name,
               (unsigned long long)sorted_hosts[i].count);
    }
    printf("]}\n");
    fflush(stdout);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        CSV EXPORT                                           */
/* ═══════════════════════════════════════════════════════════════════════════ */

void export_result_csv(const char *path, const char *variant, int workers,
                       const final_result_t *r) {
    FILE *f = fopen(path, "w");
    if (!f) return;

    double mb = r->total_bytes / (1024.0 * 1024.0);
    double throughput = (r->elapsed_ms > 0) ? (mb / (r->elapsed_ms / 1000.0)) : 0.0;

    fprintf(f, "variant,workers,files,bytes,lines,events,elapsed_ms,throughput_mbps,"
               "debug,info,warning,error,critical,"
               "timeout,conn_refused,auth_failed,oom,disk_full,segfault,"
               "svc_unavail,net_failure,db_failure\n");
    fprintf(f, "%s,%d,%d,%zu,%llu,%llu,%.3f,%.3f,"
               "%llu,%llu,%llu,%llu,%llu,"
               "%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu\n",
            variant, workers, r->num_files, (size_t)r->total_bytes,
            (unsigned long long)r->total_lines,
            (unsigned long long)r->total_events,
            r->elapsed_ms, throughput,
            (unsigned long long)r->severity_counts[0],
            (unsigned long long)r->severity_counts[1],
            (unsigned long long)r->severity_counts[2],
            (unsigned long long)r->severity_counts[3],
            (unsigned long long)r->severity_counts[4],
            (unsigned long long)r->anomaly_counts[0],
            (unsigned long long)r->anomaly_counts[1],
            (unsigned long long)r->anomaly_counts[2],
            (unsigned long long)r->anomaly_counts[3],
            (unsigned long long)r->anomaly_counts[4],
            (unsigned long long)r->anomaly_counts[5],
            (unsigned long long)r->anomaly_counts[6],
            (unsigned long long)r->anomaly_counts[7],
            (unsigned long long)r->anomaly_counts[8]);
    fclose(f);
}
