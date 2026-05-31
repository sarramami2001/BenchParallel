#define _POSIX_C_SOURCE 200809L
#include "parser.h"
#include <string.h>
#include <stdlib.h>
#include <ctype.h>

uint32_t hash_str(const char *s, size_t len) {
    uint32_t h = 2166136261u;
    for (size_t i = 0; i < len; ++i) {
        h ^= (uint8_t)s[i];
        h *= 16777619u;
    }
    return h;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        SEVERITY PARSING                                    */
/* ═══════════════════════════════════════════════════════════════════════════ */

static int parse_severity(const char *s, size_t len) {
    if (len >= 8 && strncmp(s, "CRITICAL", 8) == 0) return SEV_CRITICAL;
    if (len >= 7 && strncmp(s, "WARNING", 7) == 0)  return SEV_WARNING;
    if (len >= 5 && strncmp(s, "ERROR", 5) == 0)    return SEV_ERROR;
    if (len >= 5 && strncmp(s, "DEBUG", 5) == 0)    return SEV_DEBUG;
    if (len >= 4 && strncmp(s, "INFO", 4) == 0)     return SEV_INFO;
    return SEV_INFO;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        ANOMALY DETECTION                                   */
/* ═══════════════════════════════════════════════════════════════════════════ */

/* Keyword patterns for anomaly detection */
static const struct {
    const char *pattern;
    int         type;
} anomaly_patterns[] = {
    {"timed out",              ANOMALY_TIMEOUT},
    {"timeout",                ANOMALY_TIMEOUT},
    {"Connection refused",     ANOMALY_CONN_REFUSED},
    {"Connection reset",       ANOMALY_CONN_REFUSED},
    {"Authentication failed",  ANOMALY_AUTH_FAILED},
    {"Brute force",            ANOMALY_AUTH_FAILED},
    {"Account locked",         ANOMALY_AUTH_FAILED},
    {"Out of memory",          ANOMALY_OOM},
    {"OOM killer",             ANOMALY_OOM},
    {"No space left",          ANOMALY_DISK_FULL},
    {"Disk I/O error",         ANOMALY_DISK_FULL},
    {"read-only filesystem",   ANOMALY_DISK_FULL},
    {"Segmentation fault",     ANOMALY_SEGFAULT},
    {"core dumped",            ANOMALY_SEGFAULT},
    {"unavailable",            ANOMALY_SVC_UNAVAIL},
    {"circuit breaker",        ANOMALY_SVC_UNAVAIL},
    {"failed to start",        ANOMALY_SVC_UNAVAIL},
    {"Network unreachable",    ANOMALY_NET_FAILURE},
    {"no route to",            ANOMALY_NET_FAILURE},
    {"Packet loss",            ANOMALY_NET_FAILURE},
    {"DDoS detected",          ANOMALY_NET_FAILURE},
    {"Database connection",    ANOMALY_DB_FAILURE},
    {"pool exhausted",         ANOMALY_DB_FAILURE},
    {"Deadlock detected",      ANOMALY_DB_FAILURE},
    {"Replication",            ANOMALY_DB_FAILURE},
    {NULL, -1}
};

static int detect_anomaly(const char *msg, size_t len) {
    for (int i = 0; anomaly_patterns[i].pattern != NULL; ++i) {
        const char *pat = anomaly_patterns[i].pattern;
        size_t plen = strlen(pat);
        if (plen <= len) {
            /* Simple substring search */
            for (size_t j = 0; j <= len - plen; ++j) {
                if (memcmp(msg + j, pat, plen) == 0)
                    return anomaly_patterns[i].type;
            }
        }
    }
    return -1;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        LOG LINE PARSER                                     */
/* ═══════════════════════════════════════════════════════════════════════════ */

/*
 * Expected format: "TIMESTAMP HOST SERVICE SEVERITY MESSAGE"
 * Example: "2026-05-30T14:23:01.456Z web-01 nginx ERROR Connection refused..."
 */
int parse_log_event(const char *line, size_t len, log_event_t *ev) {
    if (len < 20) return 0;
    ev->valid = 0;

    const char *p = line, *end = line + len;

    /* Field 0: timestamp (ISO 8601) */
    const char *ts_start = p;
    while (p < end && *p != ' ') p++;
    if (p >= end) return 0;

    /* Extract hour from timestamp: ...THH:MM:SS... */
    ev->timestamp = 0;
    ev->hour = 0;
    const char *t_pos = memchr(ts_start, 'T', p - ts_start);
    if (t_pos && t_pos + 3 <= p) {
        ev->hour = (t_pos[1] - '0') * 10 + (t_pos[2] - '0');
        if (ev->hour < 0 || ev->hour > 23) ev->hour = 0;
    }
    p++;

    /* Field 1: host */
    const char *host_start = p;
    while (p < end && *p != ' ') p++;
    if (p >= end) return 0;
    size_t host_len = p - host_start;
    if (host_len >= sizeof(ev->host)) host_len = sizeof(ev->host) - 1;
    memcpy(ev->host, host_start, host_len);
    ev->host[host_len] = '\0';
    ev->host_hash = hash_str(host_start, p - host_start);
    p++;

    /* Field 2: service */
    const char *svc_start = p;
    while (p < end && *p != ' ') p++;
    if (p >= end) return 0;
    size_t svc_len = p - svc_start;
    if (svc_len >= sizeof(ev->service)) svc_len = sizeof(ev->service) - 1;
    memcpy(ev->service, svc_start, svc_len);
    ev->service[svc_len] = '\0';
    ev->service_hash = hash_str(svc_start, p - svc_start);
    p++;

    /* Field 3: severity */
    const char *sev_start = p;
    while (p < end && *p != ' ') p++;
    ev->severity = parse_severity(sev_start, p - sev_start);
    if (p < end) p++;

    /* Field 4+: message (rest of line) */
    const char *msg_start = p;
    size_t msg_len = end - p;
    if (msg_len >= sizeof(ev->message)) msg_len = sizeof(ev->message) - 1;
    memcpy(ev->message, msg_start, msg_len);
    ev->message[msg_len] = '\0';
    ev->message_hash = hash_str(msg_start, end - p);

    /* Anomaly detection */
    ev->anomaly_type = detect_anomaly(msg_start, end - p);

    ev->valid = 1;
    return 1;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        TOP-N ACCUMULATOR                                   */
/* ═══════════════════════════════════════════════════════════════════════════ */

static void add_to_top(top_entry_t *entries, int *used, int max,
                       uint32_t hash, const char *name, size_t name_len) {
    for (int i = 0; i < *used; ++i) {
        if (entries[i].hash == hash) {
            entries[i].count++;
            return;
        }
    }
    if (*used < max) {
        entries[*used].hash = hash;
        entries[*used].count = 1;
        if (name_len >= 128) name_len = 127;
        memcpy(entries[*used].name, name, name_len);
        entries[*used].name[name_len] = '\0';
        (*used)++;
    } else {
        /* Replace lowest count entry */
        int min_idx = 0;
        uint64_t min_count = entries[0].count;
        for (int i = 1; i < max; ++i) {
            if (entries[i].count < min_count) {
                min_count = entries[i].count;
                min_idx = i;
            }
        }
        if (1 > min_count) {
            entries[min_idx].hash = hash;
            entries[min_idx].count = 1;
            if (name_len >= 128) name_len = 127;
            memcpy(entries[min_idx].name, name, name_len);
            entries[min_idx].name[name_len] = '\0';
        }
    }
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/*                        CHUNK PROCESSOR                                     */
/* ═══════════════════════════════════════════════════════════════════════════ */

uint64_t process_chunk(const char *data, size_t len, partial_result_t *pr) {
    uint64_t lc = 0;
    const char *p = data, *end = data + len;

    while (p < end) {
        const char *nl = memchr(p, '\n', end - p);
        size_t ll = nl ? (size_t)(nl - p) : (size_t)(end - p);

        if (ll > 0) {
            log_event_t ev;
            if (parse_log_event(p, ll, &ev) && ev.valid) {
                pr->events++;
                pr->severity_counts[ev.severity]++;

                /* Temporal distribution */
                pr->hourly_events[ev.hour]++;
                if (ev.severity >= SEV_ERROR)
                    pr->hourly_errors[ev.hour]++;

                /* Anomaly tracking */
                if (ev.anomaly_type >= 0)
                    pr->anomaly_counts[ev.anomaly_type]++;

                /* Top errors: track ERROR/CRITICAL messages */
                if (ev.severity >= SEV_ERROR) {
                    add_to_top(pr->top_errors, &pr->top_errors_used,
                               MAX_TOP_ENTRIES, ev.message_hash,
                               ev.message, strlen(ev.message));

                    /* Top services with errors */
                    add_to_top(pr->top_services, &pr->top_services_used,
                               MAX_TOP_ENTRIES, ev.service_hash,
                               ev.service, strlen(ev.service));

                    /* Top hosts with errors */
                    add_to_top(pr->top_hosts, &pr->top_hosts_used,
                               MAX_TOP_ENTRIES, ev.host_hash,
                               ev.host, strlen(ev.host));
                }
            }
        }
        lc++;
        p = nl ? nl + 1 : end;
    }
    pr->lines += lc;
    pr->bytes_processed += len;
    return lc;
}
