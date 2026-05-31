#ifndef PARSER_H
#define PARSER_H
/*
 * parser.h — Multi-format log parser with anomaly detection.
 *
 * Parses infrastructure log format:
 *   TIMESTAMP HOST SERVICE SEVERITY MESSAGE
 *
 * Detects 9 anomaly types via keyword matching on messages.
 * Classifies severity: DEBUG, INFO, WARNING, ERROR, CRITICAL.
 * Extracts temporal distribution (hourly buckets).
 */
#include "pipeline.h"
#include <stddef.h>

/* Parse a single log line into a structured event */
int parse_log_event(const char *line, size_t len, log_event_t *ev);

/* Process an entire chunk of data: parse lines, detect anomalies, accumulate */
uint64_t process_chunk(const char *data, size_t len, partial_result_t *pr);

/* FNV-1a hash */
uint32_t hash_str(const char *s, size_t len);

#endif
