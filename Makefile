# --- BenchParallel Makefile — Parallel Log Analysis Engine ---
CC      ?= gcc
CFLAGS  ?= -O2 -Wall -Wextra -std=c11 -D_GNU_SOURCE -Isrc/common
LDFLAGS ?=
LIBS_PTH = -lpthread
LIBS_RT  = -lrt -lpthread

BIN := bin
SRC := src
COMMON_SRC := $(SRC)/common/bench.c $(SRC)/common/pipeline.c $(SRC)/common/parser.c

BINS := \
  $(BIN)/seq_pipeline \
  $(BIN)/thr_pipeline \
  $(BIN)/proc_pipe_pipeline \
  $(BIN)/proc_shm_pipeline \
  $(BIN)/proc_mq_pipeline

all: $(BIN) $(BINS)

$(BIN):
	mkdir -p $(BIN)

$(BIN)/seq_pipeline: $(SRC)/sequential/seq_pipeline.c $(COMMON_SRC)
	$(CC) $(CFLAGS) $^ -o $@

$(BIN)/thr_pipeline: $(SRC)/threads/thr_pipeline.c $(COMMON_SRC)
	$(CC) $(CFLAGS) $^ -o $@ $(LIBS_PTH)

$(BIN)/proc_pipe_pipeline: $(SRC)/processes_pipe/proc_pipe_pipeline.c $(COMMON_SRC)
	$(CC) $(CFLAGS) $^ -o $@

$(BIN)/proc_shm_pipeline: $(SRC)/processes_shm/proc_shm_pipeline.c $(COMMON_SRC)
	$(CC) $(CFLAGS) $^ -o $@ $(LIBS_RT)

$(BIN)/proc_mq_pipeline: $(SRC)/processes_mq/proc_mq_pipeline.c $(COMMON_SRC)
	$(CC) $(CFLAGS) $^ -o $@ $(LIBS_RT)

clean:
	rm -rf $(BIN)

.PHONY: all clean
