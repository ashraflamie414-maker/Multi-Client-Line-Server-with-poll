CC = gcc
CFLAGS = -Wall -Wextra -Werror -std=c11 -D_POSIX_C_SOURCE=200809L -g -Iinclude

TARGET = server
BUILD_DIR = build
SRCS = src/main.c \
       src/ring_buffer.c \
       src/rate_limiter.c \
       src/client.c \
       src/protocol.c \
       src/net_utils.c \
       src/server.c
OBJS = $(SRCS:src/%.c=$(BUILD_DIR)/%.o)
DEPS = include/ring_buffer.h \
       include/rate_limiter.h \
       include/client.h \
       include/protocol.h \
       include/net_utils.h \
       include/server.h

.PHONY: all clean test benchmark

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) -o $@ $(OBJS)

$(BUILD_DIR)/%.o: src/%.c $(DEPS)
	@mkdir -p $(BUILD_DIR)
	$(CC) $(CFLAGS) -c $< -o $@

clean:
	rm -rf $(BUILD_DIR) $(TARGET)

test: $(TARGET)
	python3 tests/test_server.py

benchmark: $(TARGET)
	python3 tests/benchmark.py
