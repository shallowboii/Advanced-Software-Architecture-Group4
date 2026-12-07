#pragma once

#include "mqtt.h"
#include <stdint.h>

/* A machine publishes its heartbeat on "register" until it has joined Kafka,
 * then on "heartbeat". A heartbeat therefore also means "can take work". */
#define HEARTBEAT_TOPIC "heartbeat"
#define HEARTBEAT_REGISTER_TOPIC "register"
/* The scheduler answers a register with "accept/<NAME>", e.g.
 * "accept/BOILING-1". Only then does the machine join Kafka. */
#define HEARTBEAT_ACCEPT_TOPIC_PREFIX "accept/"
/* A machine not accepted within this many real seconds gives up (exits). */
#define HEARTBEAT_ACCEPT_TIMEOUT_S 600
#define HEARTBEAT_NAME_LEN 32
#define HEARTBEAT_PAYLOAD_SIZE (4 + HEARTBEAT_NAME_LEN)

typedef struct {
  int32_t timestamp;
  char machine_name[HEARTBEAT_NAME_LEN];
} machine_heartbeat_t;

_Static_assert(sizeof(machine_heartbeat_t) == HEARTBEAT_PAYLOAD_SIZE,
               "Heartbeat layout must match the 36-byte scheduler payload");

// Machine prefix is something like "BOILING" or "FERMENTATION" etc...
// It will form the machine id, like -> "%MACHINE_PREFIX%-%MACHINE_IDX%"
// Reinitialization closes an existing heartbeat connection first.
enum MQTTErrors *heartbeat_init(char *machine_prefix, int machine_idx);
/* Pass real monotonic seconds (CLOCK_MONOTONIC tv_sec), not simulated time.
 * The first update publishes immediately, then every 5 seconds, at any
 * SECONDS_PER_SIM_HOUR. */
enum MQTTErrors *heartbeat_update(const char *topic, uint64_t now_s);
enum MQTTErrors *heartbeat_sync(void);
/* Safe before init, after failed init, and when called more than once. */
void heartbeat_destroy(void);
enum MQTTErrors *heartbeat_status(void);
/* 1 once the scheduler has accepted this machine, 0 before. heartbeat_init
 * subscribes to "accept/<NAME>"; messages arrive while heartbeat_update or
 * heartbeat_sync run. Stays 1 until the next heartbeat_init. */
int heartbeat_accepted(void);
