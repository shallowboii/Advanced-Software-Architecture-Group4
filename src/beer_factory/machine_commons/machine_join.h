#pragma once

/*
 * machine_join: how a machine joins the factory.
 *
 *  1. Waiting: only MQTT heartbeats. The scheduler hears them and publishes
 *     on "accept/<NAME>" (see heartbeat.h).
 *  2. Accepted: the machine creates its Kafka consumer, i.e. joins its
 *     type's topic, e.g. "asaat67.machine.boiling".
 *  3. Joined: once the consumer has its partition, commands can reach it.
 *     The machine tells the scheduler with an IDLE status whose message_id
 *     is "joined". Only then does the scheduler send it work.
 *
 * A machine that is not accepted within MACHINE_ACCEPT_TIMEOUT_S exits with
 * an error; Kubernetes then restarts it and it tries again.
 *
 * Use, in the controller loop (now_s = real monotonic seconds):
 *   machine_join_t join = {0};
 *   ...
 *   int joining = machine_join_update(&join, now_s, brokers, group_id, TOPIC);
 *   if (joining < 0) break;                         // not accepted in time
 *   if (joining > 0) machine_join_announce(producer, TOPIC, MACHINE_TYPE, id);
 *   if (join.consumer != NULL) kafka_poll(join.consumer, on_message, &c);
 *   ...
 *   machine_join_close(&join);
 */

#include "heartbeat.h"
#include "machine_kafka.h"

#include <stdint.h>
#include <stdio.h>

#define MACHINE_ACCEPT_TIMEOUT_S 600 /* real seconds: 10 minutes */
#define MACHINE_JOINED_MESSAGE_ID "joined"

typedef struct {
  rd_kafka_t *consumer;     /* NULL until the scheduler accepted us */
  int joined;               /* 1 once "joined" was sent */
  int waiting;              /* 1 once waiting_since_s is set */
  uint64_t waiting_since_s; /* when we started waiting for the accept */
} machine_join_t;

/* Call on every loop pass. Returns -1 if the accept did not come in time,
 * 1 on the one pass where the machine has just joined (send "joined" now),
 * and 0 otherwise. */
static inline int machine_join_update(machine_join_t *join, uint64_t now_s,
                                      const char *brokers,
                                      const char *group_id,
                                      const char *topic) {
  /* 1. Waiting for the scheduler's accept */
  if (join->consumer == NULL) {
    if (!join->waiting) {
      join->waiting = 1;
      join->waiting_since_s = now_s;
      printf("Waiting for the scheduler to accept this machine...\n");
    }
    if (!heartbeat_accepted()) {
      if (now_s - join->waiting_since_s < MACHINE_ACCEPT_TIMEOUT_S)
        return 0;
      fprintf(stderr, "Not accepted by a scheduler within %d seconds.\n",
              MACHINE_ACCEPT_TIMEOUT_S);
      return -1;
    }

    /* 2. Accepted: join the Kafka topic */
    printf("Accepted; joining %s\n", topic);
    fflush(stdout);
    join->consumer = kafka_consumer_new(brokers, group_id, topic);
  }

  /* 3. Joined once the consumer has its partition */
  if (join->joined || !kafka_consumer_ready(join->consumer))
    return 0;
  join->joined = 1;
  return 1;
}

/* Tell the scheduler this machine can now receive commands. */
static inline void machine_join_announce(rd_kafka_t *producer,
                                         const char *topic,
                                         const char *machine_type, int id) {
  kafka_message_t joined = {0};
  joined.type = KAFKA_IDLE;
  snprintf(joined.machine_type, sizeof(joined.machine_type), "%s",
           machine_type);
  joined.machine_id = id;
  snprintf(joined.message_id, sizeof(joined.message_id), "%s",
           MACHINE_JOINED_MESSAGE_ID);
  kafka_send(producer, topic, &joined);
  printf("Joined %s; ready for work\n", topic);
  fflush(stdout);
}

/* Leave the Kafka group, if we ever joined it. */
static inline void machine_join_close(machine_join_t *join) {
  if (join->consumer != NULL)
    kafka_consumer_close(join->consumer);
  join->consumer = NULL;
}
