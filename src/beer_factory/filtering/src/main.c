#include "../../machine_commons/machine_join.h"
#include "../../machine_commons/simulation_clock.h"
#include "filtering.h"
#include "heartbeat.h"
#include "machine_kafka.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netdb.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define MACHINE_TYPE "filtering"
#define TOPIC "asaat67.machine." MACHINE_TYPE

typedef struct {
  int id;
  rd_kafka_t *producer;
  filtering_t filtering;
  filtering_batches_t batches;
  char batch_id[KAFKA_BATCH_LEN];
  uint64_t now;
} controller_t;

static void send_status(controller_t *c, kafka_type_t type) {
  kafka_message_t status = {0};
  status.type = type;
  snprintf(status.machine_type, sizeof(status.machine_type), "%s",
           MACHINE_TYPE);
  status.machine_id = c->id;
  memcpy(status.batch_id, c->batch_id, sizeof(status.batch_id));
  kafka_send(c->producer, TOPIC, &status);
}

static void on_message(const kafka_message_t *msg, void *context) {
  controller_t *c = context;
  if (msg->machine_id != c->id)
    return;

  switch (msg->type) {
  case KAFKA_START:
    if (c->filtering.state != FILTERING_WAIT)
      return;

    c->batches.beer_batches = 1;
    if (filtering_start(&c->filtering, c->now) != FILTERING_STARTED)
      return;
    memcpy(c->batch_id, msg->batch_id, sizeof(c->batch_id));
    printf("Filtering started\n");
    send_status(c, KAFKA_RUNNING);
    break;

  case KAFKA_STOP:
    filtering_stop(&c->filtering);
    printf("Filtering stopped\n");
    send_status(c, KAFKA_IDLE);
    break;

  case KAFKA_FLUSH:
    filtering_flush(&c->filtering);
    printf("Filtering flushed\n");
    send_status(c, KAFKA_IDLE);
    break;

  default:
    break;
  }
}

int main(int argc, char **argv) {
  if (argc != 2) {
    fprintf(stderr, "Usage: %s <machine-number>\n", argv[0]);
    return EXIT_FAILURE;
  }

  unsigned int seconds_per_sim_hour;
  if (!simulation_clock_init(&seconds_per_sim_hour))
    return EXIT_FAILURE;

  long machine_number = atoi(argv[1]);
  if (machine_number < 0) {
    printf("Machine number must be >= 0\n");
    return EXIT_FAILURE;
  }

  const char *brokers = getenv("KAFKA_BROKERS");
  if (brokers == NULL || brokers[0] == '\0')
    brokers = "localhost:9092";

  controller_t c = {.id = (int)machine_number};
  filtering_init(&c.filtering, &c.batches);
  char group_id[48];
  snprintf(group_id, sizeof(group_id), "%s-%d", MACHINE_TYPE, c.id);
  c.producer = kafka_producer_new(brokers);
  /* Kafka is joined only after the scheduler accepts us (machine_join.h). */
  machine_join_t join = {0};

  enum MQTTErrors *mqtt_result = heartbeat_init("FILTERING", machine_number);
  if (*mqtt_result != MQTT_OK) {
    printf("Could not start MQTT!\n");
  }

  int status = EXIT_SUCCESS;
  while (1) {
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) {
      perror("clock_gettime");
      status = EXIT_FAILURE;
      break;
    }

    c.now = simulation_clock_seconds(&now, seconds_per_sim_hour);
    int joining = machine_join_update(&join, (uint64_t)now.tv_sec, brokers,
                                      group_id, TOPIC);
    if (joining < 0) {
      status = EXIT_FAILURE;
      break;
    }
    if (joining > 0)
      machine_join_announce(c.producer, TOPIC, MACHINE_TYPE, c.id);
    if (join.consumer != NULL)
      kafka_poll(join.consumer, on_message, &c);
    rd_kafka_poll(c.producer, 0);

    if (c.filtering.state == FILTERING_FILTER &&
        filtering_update(&c.filtering, c.now) == FILTERING_DONE) {
      printf("Filtering complete; waiting.\n");
      c.batches.finished_batches = 0; /* passed to the next stage */
      send_status(&c, KAFKA_IDLE);
    }

    /* Heartbeats run on real time, whatever the simulation speed. */
    heartbeat_update(HEARTBEAT_TOPIC, (uint64_t)now.tv_sec);
    /* A short loop keeps the accelerated process clock accurate. */
    nanosleep(&(struct timespec){.tv_nsec = 100000}, NULL);
  }

  heartbeat_destroy();
  machine_join_close(&join);
  kafka_producer_close(c.producer);
  return status;
}
