#include "../../machine_commons/simulation_clock.h"
#include "heartbeat.h"
#include "machine_kafka.h"
#include "mashing.h"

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

#define MACHINE_TYPE "mashing"
#define TOPIC "asaat67.machine." MACHINE_TYPE

typedef struct {
  int id;
  rd_kafka_t *producer;
  mashing_t mashing;
  unsigned int wort_batches;
  char batch_id[KAFKA_BATCH_LEN];
  uint64_t now;
} controller_t;

static void send_status(controller_t *c, kafka_type_t type) {
  kafka_message_t status = {0};
  status.type = type;
  snprintf(status.machine_type, sizeof(status.machine_type), "%s", MACHINE_TYPE);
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
    if (c->mashing.state != MASHING_WAIT)
      return;

    if (mashing_start(&c->mashing, c->now) != MASHING_STARTED)
      return;
    memcpy(c->batch_id, msg->batch_id, sizeof(c->batch_id));
    printf("Mashing started\n");
    send_status(c, KAFKA_RUNNING);
    break;

  case KAFKA_STOP:
    mashing_stop(&c->mashing);
    printf("Mashing stopped\n");
    kafka_send_stop_ack(c->producer, TOPIC, msg, MACHINE_TYPE, c->batch_id);
    break;

  case KAFKA_FLUSH:
    mashing_flush(&c->mashing);
    printf("Mashing flushed\n");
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
  mashing_init(&c.mashing, &c.wort_batches);
  char group_id[48];
  snprintf(group_id, sizeof(group_id), "%s-%d", MACHINE_TYPE, c.id);
  c.producer = kafka_producer_new(brokers);
  /* Kafka is joined only once the scheduler accepts our heartbeats. */
  rd_kafka_t *consumer = NULL;
  int joined = 0;
  time_t accept_deadline = 0;
  printf("Waiting for the scheduler to accept this machine...\n");

  int mqtt_on = *heartbeat_init("MASHING", machine_number) == MQTT_OK;
  if (!mqtt_on) {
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
    /* Join Kafka once accepted; give up if that takes too long. */
    if (consumer == NULL) {
      if (accept_deadline == 0)
        accept_deadline = now.tv_sec + HEARTBEAT_ACCEPT_TIMEOUT_S;
      if (heartbeat_accepted()) {
        printf("Accepted; joining %s\n", TOPIC);
        fflush(stdout);
        consumer = kafka_consumer_new(brokers, group_id, TOPIC);
      } else if (now.tv_sec >= accept_deadline) {
        fprintf(stderr, "Not accepted by a scheduler within %d seconds.\n",
                HEARTBEAT_ACCEPT_TIMEOUT_S);
        status = EXIT_FAILURE;
        break;
      }
    }
    /* Once commands can reach us, tell the scheduler we are ready. */
    if (consumer != NULL && !joined && kafka_consumer_ready(consumer)) {
      joined = 1;
      kafka_message_t ready = {.type = KAFKA_IDLE,
                               .machine_type = MACHINE_TYPE,
                               .machine_id = c.id,
                               .message_id = KAFKA_JOINED_MESSAGE_ID};
      kafka_send(c.producer, TOPIC, &ready);
      printf("Joined %s; ready for work\n", TOPIC);
      fflush(stdout);
    }
    if (consumer != NULL)
      kafka_poll(consumer, on_message, &c);
    rd_kafka_poll(c.producer, 0);

    if (c.mashing.state == MASHING_MASH &&
        mashing_update(&c.mashing, c.now) == MASHING_DONE) {
      puts("done_mashing");
      fflush(stdout);
      c.wort_batches = 0; /* pumped to lautering */
      send_status(&c, KAFKA_IDLE);
    }

    /* Heartbeats run on real time, whatever the simulation speed. */
    heartbeat_update(HEARTBEAT_TOPIC, (uint64_t)now.tv_sec);
    /* A short loop keeps the accelerated process clock accurate. */
    nanosleep(&(struct timespec){.tv_nsec = 100000}, NULL);
  }

  if (mqtt_on)
    heartbeat_destroy();
  if (consumer != NULL)
    kafka_consumer_close(consumer);
  kafka_producer_close(c.producer);
  return status;
}
