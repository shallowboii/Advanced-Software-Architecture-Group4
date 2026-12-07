#include "machine_kafka.h"
#include <assert.h>
#include <string.h>

_Static_assert(KAFKA_START == 0 && KAFKA_STOP == 1 && KAFKA_FLUSH == 2 &&
               KAFKA_IDLE == 3 && KAFKA_RUNNING == 4 && KAFKA_ERROR == 5 &&
               KAFKA_STOP_ACK == 6, "Existing wire ordinals must not change");
_Static_assert(sizeof(kafka_message_t) == 1040 && offsetof(kafka_message_t, message_id) == 104,
               "STOP_ACK must preserve the Java wire layout");

int kafka_send(rd_kafka_t *producer, const char *topic, const kafka_message_t *ack) {
  assert(producer == NULL && strcmp(topic, "test.machine.boiling") == 0);
  assert(ack->type == KAFKA_STOP_ACK && ack->machine_id == 7);
  assert(strcmp(ack->machine_type, "boiling") == 0);
  assert(strcmp(ack->batch_id, "active-batch") == 0);
  assert(strcmp(ack->message_id, "stop-command") == 0);
  assert(ack->n_params == 0);
  return 0;
}

int main(void) {
  kafka_message_t stop = {.type = KAFKA_STOP, .machine_id = 7};
  strcpy(stop.message_id, "stop-command");
  assert(kafka_send_stop_ack(NULL, "test.machine.boiling", &stop, "boiling", "active-batch") == 0);
  puts("STOP_ACK wire layout and command correlation passed.");
}
