#include "heartbeat.h"
#include "mqtt.h"
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define SENDBUFSZ 2048
#define RECVBUFSZ 2048
/* Real seconds. A heartbeat says the process is alive, which does not depend
 * on SECONDS_PER_SIM_HOUR. */
#define HEARTBEAT_INTERVAL_SECONDS 5

int mqtt_fd = -1;
static int mqtt_initialized;
static char mqtt_machine_name[HEARTBEAT_NAME_LEN];
static int heartbeat_sent;
struct mqtt_client client;
uint8_t sendbuf[SENDBUFSZ], recvbuf[RECVBUFSZ];

static uint64_t next_heartbeat_s;
enum MQTTErrors mqtt_result = MQTT_OK;

/* "accept/<NAME>", and whether the scheduler has published on it yet. */
static char accept_topic[sizeof(HEARTBEAT_ACCEPT_TOPIC_PREFIX) +
                         HEARTBEAT_NAME_LEN];
static int accepted;

/* MQTT-C calls this from mqtt_sync for every message received. */
static void on_message(void **state, struct mqtt_response_publish *message) {
  (void)state; /* not used */
  size_t length = strlen(accept_topic);
  if (message->topic_name_size == length &&
      memcmp(message->topic_name, accept_topic, length) == 0)
    accepted = 1;
}

/* Finish nonblocking TCP connection attempts within five seconds per address.
 */
static int connect_broker(const char *host, const char *port) {
  struct addrinfo hints = {0}, *addresses;
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  int error = getaddrinfo(host, port, &hints, &addresses);
  if (error != 0) {
    fprintf(stderr, "Broker address: %s\n", gai_strerror(error));
    return -1;
  }

  int fd = -1;
  for (struct addrinfo *address = addresses; address != NULL;
       address = address->ai_next) {
    fd = socket(address->ai_family, address->ai_socktype, address->ai_protocol);
    if (fd < 0)
      continue;
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags >= 0 && fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0) {
      int connected = connect(fd, address->ai_addr, address->ai_addrlen);
      if (connected == 0)
        break;
      if (errno == EINPROGRESS) {
        struct pollfd event = {.fd = fd, .events = POLLOUT};
        int ready = poll(&event, 1, 5000);
        int socket_error = 0;
        socklen_t length = sizeof(socket_error);
        if (ready > 0 &&
            getsockopt(fd, SOL_SOCKET, SO_ERROR, &socket_error, &length) == 0 &&
            socket_error == 0)
          break;
      }
    }
    close(fd);
    fd = -1;
  }
  freeaddrinfo(addresses);
  return fd;
}

enum MQTTErrors *heartbeat_init(char *machine_prefix, int machine_idx) {
  heartbeat_destroy();
  accepted = 0;
  memset(mqtt_machine_name, 0, sizeof(mqtt_machine_name));
  if (machine_prefix == NULL) {
    mqtt_result = MQTT_ERROR_NULLPTR;
    return &mqtt_result;
  }
  int name_len = snprintf(mqtt_machine_name, sizeof(mqtt_machine_name), "%s-%d",
                          machine_prefix, machine_idx);
  int ascii = 1;
  for (const unsigned char *p = (const unsigned char *)machine_prefix; *p; p++)
    if (*p > 127) ascii = 0;
  if (machine_prefix[0] == '\0' || machine_idx < 0 || !ascii || name_len < 0 ||
      (size_t)name_len >= sizeof(mqtt_machine_name)) {
    fprintf(stderr, "MQTT machine name must fit in 31 ASCII bytes.\n");
    mqtt_result = MQTT_ERROR_MALFORMED_REQUEST;
    return &mqtt_result;
  }
  snprintf(accept_topic, sizeof(accept_topic), "%s%s",
           HEARTBEAT_ACCEPT_TOPIC_PREFIX, mqtt_machine_name);

  const char *host = getenv("MQTT_HOST");
  const char *port = getenv("MQTT_PORT");
  const char *username = getenv("MQTT_USERNAME");
  const char *password = getenv("MQTT_PASSWORD");
  if (host == NULL || host[0] == '\0')
    host = "localhost";
  if (port == NULL || port[0] == '\0')
    port = "1883";
  if (username == NULL)
    username = "admin";
  if (password == NULL)
    password = "admin123";

  int fd = connect_broker(host, port);
  if (fd < 0) {
    fprintf(stderr, "Could not connect to MQTT broker %s:%s.\n", host, port);
    mqtt_result = MQTT_ERROR_SOCKET_ERROR;
    return &mqtt_result;
  }

  /*
   *   client: MQTT client structure to initialize in place.
   *   socketfd: already connected, nonblocking socket to the broker.
   *   on_message: called for incoming messages; only the accept is expected.
   */
  mqtt_result = mqtt_init(&client, fd, sendbuf, SENDBUFSZ, recvbuf, RECVBUFSZ,
                          on_message);

  if (mqtt_result != MQTT_OK) {
    close(fd);
    return &mqtt_result;
  }

  /*
   *   client: the MQTT client initialized above.
   *   client_id: identifier the broker uses to distinguish this client.
   *   NULL: no Last Will topic. A Last Will is published by the broker if the
   *         client disconnects unexpectedly.
   *   NULL: no Last Will message payload.
   *   0: Last Will payload size in bytes.
   *   username, password: RabbitMQ credentials (empty values disable auth).
   *   MQTT_CONNECT_CLEAN_SESSION: start a fresh session instead of resuming
   *                               saved subscriptions and pending messages.
   *   60: keep-alive interval in seconds for maintaining/detecting connection
   * loss. Call mqtt_sync regularly to transmit the request, process the
   * broker's response, and maintain the connection.
   */
  mqtt_result = mqtt_connect(&client, mqtt_machine_name, NULL, NULL, 0,
                             username[0] != '\0' ? username : NULL,
                             password[0] != '\0' ? password : NULL,
                             MQTT_CONNECT_CLEAN_SESSION, 60);

  /* Listen for the scheduler's accept (QoS 1). Queued right after CONNECT
   * and before any heartbeat, so the broker has the subscription before the
   * scheduler can hear of this machine. */
  if (mqtt_result == MQTT_OK)
    mqtt_result = mqtt_subscribe(&client, accept_topic, 1);

  if (mqtt_result != MQTT_OK) {
    fprintf(stderr, "MQTT initialization: %s\n", mqtt_error_str(mqtt_result));
    pthread_mutex_destroy(&client.mutex);
    close(fd);
    return &mqtt_result;
  }

  mqtt_fd = fd;
  mqtt_initialized = 1;
  next_heartbeat_s = 0;
  heartbeat_sent = 0;
  return &mqtt_result;
}

enum MQTTErrors *heartbeat_send(const char *topic) {
  machine_heartbeat_t hb = {
      .timestamp = (int32_t)time(NULL),
  };
  memcpy(hb.machine_name, mqtt_machine_name, sizeof(hb.machine_name));

  /* Serialize explicitly instead of publishing native struct byte order. */
  uint8_t payload[HEARTBEAT_PAYLOAD_SIZE];
  uint32_t timestamp = (uint32_t)hb.timestamp;
  for (unsigned int i = 0; i < 4; i++)
    payload[i] = (uint8_t)(timestamp >> (8 * i));
  memcpy(payload + 4, hb.machine_name, sizeof(hb.machine_name));

  mqtt_result =
      mqtt_publish(&client, topic, payload, sizeof(payload), MQTT_PUBLISH_QOS_1);
  return &mqtt_result;
}

void heartbeat_destroy(void) {
  if (!mqtt_initialized)
    return;

  if (mqtt_disconnect(&client) == MQTT_OK) {
    (void)mqtt_sync(&client);
  }

  pthread_mutex_destroy(&client.mutex);
  close(mqtt_fd);
  mqtt_fd = -1;
  mqtt_initialized = 0;
}

enum MQTTErrors *heartbeat_sync(void) {
  mqtt_result = mqtt_sync(&client);
  return &mqtt_result;
}

enum MQTTErrors *heartbeat_update(const char *topic, uint64_t now_s) {
  if (mqtt_initialized && mqtt_result == MQTT_OK) {
    if (!heartbeat_sent || now_s >= next_heartbeat_s) {
      heartbeat_send(topic);
      if (!heartbeat_sent)
        next_heartbeat_s = now_s + HEARTBEAT_INTERVAL_SECONDS;
      else
        /* Keep the five-second schedule after delays without catch-up bursts. */
        next_heartbeat_s += ((now_s - next_heartbeat_s) /
            HEARTBEAT_INTERVAL_SECONDS + 1) * HEARTBEAT_INTERVAL_SECONDS;
      heartbeat_sent = 1;
    }

    if (mqtt_result == MQTT_OK) {
      heartbeat_sync();
    }

    if (mqtt_result != MQTT_OK) {
      fprintf(stderr, "Error while handling heartbeats: %s.\n",
              mqtt_error_str(mqtt_result));
    }
  }

  return &mqtt_result;
}

enum MQTTErrors *heartbeat_status(void) { return &mqtt_result; }

int heartbeat_accepted(void) { return accepted; }
