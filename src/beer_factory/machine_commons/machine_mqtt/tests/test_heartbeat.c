#include "heartbeat.h"

#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

/* Only the test build of heartbeat.c redirects network calls to these doubles. */
extern struct mqtt_client client;
static struct sockaddr address;
static struct addrinfo broker_address;
static enum MQTTErrors init_result, connect_result, publish_result;
static int lookup_result, tcp_result, poll_result, socket_error;
static unsigned int init_calls, connect_calls, publish_calls, close_calls;
static unsigned int destroy_calls, free_calls;
static unsigned char published[36];
static const char *expected_name;
static const char *expected_topic;
static const char *expected_host, *expected_port;
static const char *expected_username, *expected_password;
static enum MQTTErrors sync_result;
static unsigned int sync_calls, disconnect_calls;
static enum MQTTErrors subscribe_result;
static unsigned int subscribe_calls, publishes_at_connect;
static void (*on_message)(void **, struct mqtt_response_publish *);

time_t test_time(time_t *result) {
  const time_t timestamp = 0x12345678;
  if (result != NULL) *result = timestamp;
  return timestamp;
}

int test_getaddrinfo(const char *host, const char *port,
                     const struct addrinfo *hints, struct addrinfo **result) {
  assert(strcmp(host, expected_host) == 0);
  assert(strcmp(port, expected_port) == 0);
  assert(hints->ai_family == AF_UNSPEC);
  assert(hints->ai_socktype == SOCK_STREAM);
  if (lookup_result != 0) return lookup_result;
  broker_address = (struct addrinfo){.ai_family = AF_INET,
                                    .ai_socktype = SOCK_STREAM,
                                    .ai_addr = &address,
                                    .ai_addrlen = sizeof(address)};
  *result = &broker_address;
  return 0;
}

void test_freeaddrinfo(struct addrinfo *addresses) {
  assert(addresses == &broker_address);
  ++free_calls;
}

int test_socket(int domain, int type, int protocol) {
  assert(domain == AF_INET && type == SOCK_STREAM && protocol == 0);
  return 42;
}

int test_fcntl(int fd, int command, ...) {
  assert(fd == 42);
  assert(command == F_GETFL || command == F_SETFL);
  return 0;
}

int test_connect(int fd, const struct sockaddr *addr, socklen_t length) {
  assert(fd == 42 && addr == &address && length == sizeof(address));
  errno = EINPROGRESS;
  return tcp_result;
}

int test_poll(struct pollfd *fds, nfds_t count, int timeout) {
  assert(count == 1 && fds->fd == 42 && fds->events == POLLOUT);
  assert(timeout == 5000);
  fds->revents = POLLOUT;
  return poll_result;
}

int test_getsockopt(int fd, int level, int option, void *value,
                    socklen_t *length) {
  assert(fd == 42 && level == SOL_SOCKET && option == SO_ERROR);
  assert(*length == sizeof(int));
  *(int *)value = socket_error;
  return 0;
}

int test_close(int fd) {
  assert(fd == 42);
  ++close_calls;
  return 0;
}

int test_pthread_mutex_destroy(pthread_mutex_t *mutex) {
  assert(mutex == &client.mutex);
  ++destroy_calls;
  return pthread_mutex_destroy(mutex);
}

enum MQTTErrors mqtt_init(
    struct mqtt_client *actual, mqtt_pal_socket_handle fd,
    uint8_t *send, size_t send_size, uint8_t *recv, size_t recv_size,
    void (*callback)(void **, struct mqtt_response_publish *)) {
  ++init_calls;
  assert(actual == &client && fd == 42);
  assert(send != NULL && send_size > 0);
  assert(recv != NULL && recv_size > 0 && recv != send);
  assert(callback != NULL);
  on_message = callback;
  if (init_result == MQTT_OK) {
    assert(pthread_mutex_init(&actual->mutex, NULL) == 0);
    actual->socketfd = fd;
  }
  return init_result;
}

enum MQTTErrors mqtt_connect(
    struct mqtt_client *actual, const char *id, const char *will_topic,
    const void *will_message, size_t will_size, const char *username,
    const char *password, uint8_t flags, uint16_t keep_alive) {
  ++connect_calls;
  publishes_at_connect = publish_calls;
  assert(actual == &client);
  assert(strcmp(id, expected_name) == 0);
  assert(will_topic == NULL && will_message == NULL && will_size == 0);
  assert((username == NULL) == (expected_username == NULL));
  assert((password == NULL) == (expected_password == NULL));
  if (username != NULL)
    assert(strcmp(username, expected_username) == 0);
  if (password != NULL)
    assert(strcmp(password, expected_password) == 0);
  assert(flags == MQTT_CONNECT_CLEAN_SESSION && keep_alive == 60);
  return connect_result;
}

const char *mqtt_error_str(enum MQTTErrors error) {
  (void)error;
  return "simulated MQTT error";
}

enum MQTTErrors mqtt_publish(struct mqtt_client *actual, const char *topic,
                            const void *payload, size_t size, uint8_t flags) {
  ++publish_calls;
  assert(actual == &client);
  assert(strcmp(topic, expected_topic) == 0);
  assert(size == sizeof(published) && flags == MQTT_PUBLISH_QOS_1);
  memcpy(published, payload, size);
  const unsigned char timestamp[] = {0x78, 0x56, 0x34, 0x12};
  assert(memcmp(published, timestamp, sizeof(timestamp)) == 0);
  assert(strcmp((const char *)published + 4, expected_name) == 0);
  for (size_t i = 4 + strlen(expected_name); i < sizeof(published); i++)
    assert(published[i] == 0);
  return publish_result;
}


enum MQTTErrors mqtt_subscribe(struct mqtt_client *actual,
                               const char *topic, int max_qos) {
  ++subscribe_calls;
  assert(actual == &client && subscribe_calls == connect_calls);
  char expected[64];
  snprintf(expected, sizeof(expected), "accept/%s", expected_name);
  assert(strcmp(topic, expected) == 0 && max_qos == 1);
  /* Subscribed right after CONNECT, before this connection's first heartbeat. */
  assert(publish_calls == publishes_at_connect);
  return subscribe_result;
}

/* What MQTT-C does inside mqtt_sync when a message arrives. */
static void receive(const char *topic) {
  struct mqtt_response_publish message = {
      .topic_name = topic, .topic_name_size = (uint16_t)strlen(topic),
      .application_message = "", .application_message_size = 0};
  void *state = NULL;
  on_message(&state, &message);
}

enum MQTTErrors mqtt_sync(struct mqtt_client *actual) {
  assert(actual == &client);
  ++sync_calls;
  return sync_result;
}

enum MQTTErrors mqtt_disconnect(struct mqtt_client *actual) {
  assert(actual == &client);
  ++disconnect_calls;
  return MQTT_OK;
}

static void reset(void) {
  unsetenv("SECONDS_PER_SIM_HOUR");
  unsetenv("MQTT_HOST");
  unsetenv("MQTT_PORT");
  unsetenv("MQTT_USERNAME");
  unsetenv("MQTT_PASSWORD");
  init_result = connect_result = publish_result = sync_result = MQTT_OK;
  subscribe_result = MQTT_OK;
  lookup_result = tcp_result = socket_error = 0;
  poll_result = 1;
  init_calls = connect_calls = publish_calls = close_calls = 0;
  destroy_calls = free_calls = sync_calls = disconnect_calls = 0;
  subscribe_calls = 0;
  expected_name = "BOILING-7";
  expected_topic = HEARTBEAT_TOPIC;
  expected_host = "localhost";
  expected_port = "1883";
  expected_username = "admin";
  expected_password = "admin123";
}

static void check_cleanup_is_noop(void) {
  unsigned int previous_close = close_calls;
  unsigned int previous_destroy = destroy_calls;
  unsigned int previous_disconnect = disconnect_calls;
  unsigned int previous_sync = sync_calls;
  unsigned int previous_publish = publish_calls;
  heartbeat_destroy();
  heartbeat_destroy();
  heartbeat_update(HEARTBEAT_TOPIC, 10);
  assert(close_calls == previous_close && destroy_calls == previous_destroy);
  assert(disconnect_calls == previous_disconnect && sync_calls == previous_sync);
  assert(publish_calls == previous_publish);
}

static void test_initialization_failures(void) {
  reset();
  lookup_result = EAI_NONAME;
  assert(*heartbeat_init("BOILING", 7) == MQTT_ERROR_SOCKET_ERROR);
  assert(init_calls == 0 && close_calls == 0 && free_calls == 0);
  assert(*heartbeat_status() == MQTT_ERROR_SOCKET_ERROR);
  heartbeat_update(HEARTBEAT_TOPIC, 10);
  assert(publish_calls == 0 && sync_calls == 0);
  check_cleanup_is_noop();

  reset();
  tcp_result = -1;
  poll_result = 0;
  assert(*heartbeat_init("BOILING", 7) == MQTT_ERROR_SOCKET_ERROR);
  assert(init_calls == 0 && close_calls == 1 && free_calls == 1);
  check_cleanup_is_noop();

  reset();
  tcp_result = -1;
  socket_error = ECONNREFUSED;
  assert(*heartbeat_init("BOILING", 7) == MQTT_ERROR_SOCKET_ERROR);
  assert(init_calls == 0 && close_calls == 1);
  check_cleanup_is_noop();

  reset();
  init_result = MQTT_ERROR_RECV_BUFFER_TOO_SMALL;
  assert(*heartbeat_init("BOILING", 7) == init_result);
  assert(init_calls == 1 && connect_calls == 0 && close_calls == 1);
  assert(destroy_calls == 0);
  check_cleanup_is_noop();

  reset();
  connect_result = MQTT_ERROR_SEND_BUFFER_IS_FULL;
  assert(*heartbeat_init("BOILING", 7) == connect_result);
  assert(connect_calls == 1 && close_calls == 1 && destroy_calls == 1);
  assert(subscribe_calls == 0);
  check_cleanup_is_noop();

  reset();
  subscribe_result = MQTT_ERROR_SEND_BUFFER_IS_FULL;
  assert(*heartbeat_init("BOILING", 7) == subscribe_result);
  assert(subscribe_calls == 1 && close_calls == 1 && destroy_calls == 1);
  check_cleanup_is_noop();
}

static void test_identity_and_timing(char *prefix, const char *name,
                                     const char *topic) {
  reset();
  expected_name = name;
  expected_topic = topic;
  enum MQTTErrors *status = heartbeat_init(prefix, 7);
  assert(*status == MQTT_OK && status == heartbeat_status());
  assert(init_calls == 1 && connect_calls == 1 && free_calls == 1);
  heartbeat_update(topic, 0);
  assert(publish_calls == 1 && sync_calls == 1);
  heartbeat_update(topic, 0);
  assert(publish_calls == 1);
  assert(heartbeat_update(topic, 5) == status);
  assert(publish_calls == 2 && sync_calls == 3);
  heartbeat_update(topic, 5);
  assert(publish_calls == 2);
  heartbeat_update(topic, 10);
  assert(publish_calls == 3);
  heartbeat_destroy();
  assert(disconnect_calls == 1 && destroy_calls == 1 && close_calls == 1);
  check_cleanup_is_noop();
}

static void test_reinitialization(void) {
  reset();
  expected_name = "FERMENTATION_MATURATION-23";
  assert(*heartbeat_init("FERMENTATION_MATURATION", 23) == MQTT_OK);
  heartbeat_update(HEARTBEAT_TOPIC, 5);
  assert(publish_calls == 1);
  expected_name = "BOILING-7";
  assert(*heartbeat_init("BOILING", 7) == MQTT_OK);
  assert(init_calls == 2 && connect_calls == 2);
  assert(disconnect_calls == 1 && destroy_calls == 1 && close_calls == 1);
  heartbeat_update(HEARTBEAT_TOPIC, 5);
  assert(publish_calls == 2); /* Shorter names must not retain the old suffix. */
  heartbeat_destroy();
  assert(disconnect_calls == 2 && destroy_calls == 2 && close_calls == 2);
  check_cleanup_is_noop();
}

/* Only a message on this machine's own accept topic counts. */
static void test_accept(void) {
  reset();
  assert(*heartbeat_init("BOILING", 7) == MQTT_OK);
  assert(subscribe_calls == 1 && heartbeat_accepted() == 0);
  heartbeat_update(HEARTBEAT_TOPIC, 0);
  receive("heartbeat");
  receive("accept/BOILING-70");
  receive("accept/BOILING-");
  receive("accept/MASHING-7");
  assert(heartbeat_accepted() == 0);
  receive("accept/BOILING-7");
  assert(heartbeat_accepted() == 1);
  receive("accept/BOILING-7"); /* A repeated accept changes nothing. */
  assert(heartbeat_accepted() == 1);

  /* A new connection must be accepted again. */
  expected_name = "BOILING-8";
  assert(*heartbeat_init("BOILING", 8) == MQTT_OK);
  assert(heartbeat_accepted() == 0);
  receive("accept/BOILING-7");
  assert(heartbeat_accepted() == 0);
  receive("accept/BOILING-8");
  assert(heartbeat_accepted() == 1);
  heartbeat_destroy();

  /* A failed init never counts as accepted. */
  reset();
  lookup_result = EAI_NONAME;
  assert(*heartbeat_init("BOILING", 7) == MQTT_ERROR_SOCKET_ERROR);
  assert(heartbeat_accepted() == 0);
}

static void test_broker_settings(void) {
  reset();
  expected_host = "rabbitmq";
  expected_port = "1884";
  expected_username = "machine";
  expected_password = "test-password";
  assert(setenv("MQTT_HOST", expected_host, 1) == 0);
  assert(setenv("MQTT_PORT", expected_port, 1) == 0);
  assert(setenv("MQTT_USERNAME", expected_username, 1) == 0);
  assert(setenv("MQTT_PASSWORD", expected_password, 1) == 0);
  assert(*heartbeat_init("BOILING", 7) == MQTT_OK);
  assert(init_calls == 1 && connect_calls == 1);
  heartbeat_destroy();

  reset();
  expected_username = expected_password = NULL;
  assert(setenv("MQTT_USERNAME", "", 1) == 0);
  assert(setenv("MQTT_PASSWORD", "", 1) == 0);
  assert(*heartbeat_init("BOILING", 7) == MQTT_OK);
  heartbeat_destroy();
}

static void test_runtime_failures(void) {
  reset();
  enum MQTTErrors *status = heartbeat_init("BOILING", 7);
  publish_result = MQTT_ERROR_SEND_BUFFER_IS_FULL;
  heartbeat_update(HEARTBEAT_TOPIC, 5);
  assert(*status == publish_result && sync_calls == 0 && publish_calls == 1);
  heartbeat_update(HEARTBEAT_TOPIC, 10);
  assert(sync_calls == 0 && publish_calls == 1);
  heartbeat_destroy();

  reset();
  status = heartbeat_init("BOILING", 7);
  sync_result = MQTT_ERROR_SOCKET_ERROR;
  heartbeat_update(HEARTBEAT_TOPIC, 1);
  assert(*status == sync_result && sync_calls == 1 && publish_calls == 1);
  heartbeat_update(HEARTBEAT_TOPIC, 10);
  assert(sync_calls == 1 && publish_calls == 1);
  heartbeat_destroy();
}

static void test_invalid_names(void) {
  char *invalid[] = {"", "123456789012345678901234567890", "\xc3\xa9"};
  for (unsigned int i = 0; i < sizeof(invalid) / sizeof(invalid[0]); i++) {
    reset();
    assert(*heartbeat_init(invalid[i], 23) == MQTT_ERROR_MALFORMED_REQUEST);
    assert(init_calls == 0 && connect_calls == 0 && free_calls == 0);
    check_cleanup_is_noop();
  }
  reset();
  assert(*heartbeat_init(NULL, 0) == MQTT_ERROR_NULLPTR);
  assert(init_calls == 0 && free_calls == 0);
  check_cleanup_is_noop();
  reset();
  assert(*heartbeat_init("BOILING", -1) == MQTT_ERROR_MALFORMED_REQUEST);
  assert(init_calls == 0 && free_calls == 0);
  check_cleanup_is_noop();
}

/* Heartbeats take real seconds, so the simulation speed must not change them. */
static void test_interval_is_five_real_seconds_at_any_speed(void) {
  const char *speeds[] = {"1", "60", "3600", "2147483647"};
  for (unsigned int i = 0; i < sizeof(speeds) / sizeof(speeds[0]); i++) {
    reset();
    assert(setenv("SECONDS_PER_SIM_HOUR", speeds[i], 1) == 0);
    assert(*heartbeat_init("BOILING", 7) == MQTT_OK);
    heartbeat_update(HEARTBEAT_TOPIC, 0);
    assert(publish_calls == 1); /* Announce immediately. */
    heartbeat_update(HEARTBEAT_TOPIC, 4);
    assert(publish_calls == 1);
    heartbeat_update(HEARTBEAT_TOPIC, 5);
    assert(publish_calls == 2);
    heartbeat_update(HEARTBEAT_TOPIC, 9);
    assert(publish_calls == 2);
    heartbeat_update(HEARTBEAT_TOPIC, 10);
    assert(publish_calls == 3 && sync_calls == 5);
    heartbeat_destroy();
    check_cleanup_is_noop();
  }
  assert(unsetenv("SECONDS_PER_SIM_HOUR") == 0);
}

static void test_delays_do_not_shift_the_five_second_schedule(void) {
  reset();
  assert(*heartbeat_init("BOILING", 7) == MQTT_OK);
  heartbeat_update(HEARTBEAT_TOPIC, 0);
  heartbeat_update(HEARTBEAT_TOPIC, 6); /* Late for the deadline at 5. */
  assert(publish_calls == 2);
  heartbeat_update(HEARTBEAT_TOPIC, 9);
  assert(publish_calls == 2);
  heartbeat_update(HEARTBEAT_TOPIC, 10); /* Next deadline remains at 10. */
  assert(publish_calls == 3);
  heartbeat_update(HEARTBEAT_TOPIC, 100);
  heartbeat_update(HEARTBEAT_TOPIC, 100);
  assert(publish_calls == 4); /* Skip missed deadlines without a publish burst. */
  heartbeat_update(HEARTBEAT_TOPIC, 105);
  assert(publish_calls == 5);
  heartbeat_destroy();
}

/* Export bytes captured from the real heartbeat_send implementation so the
 * Java tests can feed them directly to both production scheduler decoders. */
static void write_fixture(FILE *output, char *prefix, int index) {
  reset();
  char name[32];
  int length = snprintf(name, sizeof(name), "%s-%d", prefix, index);
  assert(length > 0 && (size_t)length < sizeof(name));
  expected_name = name;
  assert(*heartbeat_init(prefix, index) == MQTT_OK);
  heartbeat_update(HEARTBEAT_TOPIC, 5);
  assert(publish_calls == 1);
  assert(fwrite(published, sizeof(published), 1, output) == 1);
  heartbeat_destroy();
}

int main(int argc, char **argv) {
  if (argc == 3 && strcmp(argv[1], "--write-fixtures") == 0) {
    FILE *output = fopen(argv[2], "wb");
    assert(output != NULL);
    char *types[] = {"MASHING", "LAUTERING", "BOILING", "WHIRLPOOLING", "FILTERING"};
    for (unsigned int i = 0; i < sizeof(types) / sizeof(types[0]); i++)
      write_fixture(output, types[i], 0);
    for (int i = 0; i < 24; i++)
      write_fixture(output, "FERMENTATION_MATURATION", i);
    write_fixture(output, "12345678901234567890123456789", 7);
    assert(fclose(output) == 0);
    return 0;
  }
  assert(argc == 1);
  reset();
  check_cleanup_is_noop();
  test_initialization_failures();
  test_invalid_names();
  test_interval_is_five_real_seconds_at_any_speed();
  test_delays_do_not_shift_the_five_second_schedule();
  test_identity_and_timing("BOILING", "BOILING-7", HEARTBEAT_TOPIC);
  test_identity_and_timing("FERMENTATION_MATURATION",
                           "FERMENTATION_MATURATION-7", HEARTBEAT_TOPIC);
  test_identity_and_timing("12345678901234567890123456789",
                           "12345678901234567890123456789-7", HEARTBEAT_TOPIC);
  test_runtime_failures();
  test_reinitialization();
  test_accept();
  test_broker_settings();
  puts("Heartbeat tests passed.");
  return 0;
}
