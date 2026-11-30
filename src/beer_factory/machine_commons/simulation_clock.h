#pragma once

#include <errno.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/* One runtime setting shared with the Java schedulers and mock machines. */
static inline int simulation_clock_init(unsigned int *seconds_per_hour) {
  const char *value = getenv("SECONDS_PER_SIM_HOUR");
  if (value == NULL || value[0] == '\0')
    value = "1";
  errno = 0;
  char *end;
  unsigned long parsed = strtoul(value, &end, 10);
  if (errno != 0 || *end != '\0' || parsed == 0 || parsed > INT_MAX ||
      strspn(value, "0123456789") != strlen(value)) {
    fprintf(stderr, "SECONDS_PER_SIM_HOUR must be an integer from 1 to %d.\n",
            INT_MAX);
    return 0;
  }
  *seconds_per_hour = (unsigned int)parsed;
  return 1;
}

/* Keep fractional real seconds until after scaling, without floating point.
 * Process controllers use simulated seconds; MQTT heartbeats use real seconds. */
static inline uint64_t simulation_clock_seconds(const struct timespec *now,
                                                unsigned int seconds_per_hour) {
  const uint64_t nanos_per_second = 1000000000;
  const uint64_t scaled_seconds = (uint64_t)now->tv_sec * 3600;
  return scaled_seconds / seconds_per_hour +
         ((scaled_seconds % seconds_per_hour) * nanos_per_second +
          (uint64_t)now->tv_nsec * 3600) /
             ((uint64_t)seconds_per_hour * nanos_per_second);
}
