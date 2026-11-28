#include "simulation_clock.h"

#include <assert.h>

int main(void) {
  unsigned int seconds;
  unsetenv("SECONDS_PER_SIM_HOUR");
  assert(simulation_clock_init(&seconds) && seconds == 1);
  assert(setenv("SECONDS_PER_SIM_HOUR", "3600", 1) == 0);
  assert(simulation_clock_init(&seconds) && seconds == 3600);
  struct timespec now = {.tv_sec = 3, .tv_nsec = 500000000};
  assert(simulation_clock_seconds(&now, seconds) == 3);
  assert(simulation_clock_seconds(&now, 1) == 12600);
  assert(simulation_clock_seconds(&now, 7) == 1800);
  now = (struct timespec){.tv_sec = 1, .tv_nsec = 999999999};
  assert(simulation_clock_seconds(&now, 1) == 7199);
  now = (struct timespec){.tv_sec = 1000000000, .tv_nsec = 500000000};
  assert(simulation_clock_seconds(&now, 1) == 3600000001800ULL);
  assert(simulation_clock_seconds(&now, INT_MAX) == 1676);
  const char *invalid[] = {"0", "-1", "+1", " 1", "1.5", "bad", "2147483648"};
  for (unsigned int i = 0; i < sizeof(invalid) / sizeof(invalid[0]); i++) {
    assert(setenv("SECONDS_PER_SIM_HOUR", invalid[i], 1) == 0);
    assert(!simulation_clock_init(&seconds));
  }
  puts("Simulation clock tests passed.");
  return 0;
}
