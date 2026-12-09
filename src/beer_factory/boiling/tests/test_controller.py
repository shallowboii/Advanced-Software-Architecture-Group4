"""Run the real controller with deterministic clock and heartbeat doubles."""
import os
import subprocess
import sys
import unittest

BINARY = os.path.abspath(sys.argv.pop(1))


class ControllerTests(unittest.TestCase):
    def run_controller(self, *args, scenario="normal", brokers="test-broker:9092",
                       seconds_per_hour="3600"):
        env = {**os.environ, "CONTROLLER_SCENARIO": scenario,
               "SECONDS_PER_SIM_HOUR": seconds_per_hour}
        if brokers is None:
            env.pop("KAFKA_BROKERS", None)
        else:
            env["KAFKA_BROKERS"] = brokers
        return subprocess.run(
            [BINARY, *args], capture_output=True, text=True, timeout=5,
            env=env,
        )

    def test_requires_one_argument(self):
        for args in [(), ("1", "2")]:
            with self.subTest(args=args):
                result = self.run_controller(*args)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("<machine-number>", result.stderr)
                self.assertNotIn("INIT", result.stdout)

    def test_machine_number_reaches_heartbeat_service(self):
        for number in ["0", "7", "42"]:
            with self.subTest(number=number):
                result = self.run_controller(number)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f"INIT {number}\n", result.stdout)

    def test_default_kafka_broker(self):
        for brokers in [None, ""]:
            with self.subTest(brokers=brokers):
                result = self.run_controller("7", brokers=brokers)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("BROKERS localhost:9092\n", result.stdout)

    def test_batch_deadline_and_heartbeats_while_waiting(self):
        result = self.run_controller("7")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assertEqual(result.stdout.count("Boiling started"), 1)
        self.assertEqual(result.stdout.count("Boiling complete; waiting."), 1)
        self.assertEqual(result.stdout.count("KAFKA 4 B-1\n"), 1)
        self.assertEqual(result.stdout.count("KAFKA 3 B-1\n"), 1)
        self.assertNotIn("B-busy", result.stdout)
        for tick in [0, 5, 3599, 3600, 3605]:
            self.assertIn(f"SEND {tick} heartbeat\n", result.stdout)
        self.assertEqual(result.stdout.count("SEND "), 5)
        self.assertNotIn("waiting.", result.stdout.split("SYNC 3599")[0])
        self.assertIn("waiting.", result.stdout.split("SEND 3605")[0])

    def test_heartbeat_failures_do_not_stop_boiling(self):
        for scenario in ["init-error", "send-error", "sync-error"]:
            with self.subTest(scenario=scenario):
                result = self.run_controller("7", scenario=scenario)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("Boiling complete; waiting.", result.stdout)
                self.assertNotIn("SEND 5 ", result.stdout)
                if scenario == "init-error":
                    self.assertNotIn("SEND", result.stdout)
                else:
                    self.assertEqual(result.stderr.count("Error while handling heartbeats"), 1)
                if scenario == "send-error":
                    self.assertNotIn("SYNC", result.stdout)

    def test_stop_acknowledges_interrupted_batch_without_completing_it(self):
        result = self.run_controller("7", scenario="stop")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("KAFKA 4 B-1\n", result.stdout)
        self.assertEqual(result.stdout.count("KAFKA 6 B-1\n"), 1)
        self.assertNotIn("KAFKA 3", result.stdout)
        self.assertNotIn("Boiling complete", result.stdout)
        self.assertIn("SEND 3605 heartbeat", result.stdout)

    def test_flush_discards_the_batch_and_answers_idle(self):
        # The scheduler flushes a machine that comes back from quarantine and
        # waits for an IDLE sent after its FLUSH.
        result = self.run_controller("7", scenario="flush")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("KAFKA 4 B-1\n", result.stdout)
        self.assertIn("Boiling flushed", result.stdout)
        after_flush = result.stdout.split("Boiling flushed")[1]
        self.assertEqual(result.stdout.count("KAFKA 3 "), 1)
        self.assertIn("KAFKA 3 ", after_flush)
        self.assertNotIn("Boiling complete", result.stdout)
        self.assertIn("SEND 3605 heartbeat", result.stdout)

    def test_clock_failure_cleans_up_and_exits(self):
        result = self.run_controller("7", scenario="clock-error")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("clock_gettime", result.stderr)
        self.assertIn("DESTROY", result.stdout)
        self.assertIn("CONSUMER_CLOSE", result.stdout)
        self.assertIn("PRODUCER_CLOSE", result.stdout)
        self.assertNotIn("Boiling complete", result.stdout)

    def test_waits_for_start_for_this_machine(self):
        for scenario in ["no-start", "wrong-id", "status-only"]:
            with self.subTest(scenario=scenario):
                result = self.run_controller("7", scenario=scenario)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertNotIn("Boiling started", result.stdout)
                self.assertNotIn("KAFKA ", result.stdout)
                self.assertIn("SEND 3605 heartbeat", result.stdout)

    def test_acceleration_speeds_up_the_process_but_not_heartbeats(self):
        result = self.run_controller("7", seconds_per_hour="1")
        self.assertEqual(result.returncode, 0, result.stderr)
        # Boiling runs on simulated time, so it finishes within the first real second...
        self.assertIn("Boiling complete; waiting.", result.stdout.split("SYNC 1")[0])
        # ...but heartbeats stay every 5 real seconds, exactly as at real-time speed.
        self.assertEqual(result.stdout.count("SEND "), 5)
        for tick in [0, 5, 3599, 3600, 3605]:
            self.assertIn(f"SEND {tick} heartbeat", result.stdout)
        for tick in [1, 4]:
            self.assertNotIn(f"SEND {tick} heartbeat", result.stdout)

    def test_joins_kafka_right_away_once_accepted(self):
        result = self.run_controller("7")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.count("CONSUMER_NEW"), 1)
        self.assertIn("CONSUMER_NEW 0\n", result.stdout)
        # Joined in the same loop, so it never registers: it heartbeats right away.
        self.assertIn("SEND 0 heartbeat\n", result.stdout)
        self.assertNotIn(" register", result.stdout)

    def test_no_kafka_until_the_scheduler_accepts(self):
        result = self.run_controller("7", scenario="late-accept")
        self.assertEqual(result.returncode, 0, result.stderr)
        before_accept = result.stdout.split("CONSUMER_NEW")[0]
        # It registers while waiting, so the scheduler can find and accept us...
        self.assertIn("SEND 0 register", before_accept)
        # ...joins Kafka only once accepted (4 s), and then heartbeats instead.
        self.assertIn("CONSUMER_NEW 4\n", result.stdout)
        self.assertIn("SEND 5 heartbeat\n", result.stdout)
        # Starts sent before we joined never reach us.
        self.assertNotIn("Boiling started", result.stdout)

    def test_registers_until_the_consumer_has_its_partition(self):
        result = self.run_controller("7", scenario="slow-join")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("CONSUMER_NEW 0\n", result.stdout)
        # Accepted at once, but commands reach us only from 4 s: keep registering.
        self.assertIn("SEND 0 register\n", result.stdout)
        self.assertIn("SEND 5 heartbeat\n", result.stdout)

    def test_gives_up_when_never_accepted(self):
        result = self.run_controller("7", scenario="no-accept")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Not accepted by a scheduler within 600 seconds", result.stderr)
        self.assertNotIn("CONSUMER_NEW", result.stdout)
        self.assertNotIn("CONSUMER_CLOSE", result.stdout)  # never joined
        # It kept registering while it waited, and it cleans up.
        self.assertIn("SEND 5 register", result.stdout)
        self.assertNotIn(" heartbeat", result.stdout)
        self.assertNotIn("SEND 3599", result.stdout)  # gave up at 600 s
        self.assertIn("DESTROY", result.stdout)
        self.assertIn("PRODUCER_CLOSE", result.stdout)

    def test_rejects_invalid_timescale_before_connecting(self):
        for value in ["0", "-1", "1.5", "bad", "2147483648"]:
            with self.subTest(value=value):
                result = self.run_controller("7", seconds_per_hour=value)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("SECONDS_PER_SIM_HOUR", result.stderr)
                self.assertNotIn("INIT", result.stdout)


if __name__ == "__main__":
    unittest.main()
