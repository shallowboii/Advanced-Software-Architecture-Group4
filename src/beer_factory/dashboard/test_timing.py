"""Tests for timing.py:  python -m unittest discover -s dashboard"""
import unittest

from timing import STOP_WAIT_S, StatusDelays, StopTrials, shown_after

RECEIVED = 1_000_000  # when the scheduler got the stop request, ms on the cluster's clock


class ShownAfterTest(unittest.TestCase):
    def test_adds_the_age_at_the_scheduler_to_the_request_time(self):
        # Changed 500 ms before the scheduler answered; the request took 0.2 s.
        self.assertAlmostEqual(0.7, shown_after(10_500, 10_000, sent=50.0, taken=50.2))


class StatusDelaysTest(unittest.TestCase):
    def test_counts_changes_shown_within_one_second(self):
        delays = StatusDelays()
        self.assertEqual("No status change timed yet.", delays.summary())
        self.assertFalse(delays.add(0.2))
        self.assertFalse(delays.add(1.0))
        self.assertTrue(delays.add(1.3), "over 1 s is late")
        self.assertEqual("Since the dashboard connected: 3 status changes, 2 shown within 1 s "
                         "(66.7%), slowest 1.30 s, average 0.83 s", delays.summary())


class StopTrialsTest(unittest.TestCase):
    def setUp(self):
        self.stops = StopTrials()

    def test_one_machine_is_safe_after_round_trip_plus_wait_for_stop_ack(self):
        self.stops.start(False, ["BOILING-0"], click=100.0, answered=100.05, received_ms=RECEIVED)
        self.assertEqual([], self.stops.check(100.1), "no STOP_ACK yet")
        self.stops.ack("BOILING-0", RECEIVED + 20)
        self.stops.shown_stopped("BOILING-0", RECEIVED + 30, taken=100.3)
        [(machine, report)] = self.stops.check(100.4)
        self.assertEqual("BOILING-0", machine)
        self.assertEqual("EMERGENCY STOP BOILING-0: safe state (STOP_ACK sent) at most 0.070 s "
                         "after the click; scheduler got the request -> STOP_ACK 0.020 s; "
                         "shown as Stopped 0.30 s after the click", report)
        self.assertEqual([], self.stops.check(100.5), "reported once")
        self.assertEqual("Emergency stops, click -> safe state (at most): one machine 1x, "
                         "average 0.070 s, slowest 0.070 s", self.stops.summary())

    def test_stop_all_waits_for_the_last_machine(self):
        self.stops.start(True, ["MASHING-0", "BOILING-0"], click=100.0, answered=100.05,
                         received_ms=RECEIVED)
        for name, after_ms in (("MASHING-0", 10), ("BOILING-0", 40)):
            self.stops.ack(name, RECEIVED + after_ms)
            self.stops.shown_stopped(name, RECEIVED + after_ms, taken=100.3)
        [(machine, report)] = self.stops.check(100.4)
        self.assertIsNone(machine, "about every machine")
        self.assertIn("at most 0.090 s after the click for all 2 machines (last: BOILING-0)", report)
        self.assertEqual([0.09], [round(t, 3) for t in self.stops.times["all"]])

    def test_a_stop_ack_from_before_the_request_does_not_count(self):
        self.stops.ack("BOILING-0", RECEIVED - 5_000)  # an earlier stop's
        self.stops.start(False, ["BOILING-0"], click=100.0, answered=100.05, received_ms=RECEIVED)
        self.assertEqual([], self.stops.check(100.0 + STOP_WAIT_S))
        [(_, report)] = self.stops.check(100.1 + STOP_WAIT_S)
        self.assertEqual(f"EMERGENCY STOP BOILING-0: no STOP_ACK after {STOP_WAIT_S} s from BOILING-0",
                         report)
        self.assertEqual("No emergency stop timed yet.", self.stops.summary())


if __name__ == "__main__":
    unittest.main()
