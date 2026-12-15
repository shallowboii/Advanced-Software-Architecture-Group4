"""Timing what the dashboard shows, for two requirements:
- a status change is on the screen within SHOWN_WITHIN_S;
- an emergency stop reaches the safe state (the machine's STOP_ACK) within X s.

No clocks are compared: each time difference is read on one clock, the
dashboard's or the cluster's. No Tk here, so it is tested on its own
(test_timing.py).
"""
import datetime
import time

SHOWN_WITHIN_S = 1.0     # requirement: a status change is on the screen within 1 s
STOP_WAIT_S = 30         # an emergency stop still missing STOP_ACKs is reported after this


def clock(epoch_s):
    """Local "HH:MM:SS.mmm"."""
    return time.strftime("%H:%M:%S", time.localtime(epoch_s)) + f".{int(epoch_s * 1000) % 1000:03d}"


def local_clock(utc_stamp):
    """UTC "2026-12-10T10:59:26..." as kubectl prints it -> local "11:59:26"."""
    try:
        moment = datetime.datetime.strptime(utc_stamp[:19], "%Y-%m-%dT%H:%M:%S")
    except ValueError:
        return "--:--:--"
    return moment.replace(tzinfo=datetime.timezone.utc).astimezone().strftime("%H:%M:%S")


def ago(when, now):
    return "never" if when is None else f"{int(now - when)} s ago"


def shown_after(scheduler_now_ms, at_ms, sent, taken):
    """At most how long a status change took to reach the screen: its age at the
    scheduler when it answered (cluster clock), plus the time from sending the
    request until the window took the answer (dashboard clock)."""
    return (scheduler_now_ms - at_ms) / 1000 + (taken - sent)


class StatusDelays:
    """Every status change timed since the dashboard connected."""

    def __init__(self):
        self.delays = []

    def add(self, delay):
        """Returns True if the change was late."""
        self.delays.append(delay)
        return delay > SHOWN_WITHIN_S

    def summary(self):
        if not self.delays:
            return "No status change timed yet."
        within = sum(1 for delay in self.delays if delay <= SHOWN_WITHIN_S)
        return (f"Since the dashboard connected: {len(self.delays)} status changes, {within} shown "
                f"within {SHOWN_WITHIN_S:g} s ({100 * within / len(self.delays):.1f}%), slowest "
                f"{max(self.delays):.2f} s, average {sum(self.delays) / len(self.delays):.2f} s")


class StopTrials:
    """Emergency stops, timed from the click: safe once the machine has sent its
    STOP_ACK (it does so after stopping), shown once the window took its STOPPED
    state. Click -> request arrived is at most the request's round trip, so a
    safe time is rtt + (STOP_ACK sent - request received), both on the cluster's
    clock for the second part."""

    def __init__(self):
        self.open = []                       # stops still being timed
        self.acks = {}                       # machine -> when it sent its last STOP_ACK (ms)
        self.stopped = {}                    # machine -> (STOPPED event time ms, when it was shown)
        self.times = {"one": [], "all": []}  # click -> safe state, seconds

    def start(self, every, machines, click, answered, received_ms):
        """A stop the scheduler answered: machines are the ones now STOPPING."""
        self.open.append({"all": every, "machines": machines, "click": click,
                          "rtt": answered - click, "received": received_ms,
                          "safe": {}, "shown": {}})

    def ack(self, machine, at_ms):
        self.acks[machine] = at_ms

    def shown_stopped(self, machine, at_ms, taken):
        self.stopped[machine] = (at_ms, taken)

    def check(self, now):
        """Returns [(machine, report)] for each stop that is complete, or still missing
        STOP_ACKs after STOP_WAIT_S; machine is None for a stop of all machines."""
        reports = []
        for trial in list(self.open):
            for name in trial["machines"]:
                ack = self.acks.get(name)
                if name not in trial["safe"] and ack is not None and ack >= trial["received"]:
                    trial["safe"][name] = trial["rtt"] + (ack - trial["received"]) / 1000
                stopped = self.stopped.get(name)
                if name not in trial["shown"] and stopped and stopped[0] >= trial["received"]:
                    trial["shown"][name] = stopped[1] - trial["click"]
            complete = len(trial["safe"]) == len(trial["shown"]) == len(trial["machines"])
            if complete or now - trial["click"] > STOP_WAIT_S:
                self.open.remove(trial)
                reports.append((None if trial["all"] else trial["machines"][0], self.report(trial)))
        return reports

    def report(self, trial):
        machines, safe, shown = trial["machines"], trial["safe"], trial["shown"]
        what = "EMERGENCY STOP ALL" if trial["all"] else f"EMERGENCY STOP {machines[0]}"
        if len(safe) == len(machines):
            last = max(safe, key=safe.get)
            self.times["all" if trial["all"] else "one"].append(safe[last])
            text = (f"{what}: safe state (STOP_ACK sent) at most {safe[last]:.3f} s after the click"
                    + (f" for all {len(machines)} machines (last: {last})" if trial["all"] else "")
                    + f"; scheduler got the request -> STOP_ACK {safe[last] - trial['rtt']:.3f} s")
        else:
            missing = [name for name in machines if name not in safe]
            text = (f"{what}: no STOP_ACK after {STOP_WAIT_S} s from {', '.join(missing[:5])}"
                    + (", ..." if len(missing) > 5 else ""))
        if len(shown) == len(machines):
            text += f"; shown as Stopped {max(shown.values()):.2f} s after the click"
        return text

    def summary(self):
        parts = []
        for kind, title in (("one", "one machine"), ("all", "all machines")):
            times = self.times[kind]
            if times:
                parts.append(f"{title} {len(times)}x, average {sum(times) / len(times):.3f} s, "
                             f"slowest {max(times):.3f} s")
        return ("Emergency stops, click -> safe state (at most): " + "; ".join(parts)
                if parts else "No emergency stop timed yet.")
