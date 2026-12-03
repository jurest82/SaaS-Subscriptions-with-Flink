import threading
import time
from datetime import datetime, timezone

TICK_SECONDS = 0.01
MAX_ELAPSED_SECONDS = 1.0
DEFAULT_RATE = 1000
MIN_RATE = 100
MAX_RATE = 3000
WARN_AFTER_SECONDS = 1800
GRACE_SECONDS = 180
PAUSE_AFTER_SECONDS = WARN_AFTER_SECONDS + GRACE_SECONDS


class Emitter:

    def __init__(self, engine, publisher, clock=time.monotonic):
        self.engine = engine
        self.publisher = publisher
        self.clock = clock
        self.rate = DEFAULT_RATE
        self.running = False
        self.run_started = None
        self.auto_paused = False
        self.resetting = False
        self.carry = 0.0
        self.lock = threading.RLock()

    def start(self):
        with self.lock:
            if not self.running:
                self.run_started = self.clock()
            self.running = True
            self.auto_paused = False

    def extend(self):
        """Starts the count of the continuous run again, so the generator
        does not pause itself yet."""
        with self.lock:
            if self.running:
                self.run_started = self.clock()

    def pause(self):
        with self.lock:
            self.run_started = None
            if self.running:
                self.running = False
            for _, event, _ in self.engine.drain():
                self.publisher.publish_event(event)

    def set_rate(self, rate):
        if (isinstance(rate, bool) or not isinstance(rate, int) or
                not MIN_RATE <= rate <= MAX_RATE):
            raise ValueError(
                f'the rate must be an integer from {MIN_RATE} to {MAX_RATE}')
        with self.lock:
            self.rate = rate

    def start_scenario(self, name):
        with self.lock:
            self.engine.start_scenario(name, datetime.now(timezone.utc))

    def reset(self):
        self.resetting = True
        try:
            with self.lock:
                self.running = False
                self.run_started = None
                self.auto_paused = False
                self.engine.reset()
                self.carry = 0.0
                for customer in self.engine.initial_customers():
                    self.publisher.publish_customer(customer)
                self.publisher.flush()
        finally:
            self.resetting = False

    def step(self, now, elapsed):
        with self.lock:
            if self._ran_too_long():
                self.pause()
                self.auto_paused = True
            if self.running:
                self.carry += self.rate * min(elapsed, MAX_ELAPSED_SECONDS)
                count = int(self.carry)
                self.carry -= count
                for _ in range(count):
                    self.engine.generate(now)
                for event in self.engine.due(now):
                    self.publisher.publish_event(event)
            self.publisher.poll()

    def _ran_too_long(self):
        return (self.running and self.run_started is not None and
                self.clock() - self.run_started >= PAUSE_AFTER_SECONDS)

    def status(self):
        if self.resetting:
            state = 'resetting'
        else:
            state = 'running' if self.running else 'paused'
        status = self.engine.status(datetime.now(timezone.utc))
        status['state'] = state
        status['rate'] = self.rate
        status['run_seconds'] = None if self.run_started is None else int(
            self.clock() - self.run_started)
        status['warn_after_seconds'] = WARN_AFTER_SECONDS
        status['pause_after_seconds'] = PAUSE_AFTER_SECONDS
        status['auto_paused'] = self.auto_paused
        status['total_active_customers'] = sum(
            status['active_customers'].values())
        return status

    def run(self, stop):
        last = time.monotonic()
        while not stop.wait(TICK_SECONDS):
            now = time.monotonic()
            self.step(datetime.now(timezone.utc), now - last)
            last = now
