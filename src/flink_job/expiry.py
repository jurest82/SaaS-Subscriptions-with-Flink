import time
from collections import deque

FORGET_AFTER_SECONDS = 120


class Expiry:
    """The customers that cancelled, per bucket, in the order in which their
    timeline may be forgotten. It lives in the memory of the Python worker, so
    after a restart the pending ones stay in the state."""

    def __init__(self, clock=time.monotonic, delay=FORGET_AFTER_SECONDS):
        self.clock = clock
        self.delay = delay
        self.pending = {}

    def schedule(self, bucket, customer_id):
        self.pending.setdefault(bucket, deque()).append(
            (self.clock() + self.delay, customer_id))

    def due(self, bucket):
        queue = self.pending.get(bucket)
        now = self.clock()
        while queue and queue[0][0] <= now:
            yield queue.popleft()[1]
