import shutil
import threading
import time
from pathlib import Path

MARKER = '.reset'
PHASES = ('pausing the generator', 'stopping Flink', 'clearing the topics',
          'restoring the prices', 'emptying the verification',
          'loading the customers', 'starting Flink')
WAIT_SECONDS = 180


class Reset:
    """The sequence of "Reiniciar". Each collaborator is injected, so the
    order and the cleanup can be tested without Kafka or Flink."""

    # pylint: disable=too-many-arguments,too-many-positional-arguments
    def __init__(self,
                 generator,
                 flink,
                 kafka,
                 database,
                 verifier,
                 checkpoints,
                 ready,
                 sleep=time.sleep,
                 clock=time.monotonic):
        self.generator = generator
        self.flink = flink
        self.kafka = kafka
        self.database = database
        self.verifier = verifier
        self.checkpoints = Path(checkpoints)
        self.ready = ready
        self.sleep = sleep
        self.clock = clock
        self.lock = threading.Lock()
        self.status = {
            'running': False,
            'phase': None,
            'error': None,
            'duration_seconds': None
        }

    def start(self, background=True):
        if not self.lock.acquire(blocking=False):  # pylint: disable=consider-using-with
            return False
        self.status.update(running=True, phase=PHASES[0], error=None)
        if background:
            threading.Thread(target=self._run, daemon=True).start()
        else:
            self._run()
        return True

    def snapshot(self):
        return dict(self.status)

    def _phase(self, index):
        self.status['phase'] = PHASES[index]

    def _wait(self, condition, description):
        deadline = self.clock() + WAIT_SECONDS
        while not condition():
            if self.clock() > deadline:
                raise TimeoutError(f'{description} did not happen in time')
            self.sleep(1)

    def _run(self):
        marker = self.checkpoints / MARKER
        started = self.clock()
        try:
            self._phase(0)
            self.generator.post('/pause')
            self._phase(1)
            marker.touch()
            self.flink.cancel_all()
            self._wait(lambda: not self.flink.live_jobs(),
                       'the cancellation of the job')
            self._phase(2)
            self.kafka.clear_topics()
            self._phase(3)
            self.database.restore_seed()
            self._phase(4)
            self.verifier.post('/reset')
            self._phase(5)
            self.generator.post('/reset')
            self._phase(6)
            self._remove_checkpoints()
        except Exception as error:  # pylint: disable=broad-exception-caught
            self.status['error'] = f'{type(error).__name__}: {error}'
        finally:
            marker.unlink(missing_ok=True)
        try:
            if not self.status['error']:
                self._wait(self.ready, 'the start of the job')
        except TimeoutError as error:
            self.status['error'] = f'{type(error).__name__}: {error}'
        finally:
            self.status.update(running=False,
                               phase=None,
                               duration_seconds=round(self.clock() - started,
                                                      1))
            self.lock.release()

    def _remove_checkpoints(self):
        for path in self.checkpoints.iterdir():
            if path.name == MARKER:
                continue
            if path.is_dir():
                shutil.rmtree(path, ignore_errors=True)
            else:
                path.unlink(missing_ok=True)
