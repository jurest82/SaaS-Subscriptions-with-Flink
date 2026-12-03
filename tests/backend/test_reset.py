import threading

from backend.reset import MARKER, PHASES, WAIT_SECONDS, Reset


class FakeTime:

    def __init__(self):
        self.now = 0.0

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class World:
    """Records what the reset does and what the marker looks like at each
    step."""

    def __init__(self, directory, fail_at=None, jobs_to_stop=1):
        self.directory = directory
        self.fail_at = fail_at
        self.jobs = jobs_to_stop
        self.calls = []
        self.phases = []
        self.time = FakeTime()
        self.reset = None
        (directory / 'job-1').mkdir()
        (directory / 'job-1' / 'chk-5').mkdir()
        self.checkpoint_seen_at_marker_removal = None

    def note(self, name):
        marker = (self.directory / MARKER).exists()
        self.calls.append((name, marker))
        self.phases.append(self.reset.snapshot()['phase'])
        if self.fail_at == name:
            raise RuntimeError(f'{name} failed')

    def post(self, path):
        self.note(f'generator {path}')

    def verifier_post(self, path):
        self.note(f'verifier {path}')

    def cancel_all(self):
        self.note('flink cancel')
        self.jobs = 0

    def live_jobs(self):
        return [object()] * self.jobs

    def clear_topics(self):
        self.note('kafka clear')

    def restore_seed(self):
        self.note('database seed')

    def ready(self):
        self.note('ready')
        self.checkpoint_seen_at_marker_removal = sorted(
            p.name for p in self.directory.iterdir())
        return True


class Verifier:

    def __init__(self, world):
        self.post = world.verifier_post


def build(tmp_path, **options):
    world = World(tmp_path, **options)
    world.reset = Reset(world,
                        world,
                        world,
                        world,
                        Verifier(world),
                        tmp_path,
                        world.ready,
                        sleep=world.time.sleep,
                        clock=world.time.clock)
    return world


def test_the_steps_happen_in_order_and_the_marker_covers_the_cleaning(tmp_path):
    world = build(tmp_path)

    assert world.reset.start(background=False)

    assert world.calls == [
        ('generator /pause', False),
        ('flink cancel', True),
        ('kafka clear', True),
        ('database seed', True),
        ('verifier /reset', True),
        ('generator /reset', True),
        ('ready', False),
    ]
    assert world.phases == [
        PHASES[0], PHASES[1], PHASES[2], PHASES[3], PHASES[4], PHASES[5],
        PHASES[6]
    ]
    status = world.reset.snapshot()
    assert not status['running'] and status['error'] is None


def test_the_checkpoints_are_gone_when_the_marker_is_removed(tmp_path):
    world = build(tmp_path)

    world.reset.start(background=False)

    assert world.checkpoint_seen_at_marker_removal == []
    assert not (tmp_path / MARKER).exists()


def test_a_failure_still_removes_the_marker_and_reports_the_error(tmp_path):
    world = build(tmp_path, fail_at='kafka clear')

    world.reset.start(background=False)

    status = world.reset.snapshot()
    assert not (tmp_path / MARKER).exists()
    assert 'kafka clear failed' in str(status['error'])
    assert not status['running']
    assert ('database seed', True) not in world.calls
    assert (tmp_path / 'job-1').exists()


def test_a_new_reset_can_start_after_a_failed_one(tmp_path):
    world = build(tmp_path, fail_at='generator /pause')
    world.reset.start(background=False)
    world.fail_at = None

    assert world.reset.start(background=False)
    assert world.reset.snapshot()['error'] is None


def test_a_second_reset_is_refused_while_one_runs(tmp_path):
    world = build(tmp_path)
    release = threading.Event()
    entered = threading.Event()
    original = world.post

    def slow(path):
        entered.set()
        release.wait(5)
        original(path)

    world.post = slow
    assert world.reset.start()
    entered.wait(5)
    try:
        assert world.reset.snapshot()['running']
        assert not world.reset.start()
    finally:
        release.set()
    for _ in range(100):
        if not world.reset.snapshot()['running']:
            break
        threading.Event().wait(0.05)
    assert not world.reset.snapshot()['running']


def test_a_job_that_never_stops_times_out_and_frees_the_marker(tmp_path):
    world = build(tmp_path, jobs_to_stop=1)
    world.cancel_all = lambda: world.calls.append(('flink cancel', True))

    world.reset.start(background=False)

    status = world.reset.snapshot()
    assert 'cancellation of the job' in str(status['error'])
    assert not (tmp_path / MARKER).exists()
    assert status['duration_seconds'] >= WAIT_SECONDS


def test_the_duration_is_measured(tmp_path):
    world = build(tmp_path)
    original = world.restore_seed

    def slow():
        world.time.sleep(12.5)
        original()

    world.restore_seed = slow
    world.reset.start(background=False)

    assert world.reset.snapshot()['duration_seconds'] == 12.5
