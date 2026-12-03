from flink_job.expiry import Expiry


class Clock:

    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def test_a_cancelled_customer_is_not_due_before_the_delay():
    clock = Clock()
    expiry = Expiry(clock, delay=120)
    expiry.schedule(7, 'c-1')
    clock.now += 119
    assert not list(expiry.due(7))


def test_cancelled_customers_are_due_after_the_delay_in_order_and_once():
    clock = Clock()
    expiry = Expiry(clock, delay=120)
    expiry.schedule(7, 'c-1')
    clock.now += 10
    expiry.schedule(7, 'c-2')
    clock.now += 115
    assert list(expiry.due(7)) == ['c-1']
    clock.now += 10
    assert list(expiry.due(7)) == ['c-2']
    assert not list(expiry.due(7))


def test_each_bucket_keeps_its_own_customers():
    clock = Clock()
    expiry = Expiry(clock, delay=120)
    expiry.schedule(7, 'c-1')
    expiry.schedule(8, 'c-2')
    clock.now += 120
    assert list(expiry.due(8)) == ['c-2']
    assert list(expiry.due(7)) == ['c-1']
    assert not list(expiry.due(9))
