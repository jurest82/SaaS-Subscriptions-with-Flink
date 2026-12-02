from backend.auth import (SESSION_SECONDS, check_credentials, new_secret, sign,
                          verify)

SECRET = 'a-secret'


def test_a_valid_cookie_gives_back_the_user():
    token = sign('evaluator', SECRET, now=1000)
    assert verify(token, SECRET, now=1000 + SESSION_SECONDS - 1) == 'evaluator'


def test_an_expired_cookie_is_rejected():
    token = sign('evaluator', SECRET, now=1000)
    assert verify(token, SECRET, now=1000 + SESSION_SECONDS + 1) is None


def test_a_cookie_signed_with_another_secret_is_rejected():
    token = sign('evaluator', SECRET, now=1000)
    assert verify(token, 'another-secret', now=1001) is None


def test_a_tampered_cookie_is_rejected():
    payload, mac = sign('evaluator', SECRET, now=1000).split('.')
    forged = sign('admin', 'other', now=1000).split('.')[0]
    assert verify(f'{forged}.{mac}', SECRET, now=1001) is None
    assert verify(f'{payload}.{mac[:-1]}0', SECRET, now=1001) is None


def test_garbage_is_rejected_without_failing():
    for token in ('', 'nothing', 'a.b', 'a.b.c', '...', None):
        assert verify(token, SECRET, now=1) is None


def test_the_credentials_must_both_match():
    assert check_credentials('demo', 'demo', 'demo', 'demo')
    assert not check_credentials('demo', 'wrong', 'demo', 'demo')
    assert not check_credentials('other', 'demo', 'demo', 'demo')
    assert not check_credentials('', '', 'demo', 'demo')


def test_every_new_secret_is_different():
    assert new_secret() != new_secret()
