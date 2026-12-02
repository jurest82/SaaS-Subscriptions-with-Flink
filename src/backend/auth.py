import base64
import hashlib
import hmac
import secrets
import time

SESSION_SECONDS = 12 * 3600


def new_secret():
    return secrets.token_hex(32)


def check_credentials(user, password, expected_user, expected_password):
    user_ok = hmac.compare_digest(
        str(user).encode(),
        str(expected_user).encode())
    password_ok = hmac.compare_digest(
        str(password).encode(),
        str(expected_password).encode())
    return user_ok and password_ok


def _mac(payload, secret):
    return hmac.new(secret.encode(), payload.encode(),
                    hashlib.sha256).hexdigest()


def sign(user, secret, now=None):
    expires = int((time.time() if now is None else now) + SESSION_SECONDS)
    payload = base64.urlsafe_b64encode(f'{user}|{expires}'.encode()).decode()
    return f'{payload}.{_mac(payload, secret)}'


def verify(token, secret, now=None):
    try:
        payload, mac = token.rsplit('.', 1)
        if not hmac.compare_digest(mac, _mac(payload, secret)):
            return None
        user, expires = base64.urlsafe_b64decode(payload).decode().rsplit(
            '|', 1)
        if int(expires) < (time.time() if now is None else now):
            return None
        return user
    except (ValueError, AttributeError, UnicodeDecodeError):
        return None
