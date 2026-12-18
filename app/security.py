"""Password and session primitives; no application secrets committed to source."""
import base64
import hashlib
import hmac
import secrets
from datetime import datetime, timedelta, timezone

ITERATIONS = 600_000


def timestamp(value=None):
    return (value or datetime.now(timezone.utc)).isoformat(timespec="microseconds")


def hash_password(password):
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, ITERATIONS)
    return f"pbkdf2_sha256${ITERATIONS}${base64.b64encode(salt).decode()}${base64.b64encode(digest).decode()}"


def verify_password(password, encoded):
    try:
        algorithm, count, salt, expected = encoded.split("$")
        if algorithm != "pbkdf2_sha256":
            return False
        digest = hashlib.pbkdf2_hmac("sha256", password.encode(), base64.b64decode(salt), int(count))
        return hmac.compare_digest(digest, base64.b64decode(expected))
    except (ValueError, TypeError):
        return False


def token_hash(token):
    return hashlib.sha256(token.encode()).hexdigest()


def new_session(hours):
    return {
        "token": secrets.token_urlsafe(32),
        "csrf": secrets.token_urlsafe(24),
        "expires_at": timestamp(datetime.now(timezone.utc) + timedelta(hours=hours)),
    }
