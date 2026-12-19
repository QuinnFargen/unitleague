import time

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import HTTPException

import auth

KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)


class _Key:
    key = KEY.public_key()


def _token(**overrides):
    claims = {"sub": "g-123", "iss": "https://accounts.google.com", "aud": "web-client",
              "exp": int(time.time()) + 60, **overrides}
    return jwt.encode(claims, KEY, algorithm="RS256")


@pytest.fixture(autouse=True)
def _google(monkeypatch):
    monkeypatch.setenv("GOOGLE_CLIENT_ID", "web-client")
    monkeypatch.setattr(auth._google_jwks_client, "get_signing_key_from_jwt", lambda _t: _Key)


def test_valid_token():
    assert auth.verify_google_id_token(_token())["sub"] == "g-123"
    assert auth.verify_google_id_token(_token(iss="accounts.google.com"))["sub"] == "g-123"


@pytest.mark.parametrize("bad", [{"aud": "other-client"}, {"iss": "https://evil.example"}, {"exp": int(time.time()) - 60}])
def test_rejected_token(bad):
    with pytest.raises(HTTPException) as e:
        auth.verify_google_id_token(_token(**bad))
    assert e.value.status_code == 401


def test_ios_client_accepted(monkeypatch):
    monkeypatch.setenv("GOOGLE_IOS_CLIENT_ID", "ios-client")
    assert auth.verify_google_id_token(_token(aud="ios-client"))["sub"] == "g-123"


def test_not_configured(monkeypatch):
    monkeypatch.delenv("GOOGLE_CLIENT_ID")
    with pytest.raises(HTTPException) as e:
        auth.verify_google_id_token(_token())
    assert e.value.status_code == 503
