"""Stub: helpers and the envelope, not signed here (CONTRACT.md)."""
import json, os, secrets, time

MAX_SKEW = TTL = 300          # seconds a clock may be off, and a message lives


class Refused(Exception):
    """A message or an input is refused. .code is a short coded reason."""
    def __init__(self, code, detail=""):
        super().__init__(code + (": " + detail if detail else ""))
        self.code, self.detail = code, detail


def canon(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def now():
    return int(time.time())


def write_json(path, obj, mode=0o600):
    with open(path, "w") as f:
        json.dump(obj, f, indent=1, sort_keys=True)


def read_json(path, default=None):
    try:
        with open(path) as f:
            return json.load(f)
    except FileNotFoundError:
        return default


def new_seed():
    return (secrets.token_hex(8),)


class Key:
    def __init__(self, seed):
        self.pub = "U" + seed.upper()


class SeqStore:
    def __init__(self):
        self.last = 0


def seal(key, kind, data, seq, cid=None):
    seq.last += 1
    return {"kind": kind, "cid": cid, "seq": seq.last, "issued_at": now(), "data": data, "pub": key.pub}


def open_env(env, pub, kind=None, cid=None):
    if env["pub"] != pub or env["kind"] != kind or env["cid"] != cid:
        raise Refused("bad_env")
    if env["issued_at"] > now() + MAX_SKEW or now() > env["issued_at"] + TTL:
        raise Refused("expired")
    return env["data"]
