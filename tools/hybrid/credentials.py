"""Local credential references. The desktop Secret Service is loaded only on explicit opt-in."""
import getpass
import json
import os
from pathlib import Path
import re
import sys
import warnings


def reference(path=Path(__file__).resolve().parents[2] / "config/hybrid.json"):
    cfg = json.loads(path.read_text())
    if (set(cfg) != {"environment", "keyring_profile"} or cfg["environment"] != "TICKSTREAM_API_KEY"
            or not re.fullmatch(r"[a-z0-9_-]{1,64}", cfg["keyring_profile"])):
        raise ValueError("invalid hybrid credential reference")
    return cfg["environment"], cfg["keyring_profile"]


def backend():
    import gi
    gi.require_version("Secret", "1")
    from gi.repository import Secret
    schema = Secret.Schema.new("xyz.tick_stream.CppSmoke", Secret.SchemaFlags.NONE,
                               {"profile": Secret.SchemaAttributeType.STRING})
    return Secret, schema


def store():
    if not sys.stdin.isatty():
        return False
    _, profile = reference()
    service, schema = backend()
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        value = getpass.getpass("New Tickstream key (hidden, after revocation): ")
    if not value or not value.isascii() or not value.isprintable() or any(c.isspace() for c in value):
        return False
    return service.password_store_sync(schema, {"profile": profile}, service.COLLECTION_DEFAULT,
                                       "Tickstream C++ SI L1", value, None)


def load(keyring):
    if not keyring:
        return os.environ.get("TICKSTREAM_API_KEY")
    _, profile = reference()
    service, schema = backend()
    return service.password_lookup_sync(schema, {"profile": profile}, None)
