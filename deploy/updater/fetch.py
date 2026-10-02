#!/usr/bin/env python3
"""Download URL to PATH and refuse it unless its SHA-256 is EXPECTED.

Used by the updater image's build, which has no curl: fetch.py URL EXPECTED PATH.
"""
import hashlib
import sys
import urllib.request


def main(url, expected, path):
    with urllib.request.urlopen(url, timeout=120) as reply:
        body = reply.read()
    actual = hashlib.sha256(body).hexdigest()
    if actual != expected:
        raise SystemExit(f"{url}: sha256 {actual}, expected {expected}")
    with open(path, "wb") as out:
        out.write(body)


if __name__ == "__main__":
    if len(sys.argv) != 4:
        raise SystemExit(__doc__)
    main(*sys.argv[1:])
