#!/usr/bin/env python3
"""Fetch the pinned official Linux amd64 release and verify its SHA-256."""
import argparse
import hashlib
import io
from pathlib import Path
import tarfile
import urllib.request

VERSION = "2.11.10"
SHA256 = "e99ddaf76e0de2cce90e22d6cbe78d52f003e5e97d45b934d287af2f867c864e"
URL = f"https://github.com/nats-io/nats-server/releases/download/v{VERSION}/nats-server-v{VERSION}-linux-amd64.tar.gz"
SOURCE_URL = f"https://github.com/nats-io/nats-server/archive/refs/tags/v{VERSION}.tar.gz"
SOURCE_SHA256 = "66eea97ada71acff86f52f3e56c53f5e04867e556f863a60e0a7108d9836c3e7"
BINARY_SHA256 = "60138396dbd173a2f1661132ea6aa3c06aaa937f332eb55a32e6e35107ee26d3"


def fetch_sha256(url, limit=64 * 1024 * 1024):
    with urllib.request.urlopen(url, timeout=120) as response:
        data = response.read(limit + 1)
    if len(data) > limit:
        raise ValueError(f"download exceeds {limit} bytes: {url}")
    return hashlib.sha256(data).hexdigest()


def verify_release_and_source():
    """Re-check both pinned remote artifacts independently of a successful JetStream API."""
    release = fetch_sha256(URL)
    if release != SHA256:
        raise ValueError("NATS release checksum mismatch")
    source = fetch_sha256(SOURCE_URL)
    if source != SOURCE_SHA256:
        raise ValueError("NATS source archive checksum mismatch")
    return {"release_url": URL, "release_sha256": release,
            "source_url": SOURCE_URL, "source_sha256": source}



def install(destination):
    destination = Path(destination)
    if destination.exists():
        raise ValueError("destination already exists; refusing overwrite")
    with urllib.request.urlopen(URL, timeout=60) as response:
        data = response.read(32 * 1024 * 1024 + 1)
    if hashlib.sha256(data).hexdigest() != SHA256:
        raise ValueError("NATS release checksum mismatch")
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        member = archive.getmember(f"nats-server-v{VERSION}-linux-amd64/nats-server")
        if not member.isfile() or member.size > 32 * 1024 * 1024:
            raise ValueError("unexpected NATS binary archive entry")
        binary = archive.extractfile(member).read()
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("xb") as output:
        output.write(binary)
    destination.chmod(0o755)
    return destination


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("/tmp/rovqet-nats-server-2.11.10"))
    print(install(parser.parse_args().output))
