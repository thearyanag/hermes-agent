"""Seal private test logs and WER minidumps. No databases or environment dumps."""
import io
import json
import os
from pathlib import Path
import sys
from zipfile import ZipFile, ZIP_DEFLATED

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

oaep = padding.OAEP(mgf=padding.MGF1(hashes.SHA256()), algorithm=hashes.SHA256(), label=None)
header = b"HGW1"


def seal(root):
    pub = serialization.load_pem_public_key(Path(__file__).with_name("receiver.pub").read_bytes())
    key = AESGCM.generate_key(bit_length=256)
    nonce = os.urandom(12)
    private = root / "private"
    home = private / "sandbox/state"
    results = root / "results"
    results.mkdir(exist_ok=True)
    buf = io.BytesIO()
    dumps = []
    with ZipFile(buf, "w", compression=ZIP_DEFLATED, compresslevel=3) as z:
        logs = [private / "driver.stderr", private / "driver.stdout", home / "restart.log",
                home / "before-restart.log", home / "kernel.jsonl", home / "scan.jsonl"]
        for folder in [home, *home.glob("profiles/worker*")]:
            logs.extend(folder / "logs" / name for name in
                        ("gateway_faulthandler.log", "gateway.log", "agent.log", "errors.log", "stacks.txt"))
        for path in logs:
            if path.is_file():
                with path.open("rb") as f:
                    f.seek(max(0, path.stat().st_size-2097152))
                    z.writestr(path.relative_to(private).as_posix(), f.read())
        for dump in sorted((private / "dumps").glob("python.exe.*.dmp")):
            if not dump.stem.split(".")[-1].isdigit():
                continue
            z.write(dump, dump.name)
            dumps.append(dict(file=dump.name, bytes=dump.stat().st_size))
    data = header + pub.encrypt(key, oaep) + nonce + AESGCM(key).encrypt(nonce, buf.getvalue(), header)
    (results / "diagnostics.enc").write_bytes(data)
    (results / "bundle.json").write_text(json.dumps({"dumps": dumps, "encrypted_bytes": len(data)}))
    print(f"Sealed diagnostics with {len(dumps)} Python minidump(s)")


def unseal(artifact, keyfile, output):
    private = serialization.load_pem_private_key(keyfile.read_bytes(), password=None)
    data = artifact.read_bytes()
    assert data[:4] == header
    i = 4 + private.key_size // 8
    key = private.decrypt(data[4:i], oaep)
    raw = AESGCM(key).decrypt(data[i:i+12], data[i+12:], header)
    with os.fdopen(os.open(output, os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_BINARY", 0), 0o600), "wb") as f:
        f.write(raw)


if __name__ == "__main__":
    if sys.argv[1] == "unseal":
        unseal(*map(Path,sys.argv[2:]))
    elif sys.argv[1] == "seal":
        seal(Path(sys.argv[2]))
    else:
        raise ValueError("expected seal ROOT or unseal ARTIFACT KEY OUTPUT")
