"""A throw-away certificate for the fake Telegram and SMTP servers."""

import subprocess
from pathlib import Path


def make_certificate(folder: Path) -> tuple[Path, Path]:
    """Create a self-signed certificate for the names the fakes answer to.

    Args:
        folder: Folder that receives the certificate and its key.

    Returns:
        Paths of the certificate and the private key.
    """
    certificate, key = folder / "fake.pem", folder / "fake.key"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:api.telegram.org,DNS:localhost,IP:127.0.0.1",
            "-keyout",
            str(key),
            "-out",
            str(certificate),
        ],
        check=True,
        capture_output=True,
    )
    return certificate, key
