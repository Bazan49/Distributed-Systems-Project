"""The web assets build: the checksum lookup and a download that resumes."""

from __future__ import annotations

import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import ClassVar

import pytest

from tools.build_web_assets import checksum, download

# The beginning of Tailwind v3.4.17's sha256sums.txt, as published.
SUMS = """\
69b1378b8133192d7d2feb12a116fa12d035594f58db3eff215879e4ad8cf39b  ./tailwindcss-linux-arm64
704e7d91afba6e1f630889afd0d7db36b4634e628512cc141d504a5beae28860  ./tailwindcss-linux-armv7
7d24f7fa191d2193b78cd5f5a42a6093e14409521908529f42d80b11fde1f1d4  ./tailwindcss-linux-x64
a1d0c7985759accca0bf12e51ac1dcbf0f6cf2fffb62e6e0f62d091c477a10a3  ./tailwindcss-macos-arm64
"""


def test_the_name_is_found_despite_the_leading_dot_slash() -> None:
    assert checksum(SUMS, "tailwindcss-linux-x64") == (
        "7d24f7fa191d2193b78cd5f5a42a6093e14409521908529f42d80b11fde1f1d4"
    )


def test_a_longer_name_is_not_mistaken_for_a_shorter_one() -> None:
    assert checksum(SUMS, "tailwindcss-linux-arm64").startswith("69b1378b")


def test_binary_mode_and_windows_line_ends_are_understood() -> None:
    sums = "ABCDEF  *tailwindcss-windows-x64.exe\r\n"
    assert checksum(sums, "tailwindcss-windows-x64.exe") == "abcdef"


def test_a_missing_name_stops_the_build() -> None:
    with pytest.raises(SystemExit, match="tailwindcss-linux-x64"):
        checksum("1234  ./otro-archivo\n", "tailwindcss-linux-x64")


# ---- a download that drops halfway resumes where it stopped ----

PAYLOAD = bytes(range(256)) * 4096  # 1 MiB


class Flaky(BaseHTTPRequestHandler):
    """Cuts the first answer halfway; honours ``Range`` afterwards."""

    calls: ClassVar[list[str | None]] = []

    def do_GET(self) -> None:
        asked = self.headers.get("Range")
        Flaky.calls.append(asked)
        start = int(asked.split("=")[1].rstrip("-")) if asked else 0
        body = PAYLOAD[start:]
        self.send_response(206 if asked else 200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if len(Flaky.calls) == 1:
            self.wfile.write(body[: len(body) // 3])  # then drop the connection
            self.wfile.flush()
            self.connection.close()
            return
        self.wfile.write(body)

    def log_message(self, *args: object) -> None:  # quiet
        pass


@pytest.fixture
def flaky_url() -> Iterator[str]:
    Flaky.calls = []
    server = HTTPServer(("127.0.0.1", 0), Flaky)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_port}/tailwindcss"
    server.shutdown()


def test_a_dropped_download_resumes_and_ends_complete(
    flaky_url: str, tmp_path: Path
) -> None:
    target = tmp_path / "tailwindcss.part"
    download(flaky_url, target)
    assert target.read_bytes() == PAYLOAD
    assert Flaky.calls[0] is None  # first try: the whole file
    assert Flaky.calls[1] is not None and Flaky.calls[1].startswith("bytes=")
