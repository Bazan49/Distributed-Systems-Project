"""Where a process listens: a host name or IPv4 address and a TCP port.

An endpoint is signed inside a user's directory record and read from the
cluster configuration. Both the constructor and ``parse`` accept only ONE
text form per endpoint (lowercase host, no leading zeros, nothing around it)
and reject anything else instead of rewriting it.

* Host: a DNS name (labels of lowercase letters, digits and inner dashes,
  separated by dots) or a dotted IPv4 address.
* Port: an integer from 1 to 65535.
"""

from __future__ import annotations

import ipaddress
import re
from dataclasses import dataclass

from source.domain.canonical import is_int

MAX_HOST_LENGTH = 253
MAX_PORT = 65_535
MAX_ENDPOINT_LENGTH = MAX_HOST_LENGTH + 1 + len(str(MAX_PORT))

_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_NUMERIC_LABEL = re.compile(r"[0-9]+")
_PORT_TEXT = re.compile(r"[1-9][0-9]{0,4}")


def _is_valid_host(host: object) -> bool:
    if not isinstance(host, str) or not 1 <= len(host) <= MAX_HOST_LENGTH:
        return False
    labels = host.split(".")
    if not all(_LABEL.fullmatch(label) for label in labels):
        return False
    if all(_NUMERIC_LABEL.fullmatch(label) for label in labels):
        # Only digits and dots: it must be a canonical IPv4 address, so
        # "999.1.1.1" or "010.0.0.1" are not taken for host names.
        try:
            return str(ipaddress.IPv4Address(host)) == host
        except ValueError:
            return False
    return True


@dataclass(frozen=True, order=True)
class Endpoint:
    """A TCP endpoint, e.g. ``node-3:7000`` or ``127.0.0.1:7101``."""

    host: str
    port: int

    def __post_init__(self) -> None:
        if not _is_valid_host(self.host):
            raise ValueError(
                "host must be a lowercase DNS name or a dotted IPv4 address"
            )
        if not is_int(self.port) or not 1 <= self.port <= MAX_PORT:
            raise ValueError(f"port must be an integer from 1 to {MAX_PORT}")

    @classmethod
    def parse(cls, text: object) -> Endpoint:
        """Read ``host:port``. Only the canonical form is accepted.

        Raises:
            ValueError: the text is not exactly ``str()`` of a valid endpoint.
        """
        if not isinstance(text, str) or len(text) > MAX_ENDPOINT_LENGTH:
            raise ValueError("an endpoint is a 'host:port' string")
        host, separator, port = text.rpartition(":")
        if not separator or not _PORT_TEXT.fullmatch(port):
            raise ValueError("an endpoint is a 'host:port' string")
        return cls(host, int(port))

    def __str__(self) -> str:
        return f"{self.host}:{self.port}"
