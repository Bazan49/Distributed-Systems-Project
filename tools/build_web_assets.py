"""Build the web interface's stylesheet and fonts, so the pages work offline.

The pages do not load anything from the internet: Tailwind's classes and the
fonts are served by the device's own web server. This script makes them:

* ``source/adapters/web/static/letstalk.css``: only the Tailwind classes the
  pages use (Tailwind's standalone compiler, no Node.js), the design tokens of
  ``source/adapters/web/tailwind.config.js``, and the ``@font-face`` rules;
* ``source/adapters/web/static/fonts/``: the fonts (Latin subsets) and only
  the icons the pages use, from Google Fonts.

Run it again after changing a page's classes or icons. It needs internet
ONLY while it runs; the results are files of the project::

    python -m tools.build_web_assets

The compiler is downloaded once into ``.cache/web/`` and checked against the
SHA-256 published with it.
"""

from __future__ import annotations

import hashlib
import http.client
import platform
import re
import stat
import subprocess
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WEB = ROOT / "source" / "adapters" / "web"
STATIC = WEB / "static"
FONTS = STATIC / "fonts"
CACHE = ROOT / ".cache" / "web"

TAILWIND_VERSION = "3.4.17"
RELEASES = "https://github.com/tailwindlabs/tailwindcss/releases/download"

# Google Fonts answers with woff2 only to a browser it recognises.
BROWSER = "Mozilla/5.0 (X11; Linux x86_64; rv:128.0) Gecko/20100101 Firefox/128.0"
TEXT_FONTS = (
    "https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@500;600;700"
    "&family=IBM+Plex+Sans:wght@400;500;600&family=IBM+Plex+Mono:wght@400;500"
    "&display=swap"
)
SUBSETS = ("latin", "latin-ext")  # Spanish and other Latin languages
ICONS_FONT = (
    "https://fonts.googleapis.com/css2?family=Material+Symbols+Outlined:"
    "opsz,wght,FILL,GRAD@24,400,0,0&display=block&icon_names="
)
# Icon names written as text in the pages, and the ones their scripts set.
ICON_IN_HTML = re.compile(r"material-symbols-outlined[^>]*>([a-z_]+)<")
ICON_IN_SCRIPT = re.compile(r"(?:icon\(|icon: |textContent = dark \? )'([a-z_]+)'")
ICONS_ALSO = ("light_mode", "dark_mode")  # set by letstalk.js

BASE_CSS = """@tailwind base;
@tailwind components;
@tailwind utilities;

/* A component, not a utility: utilities such as .hidden come after it and
   win, so a hidden icon stays hidden. */
@layer components {
  .material-symbols-outlined {
    font-family: 'Material Symbols Outlined';
    font-weight: normal;
    font-style: normal;
    font-size: 24px;
    letter-spacing: normal;
    text-transform: none;
    word-wrap: normal;
    direction: ltr;
    font-feature-settings: 'liga';
    -webkit-font-feature-settings: 'liga';
    -webkit-font-smoothing: antialiased;
    display: inline-block;
    width: 1em;
    height: 1em;
    line-height: 1 !important;
    box-sizing: content-box;
    overflow: hidden;
    white-space: nowrap;
    vertical-align: middle;
  }
}
"""


def fetch(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": BROWSER})  # noqa: S310
    with urllib.request.urlopen(request, timeout=60) as response:  # noqa: S310
        data: bytes = response.read()
        return data


def compiler() -> Path:
    """Tailwind's standalone compiler for this machine, downloaded once."""
    system = {"Linux": "linux", "Darwin": "macos", "Windows": "windows"}[
        platform.system()
    ]
    arch = {"x86_64": "x64", "amd64": "x64", "arm64": "arm64", "aarch64": "arm64"}[
        platform.machine().lower()
    ]
    name = f"tailwindcss-{system}-{arch}" + (".exe" if system == "windows" else "")
    binary = CACHE / f"{TAILWIND_VERSION}-{name}"
    if binary.exists():
        return binary
    base = f"{RELEASES}/v{TAILWIND_VERSION}"
    expected = checksum(fetch(f"{base}/sha256sums.txt").decode(), name)
    CACHE.mkdir(parents=True, exist_ok=True)
    partial = binary.with_name(binary.name + ".part")
    download(f"{base}/{name}", partial)
    digest = hashlib.sha256(partial.read_bytes()).hexdigest()
    if digest != expected:
        partial.unlink()
        raise SystemExit(f"{name}: la SHA-256 no coincide; no se usa. Vuelve a probar.")
    partial.replace(binary)
    binary.chmod(binary.stat().st_mode | stat.S_IEXEC)
    print(f"compilador: {name} {TAILWIND_VERSION} (SHA-256 comprobado)")
    return binary


def download(url: str, target: Path, attempts: int = 5) -> None:
    """Download ``url`` into ``target`` in chunks, resuming if the connection drops.

    What was already received stays in ``target``: the next attempt asks only
    for the rest (an HTTP ``Range`` request). Large files over a flaky
    connection get there in the end instead of starting over each time.
    """
    for attempt in range(1, attempts + 1):
        done = target.stat().st_size if target.exists() else 0
        headers = {"User-Agent": BROWSER}
        if done:
            headers["Range"] = f"bytes={done}-"
        request = urllib.request.Request(url, headers=headers)  # noqa: S310
        try:
            with urllib.request.urlopen(request, timeout=60) as response:  # noqa: S310
                if done and response.status != 206:  # the server ignored Range
                    done = 0
                total = done + int(response.headers.get("Content-Length", 0))
                with target.open("ab" if done else "wb") as out:
                    while chunk := response.read(1 << 20):
                        out.write(chunk)
                        done += len(chunk)
                        if total:
                            print(f"\r  descargando: {done * 100 // total} %", end="")
                # A dropped connection does not raise while reading in chunks:
                # the data just stops. Less than announced means it was cut.
                if total and done < total:
                    raise http.client.IncompleteRead(b"", total - done)
            print()
            return
        except (OSError, http.client.HTTPException) as exc:
            print(f"\n  la descarga se cortó ({type(exc).__name__}); intento {attempt}")
    raise SystemExit("No se pudo descargar el compilador: revisa la conexión.")


def checksum(sums: str, name: str) -> str:
    """The SHA-256 of ``name`` in a ``sha256sums.txt``.

    Each line is ``<hash>  <path>``; the path may start with ``./`` (Tailwind's
    does) or ``*`` (binary mode), so only the file name is compared.
    """
    for line in sums.splitlines():
        parts = line.split()
        if len(parts) >= 2 and Path(parts[-1].lstrip("*")).name == name:
            return parts[0].lower()
    listed = [Path(line.split()[-1]).name for line in sums.splitlines() if line.strip()]
    raise SystemExit(
        f"No hay suma SHA-256 para {name} en sha256sums.txt (hay: {', '.join(listed)})"
    )


def used_icons() -> list[str]:
    names = set(ICONS_ALSO)
    for page in STATIC.glob("*.html"):
        text = page.read_text(encoding="utf-8")
        names.update(ICON_IN_HTML.findall(text))
        names.update(ICON_IN_SCRIPT.findall(text))
    return sorted(names)


def font_faces(css: str, keep: tuple[str, ...] | None) -> list[str]:
    """Download the fonts of a Google Fonts stylesheet; return local ``@font-face``.

    ``keep`` limits it to some subsets (each block is preceded by a
    ``/* subset */`` comment); ``None`` keeps every block.
    """
    faces = []
    for subset, block in re.findall(
        r"/\* ([\w-]+) \*/\s*(@font-face \{.*?\})", css, re.S
    ):
        if keep is not None and subset not in keep:
            continue
        family = re.search(r"font-family: '([^']+)'", block)
        weight = re.search(r"font-weight: (\d+)", block)
        url = re.search(r"url\((https://[^)]+)\)", block)
        if not (family and weight and url):
            continue
        slug = family.group(1).lower().replace(" ", "-")
        file = f"{slug}-{weight.group(1)}-{subset}.woff2"
        (FONTS / file).write_bytes(fetch(url.group(1)))
        faces.append(block.replace(url.group(1), f"/static/fonts/{file}"))
    return faces


def icon_faces(css: str) -> list[str]:
    """The icons' ``@font-face`` (a single block, without a subset comment)."""
    block = re.search(r"@font-face \{.*?\}", css, re.S)
    url = re.search(r"url\((https://[^)]+)\)", block.group(0)) if block else None
    if not (block and url):
        raise SystemExit("Google Fonts did not return the icons' font")
    file = "material-symbols-outlined.woff2"
    (FONTS / file).write_bytes(fetch(url.group(1)))
    return [block.group(0).replace(url.group(1), f"/static/fonts/{file}")]


def main() -> None:
    binary = compiler()
    FONTS.mkdir(parents=True, exist_ok=True)
    for old in FONTS.glob("*.woff2"):
        old.unlink()
    faces = font_faces(fetch(TEXT_FONTS).decode(), SUBSETS)
    icons = used_icons()
    faces += icon_faces(fetch(ICONS_FONT + ",".join(icons)).decode())
    print(f"fuentes: {len(faces)} archivos; iconos: {', '.join(icons)}")

    CACHE.mkdir(parents=True, exist_ok=True)
    source = CACHE / "input.css"
    source.write_text(BASE_CSS + "\n" + "\n".join(faces) + "\n", encoding="utf-8")
    subprocess.run(  # noqa: S603 - fixed arguments, verified binary
        [
            str(binary),
            "--config",
            str(WEB / "tailwind.config.js"),
            "--input",
            str(source),
            "--output",
            str(STATIC / "letstalk.css"),
            "--minify",
        ],
        cwd=WEB,
        check=True,
    )
    size = (STATIC / "letstalk.css").stat().st_size
    fonts = sum(f.stat().st_size for f in FONTS.glob("*.woff2"))
    print(f"letstalk.css: {size // 1024} KB; fuentes: {fonts // 1024} KB")


if __name__ == "__main__":
    main()
