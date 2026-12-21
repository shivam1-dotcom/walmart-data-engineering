"""Package the checked offline tutorial and matching dashboard for a GitHub release."""

from __future__ import annotations

import argparse
import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile, ZipInfo

ROOT = Path(__file__).resolve().parents[1]
MEDIA = ROOT / "docs" / "walkthrough"
REPORT = ROOT / "data" / "generated" / "retail-sales.html"
SINGLES = (
    "retail-walkthrough.mp4",
    "retail-walkthrough.srt",
    "retail-walkthrough.vtt",
    "transcript.md",
)
TUTORIAL = (
    "index.html",
    "LICENSE",
    "README.md",
    "retail-2025-11.csv",
    "retail-sales.html",
    *SINGLES,
    "walkthrough-cover.jpg",
)


def checksums(directory: Path, names: tuple[str, ...]) -> bytes:
    """Hash only allowlisted files. Never treat a manifest entry as a path to read."""
    lines = []
    for name in names:
        path = directory / name
        if not path.is_file() or path.is_symlink() or not path.stat().st_size:
            raise ValueError(f"Expected a regular nonempty file for {name}")
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        lines.append(f"{digest}  {name}\n")
    return "".join(lines).encode("ascii")


def archive(directory: Path, target: Path, names: tuple[str, ...]) -> None:
    """Keep entry order, timestamps and permissions independent of checkout metadata."""
    with ZipFile(target, "x") as bundle:
        for name in names:
            info = ZipInfo(name)
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            info.compress_type = ZIP_STORED if name.endswith((".mp4", ".jpg")) else ZIP_DEFLATED
            bundle.writestr(info, (directory / name).read_bytes())
    with ZipFile(target) as bundle:
        if bundle.testzip() or bundle.namelist() != list(names):
            raise ValueError("Release archive validation failed")


def build(destination: Path, *, media: Path = MEDIA, report: Path = REPORT) -> None:
    """Promote a complete package only after the fixture and both archives pass."""
    if destination.exists():
        raise FileExistsError("Use a new release directory")
    manifest = media / "SHA256SUMS"
    if manifest.is_symlink() or checksums(media, TUTORIAL) != manifest.read_bytes():
        raise ValueError("Tutorial checksums differ from the reviewed manifest")
    if report.read_bytes().replace(b"\r\n", b"\n") != (media / "retail-sales.html").read_bytes():
        raise ValueError("The built dashboard differs from the one demonstrated in the tutorial")
    if (media / "LICENSE").read_bytes() != (ROOT / "LICENSE").read_bytes():
        raise ValueError("The bundled license differs from the repository license")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destination.parent) as temp:
        output = Path(temp) / "assets"
        output.mkdir()
        archive(media, output / "retail-dashboard.zip", ("LICENSE", "retail-sales.html"))
        archive(media, output / "retail-walkthrough.zip", (*TUTORIAL, "SHA256SUMS"))
        for name in SINGLES:
            (output / name).write_bytes((media / name).read_bytes())
        files = ("retail-dashboard.zip", "retail-walkthrough.zip", *SINGLES)
        (output / "SHA256SUMS").write_bytes(checksums(output, files))
        output.rename(destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path, help="New output directory for release files")
    build(parser.parse_args().destination)
