"""Check the exact files published for offline use and fail closed on changed inputs."""

import hashlib
import shutil
from zipfile import ZipFile

import pytest

from scripts import package_release as release


def test_release_packages_are_self_contained_and_repeatable(scratch):
    report = release.MEDIA / "retail-sales.html"
    first, second = scratch / "first", scratch / "second"
    release.build(first, report=report)
    release.build(second, report=report)
    names = {"retail-dashboard.zip", "retail-walkthrough.zip", *release.SINGLES}
    assert {f.name for f in first.iterdir()} == names | {"SHA256SUMS"}
    sums = (first / "SHA256SUMS").read_text("ascii").splitlines()
    assert len(sums) == len(names)
    assert (second / "SHA256SUMS").read_text("ascii").splitlines() == sums
    assert {line.split("  ")[1] for line in sums} == names
    for line in sums:
        digest, name = line.split("  ")
        assert hashlib.sha256((first / name).read_bytes()).hexdigest() == digest
    with ZipFile(first / "retail-dashboard.zip") as dashboard:
        assert dashboard.namelist() == ["LICENSE", "retail-sales.html"]
        assert dashboard.read("retail-sales.html") == report.read_bytes()
    with ZipFile(first / "retail-walkthrough.zip") as tutorial:
        assert set(tutorial.namelist()) == {*release.TUTORIAL, "SHA256SUMS"}
        for name in release.SINGLES:
            assert tutorial.read(name) == (first / name).read_bytes()
    with pytest.raises(FileExistsError):
        release.build(first, report=report)


@pytest.mark.parametrize("issue", ["missing", "changed", "mismatched report", "license"])
def test_release_refuses_incomplete_or_unverified_content(scratch, issue):
    media = scratch / "tutorial"
    shutil.copytree(release.MEDIA, media)
    report = scratch / "retail-sales.html"
    shutil.copyfile(media / "retail-sales.html", report)
    if issue == "missing":
        (media / "retail-walkthrough.vtt").unlink()
    elif issue == "changed":
        (media / "retail-walkthrough.mp4").write_bytes(b"damaged")
    elif issue == "license":
        (media / "LICENSE").write_text("different")
        (media / "SHA256SUMS").write_bytes(release.checksums(media, release.TUTORIAL))
    else:
        report.write_text("different")
    output = scratch / "assets"
    with pytest.raises(ValueError):
        release.build(output, media=media, report=report)
    assert not output.exists()
