"""Local release fixtures and external service responses for interrupted uploads."""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from zipfile import ZipFile

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from tests.toolkit.promotion import LINKED_EXAMPLES, digest, record

PROJECT = {"name": "demo", "version": "1.0.0"}
COMMIT = "a" * 40
RUN = "101"
WHEEL = "demo-1.0.0-py3-none-any.whl"
SOURCE = "demo-1.0.0.tar.gz"
REPOSITORY = "owner/demo"
IMAGE = "assets/banner.png"


def prepare(root: Path) -> dict:
    root.mkdir()
    for name in (WHEEL, SOURCE):
        (root / name).write_bytes(name.encode())
    return record(root, PROJECT, COMMIT, RUN, build=True)


def pinned_readme(root: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    """Make `root` the checkout of the files a README links; return that README."""
    # A commit hook exports GIT_DIR and GIT_INDEX_FILE, which would aim git
    # at the developer's repository instead of `root`.
    for name in list(os.environ):
        if name.startswith("GIT_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_SYSTEM", os.devnull)
    monkeypatch.chdir(root)

    def git(*args: str) -> str:
        identity = ["-c", "user.name=test", "-c", "user.email=test@example.invalid"]
        return subprocess.check_output(["git", *identity, *args], text=True)

    for path in (*LINKED_EXAMPLES, IMAGE):
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text(path)
    git("init", "--quiet")
    git("add", "--force", ".")
    git("commit", "--quiet", "--message", "pin")
    commit = git("rev-parse", "HEAD").strip()
    examples = "".join(
        f"[example](https://github.com/{REPOSITORY}/blob/{commit}/{path})\n"
        for path in LINKED_EXAMPLES
    )
    image = f"https://raw.githubusercontent.com/{REPOSITORY}/{commit}/{IMAGE}"
    return f"![banner]({image})\n{examples}"


def backup(root: Path) -> Path:
    archive = root.with_suffix(".zip")
    with ZipFile(archive, "w") as zipped:
        for path in root.iterdir():
            zipped.write(path, path.name)
    return archive


def inventory(*names: str) -> dict:
    return {
        "info": {"version": PROJECT["version"]},
        "urls": [
            {
                "filename": name,
                "digests": {"sha256": digest(name.encode())},
                "yanked": False,
            }
            for name in names
        ],
    }


class PartialRelease:
    """A matching tag and release without the checksum asset."""

    def __init__(self, commit: str = COMMIT):
        self.commit = commit
        self.uploads: list[bytes] = []

    def query(self, path: str, *, absent: bool = False) -> dict:
        match path:
            case "git/ref/tags/v1.0.0":
                return {"object": {"type": "commit", "sha": self.commit}}
            case "releases/tags/v1.0.0":
                return {
                    "tag_name": "v1.0.0",
                    "draft": False,
                    "prerelease": False,
                    "assets": [
                        {"name": "SHA256SUMS", "digest": "sha256:" + digest(data)}
                        for data in self.uploads
                    ],
                }
            case _:
                raise AssertionError(path)

    def execute(self, command: list[str], *, check: bool) -> None:
        assert check and command == ["gh", "release", "upload", "v1.0.0", "SHA256SUMS"]
        self.uploads.append(Path(command[-1]).read_bytes())


@asynccontextmanager
async def api_response(status: int, body: bytes) -> AsyncIterator[str]:
    async def respond(request: web.Request) -> web.Response:
        return web.Response(body=body, status=status, content_type="application/json")

    app = web.Application()
    app.router.add_get("/", respond)
    async with TestServer(app) as server:
        yield str(server.make_url("/"))


def qualify_sample(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    absent = root / "absent.py"
    absent.write_text(
        "import pytest\npytest.skip('unavailable', allow_module_level=True)\n"
    )
    sample = root / "sample.py"
    sample.write_text(
        "import pytest\n"
        "def test_pass(): assert True\n"
        "def test_absent(): pytest.skip('unavailable')\n"
    )
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "tests.toolkit.evidence",
            "-o",
            "addopts=",
            str(sample),
            str(absent),
            *args,
        ],
        text=True,
        capture_output=True,
        check=False,
    )
