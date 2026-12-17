"""Provision clean consumers outside the source tree."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tarfile
import tomllib
import zipfile
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from email.parser import BytesParser
from pathlib import Path
from tempfile import TemporaryDirectory

from tests.paths import REPO_ROOT
from tests.toolkit.binary import NATS_SERVER
from tests.toolkit.promotion import artifact_names

PROJECT = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text())["project"]


def sources() -> Iterator[Path]:
    return (
        path
        for path in (REPO_ROOT / "src/agentmesh").rglob("*")
        if path.suffix in {".py", ".typed"}
    )


def check_listing(metadata: bytes) -> None:
    """Check the project page PyPI will derive from each distribution."""
    page = BytesParser().parsebytes(metadata)
    assert page["Summary"] == PROJECT["description"]
    assert page["Keywords"].split(",") == PROJECT["keywords"]
    assert set(page.get_all("Classifier")) == set(PROJECT["classifiers"])
    assert page["Description-Content-Type"] == "text/markdown"
    assert (
        page.get_payload(decode=True).strip()
        == (REPO_ROOT / PROJECT["readme"]).read_bytes().strip()
    )


def artifacts(directory: Path) -> tuple[Path, Path]:
    """Check the exact archive set and all packaged sources before installation."""
    wheel, source = (directory / name for name in artifact_names(PROJECT))
    stem = source.name.removesuffix(".tar.gz")
    assert set(directory.iterdir()) == {wheel, source}
    for path in wheel, source:
        assert path.is_file() and not path.is_symlink()
    with zipfile.ZipFile(wheel) as package, tarfile.open(source) as archive:
        check_listing(package.read(f"{stem}.dist-info/METADATA"))
        check_listing(archive.extractfile(f"{stem}/PKG-INFO").read())
        for path in sources():
            name = path.relative_to(REPO_ROOT / "src")
            assert package.read(str(name)) == path.read_bytes()
            assert archive.extractfile(f"{stem}/src/{name}").read() == path.read_bytes()
        license = (REPO_ROOT / "LICENSE").read_bytes()
        assert package.read(f"{stem}.dist-info/licenses/LICENSE") == license
        assert archive.extractfile(f"{stem}/LICENSE").read() == license
    return wheel, source


def build_adapter(directory: Path) -> Path:
    subprocess.run(
        [
            "uv",
            "build",
            "--no-sources",
            "--wheel",
            "examples/acme",
            "--out-dir",
            directory,
        ],
        check=True,
    )
    (wheel,) = directory.glob("*.whl")
    return wheel


@contextmanager
def consumer(python: str) -> Iterator[Consumer]:
    # Keep shebangs and Unix socket paths short on macOS.
    with TemporaryDirectory(dir="/tmp") as root:
        yield Consumer(Path(root).resolve(), python)


@dataclass
class Consumer:
    root: Path
    python: str

    def __post_init__(self) -> None:
        assert not self.root.is_relative_to(REPO_ROOT)
        subprocess.run(
            ["uv", "venv", "--python", self.python, self.root / "env"],
            cwd=self.root,
            check=True,
        )

    @property
    def scripts(self) -> Path:
        return self.root / "env/bin"

    def install(self, *requirements: str) -> None:
        subprocess.run(
            [
                "uv",
                "pip",
                "install",
                "--strict",
                "--python",
                self.scripts / "python",
                *requirements,
            ],
            cwd=self.root,
            check=True,
        )

    def run(
        self, command: str, *args: str, status: int = 0, **variables: str
    ) -> subprocess.CompletedProcess[str]:
        result = subprocess.run(
            [self.scripts / command, *args],
            cwd=self.root,
            env={
                "HOME": str(self.root),
                "PATH": f"{self.scripts}:{os.defpath}",
                **variables,
            },
            check=False,
            capture_output=True,
            text=True,
            timeout=180,
        )
        assert result.returncode == status, result.stdout + result.stderr
        return result

    def probe(self, code: str, **variables: str) -> str:
        return self.run("python", "-I", "-c", code, **variables).stdout

    def verify(self, artifact: Path) -> None:
        raw = self.probe("""
import agentmesh, importlib.metadata as md, json, sys, sysconfig
dist=md.distribution('agent-mesh-kit')
sys.stdout.write(json.dumps(dict(
    module=agentmesh.__file__,prefix=sys.prefix,paths=sys.path,
    python=sys.version.split()[0],scripts=sysconfig.get_path("scripts"),
    version=dist.version,extras=dist.metadata.get_all('Provides-Extra'),
    requires=dist.metadata["Requires-Python"],license=dist.metadata["License-Expression"],
    urls=dist.metadata.get_all("Project-URL"),
    entry={ep.name:ep.value for ep in dist.entry_points},
    source=json.loads(dist.read_text('direct_url.json'))
)))
""")
        info = json.loads(raw)
        assert Path(info["module"]).resolve().is_relative_to(self.root / "env")
        assert Path(info["prefix"]) == self.root / "env"
        assert Path(info["scripts"]) == self.scripts
        assert all(
            not Path(item).resolve().is_relative_to(REPO_ROOT) for item in info["paths"]
        )
        assert info["python"] == self.python
        assert info["version"] == PROJECT["version"]
        assert info["requires"].replace(" ", "") == PROJECT["requires-python"]
        assert info["license"] == PROJECT["license"]
        assert set(info["urls"]) == {
            f"{key}, {value}" for key, value in PROJECT["urls"].items()
        }
        assert set(info["extras"]) == PROJECT["optional-dependencies"].keys()
        assert (
            info["entry"]
            == PROJECT["scripts"] | PROJECT["entry-points"]["agent_mesh.harnesses.v1"]
        )
        assert info["source"]["url"] == artifact.as_uri()
        module = Path(info["module"]).parent
        for path in sources():
            assert (
                module / path.relative_to(REPO_ROOT / "src/agentmesh")
            ).read_bytes() == path.read_bytes()
        for name in PROJECT["scripts"]:
            assert (
                (self.scripts / name).read_text().startswith(f"#!{self.scripts}/python")
            )

    def stage_tests(self) -> None:
        shutil.copytree(
            REPO_ROOT / "tests",
            self.root / "tests",
            ignore=shutil.ignore_patterns("__pycache__"),
        )
        self.stage_server()

    def stage_server(self) -> Path:
        binary = self.root / NATS_SERVER.relative_to(REPO_ROOT)
        binary.parent.mkdir(parents=True, exist_ok=True)
        return shutil.copy2(NATS_SERVER, binary)

    def scenarios(self, *nodes: str, mcp: bool = False) -> None:
        self.stage_tests()
        self.install("pytest", "pytest-asyncio")
        if mcp:
            self.watch_imports()
        self.run(
            "python",
            "-m",
            "tests.toolkit.evidence",
            "-q",
            "-o",
            "asyncio_mode=auto",
            *nodes,
        )

        if mcp:
            self.check_imports()

    @property
    def site(self) -> Path:
        return Path(
            self.probe(
                "import sysconfig,sys; sys.stdout.write(sysconfig.get_path('purelib'))"
            )
        )

    def startup(self, code: str) -> None:
        # Homebrew's own sitecustomize takes precedence over a virtualenv's.
        site = self.site
        (site / "qualification.py").write_text(code)
        (site / "qualification.pth").write_text("import qualification\n")
        self.probe("import sys; assert 'qualification' in sys.modules")

    def watch_imports(self) -> None:
        """Observe actual imports even in children whose launcher strips environment variables."""
        self.startup("""
import json
import sys
from pathlib import Path

evidence = Path(sys.prefix) / "origins.jsonl"

def record(event, args):
    if event == "exec" and args[0].co_filename.endswith("/agentmesh/__init__.py"):
        with evidence.open("a") as log:
            log.write(json.dumps([sys.executable,sys.argv[0],args[0].co_filename]) + "\\n")

sys.addaudithook(record)
""")

    def check_imports(self) -> None:
        origins = (self.root / "env/origins.jsonl").read_text().splitlines()
        executables = set()
        for line in origins:
            python, script, module = json.loads(line)
            assert Path(python).parent == self.scripts
            assert Path(module).resolve().is_relative_to(self.root / "env")
            executables.add(Path(script))
        assert self.scripts / "agent-mesh-mcp" in executables, executables

    def offline(self) -> None:
        """Deny nonlocal connections in consumer Python processes after provisioning."""
        self.startup("""
import sys

def local_only(event,args):
    if event == 'socket.connect' and isinstance(args[1],tuple):
        if args[1][0] not in ('127.0.0.1','::1'):
            raise PermissionError("offline")

sys.addaudithook(local_only)
""")
