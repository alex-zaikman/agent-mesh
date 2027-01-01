"""Promote one immutable distribution pair using only the standard library."""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import tomllib
from collections.abc import Callable
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from zipfile import ZipFile

DIST = Path("dist")
MANIFEST = "manifest.json"
ENV = os.environ


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def require(ok: bool, message: str) -> None:
    if not ok:
        raise ValueError(message)


def artifact_names(project: dict) -> tuple[str, str]:
    stem = project["name"].replace("-", "_") + "-" + project["version"]
    return stem + "-py3-none-any.whl", stem + ".tar.gz"


def record(
    directory: Path, project: dict, commit: str, run: str, *, build: bool = False
) -> dict:
    require(
        bool(re.fullmatch("[0-9a-f]{40}", commit)) and run.isdecimal(), "Invalid origin"
    )
    version = project["version"]
    names = artifact_names(project)
    expected = set(names) if build else {*names, MANIFEST}
    require(
        {p.name for p in directory.iterdir()} == expected,
        "Unexpected distribution inventory",
    )
    require(
        all(p.is_file() and not p.is_symlink() for p in directory.iterdir()),
        "Expected regular files",
    )
    files = {name: digest((directory / name).read_bytes()) for name in names}
    result = {"commit": commit, "run": run, "version": version, "files": files}
    manifest = directory / MANIFEST
    if build:
        manifest.write_text(json.dumps(result))
    else:
        require(json.loads(manifest.read_bytes()) == result, "Invalid manifest")
    return result


def identity(candidate: dict, artifact: str) -> str:
    require(artifact.isdecimal(), "Missing original artifact ID")
    return digest(
        json.dumps(dict(candidate, artifact=artifact), sort_keys=True).encode()
    )


def verify_approval(approval: str, original: str) -> None:
    require(
        approval == original and bool(original), "Missing or mismatched approval record"
    )


def restore(archive: Path, directory: Path) -> None:
    with ZipFile(archive) as source:
        names = source.namelist()
        require(
            len(set(names)) == len(names) == 3
            and all(
                Path(name).name == name and name not in {".", "..", ""}
                for name in names
            ),
            "Invalid backup",
        )
        directory.mkdir()
        source.extractall(directory)


def missing(expected: dict[str, str], observed: list[tuple[str, str]]) -> list[str]:
    require(
        len(dict(observed)) == len(observed)
        and all(
            expected.get(name) == value and name in expected for name, value in observed
        ),
        "Conflicting release inventory",
    )
    return sorted(expected.keys() - dict(observed).keys())


def uploads(
    candidate: dict, response: dict | None, started: str, approval: str
) -> list[str]:
    if response is None:
        require(not started, "Prior upload reported but release missing")
        return sorted(candidate["files"])
    require(
        response["info"]["version"] == candidate["version"] and bool(response["urls"]),
        "Ambiguous release",
    )
    observed = [
        (item["filename"], item["digests"]["sha256"])
        for item in response["urls"]
        if not item["yanked"]
    ]
    require(len(observed) == len(response["urls"]), "Yanked release")
    require(
        bool(approval) and started == approval,
        "No independent evidence of prior upload",
    )
    return missing(candidate["files"], observed)


def read(url: str, token: str = "", *, absent: bool = False) -> dict | None:
    headers = {"Authorization": "Bearer " + token} if token else {}
    try:
        with urlopen(Request(url, headers=headers), timeout=30) as response:
            require(
                response.status == 200 and response.url == url,
                "Unexpected API response",
            )
            payload = json.load(response)
            require(isinstance(payload, dict), "Unexpected API response")
            return payload
    except HTTPError as exc:
        if (
            absent
            and exc.code == 404
            and exc.url == url
            and json.load(exc).get("message") == "Not Found"
        ):
            return None
        raise


def github(path: str, *, absent: bool = False) -> dict | None:
    return read(
        f"https://api.github.com/repos/{ENV['GITHUB_REPOSITORY']}/{path}",
        ENV["GH_TOKEN"],
        absent=absent,
    )


def check_run(
    commit: str, run: str, query: Callable[..., dict | None] = github
) -> None:
    origin = query(f"actions/runs/{run}")
    require(
        origin is not None
        and origin["head_sha"] == commit
        and origin["head_branch"] == "main"
        and origin["path"] == ".github/workflows/release.yml"
        and origin["event"] == "workflow_dispatch",
        "Wrong candidate run",
    )
    ci = query(
        f"actions/workflows/ci.yml/runs?branch=main&event=push&head_sha={commit}&per_page=1"
    )
    require(
        ci is not None
        and bool(ci["workflow_runs"])
        and ci["workflow_runs"][0]["head_sha"] == commit
        and ci["workflow_runs"][0]["conclusion"] == "success",
        "Missing successful main CI",
    )


def tag_exists(
    tag: str, commit: str, query: Callable[..., dict | None] = github
) -> bool:
    ref = query(f"git/ref/tags/{tag}", absent=True)
    if ref is None:
        return False
    require(
        ref["object"]["type"] == "commit" and ref["object"]["sha"] == commit,
        "Wrong tag target",
    )
    return True


def inventory(project: dict) -> dict | None:
    return read(
        f"https://pypi.org/pypi/{project['name']}/{project['version']}/json",
        absent=True,
    )


def verify_inventory(
    candidate: dict,
    approval: str,
    fetch: Callable[[], dict | None],
    pause: Callable[[int], None] = time.sleep,
) -> None:
    """Allow a minute for cached absence or a matching partial upload to clear."""
    for attempt in range(7):
        if attempt:
            pause(10)
        remote = fetch()
        if remote is not None and not uploads(candidate, remote, approval, approval):
            return
    raise ValueError("Incomplete public inventory")


def github_release(
    candidate: dict,
    tag: str,
    query: Callable[..., dict | None] = github,
    execute: Callable = subprocess.run,
) -> None:
    commit = candidate["commit"]
    checksum = Path("SHA256SUMS")
    checksum.write_text(
        "".join(
            f"{value}  {name}\n" for name, value in sorted(candidate["files"].items())
        )
    )
    assets = {checksum.name: "sha256:" + digest(checksum.read_bytes())}
    if not tag_exists(tag, commit, query):
        execute(
            [
                "gh",
                "api",
                "repos/{owner}/{repo}/git/refs",
                "-f",
                f"ref=refs/tags/{tag}",
                "-f",
                f"sha={commit}",
            ],
            check=True,
        )
    require(tag_exists(tag, commit, query), "Missing tag")
    path = f"releases/tags/{tag}"
    release = query(path, absent=True)
    if release is None:
        execute(
            [
                "gh",
                "release",
                "create",
                tag,
                "--verify-tag",
                "--title",
                tag,
                "--notes",
                f"Release {tag} at {commit}",
            ],
            check=True,
        )
        release = query(path)
    require(
        release is not None
        and release["tag_name"] == tag
        and not release["draft"]
        and not release["prerelease"],
        "Unexpected release",
    )
    if missing(assets, [(a["name"], a["digest"]) for a in release["assets"]]):
        execute(["gh", "release", "upload", tag, str(checksum)], check=True)
    final = query(path)
    require(
        final is not None
        and not missing(assets, [(a["name"], a["digest"]) for a in final["assets"]])
        and tag_exists(tag, commit, query),
        "Incomplete GitHub release",
    )


def public_install(project: dict) -> None:
    with tempfile.TemporaryDirectory() as root:
        subprocess.run(
            ["uv", "venv", "--seed", "--python", project["requires-python"], "venv"],
            cwd=root,
            check=True,
        )
        constraints = Path(root) / "constraints.txt"
        constraints.write_text(f"{project['name']}=={project['version']}\n")
        env = dict(
            ENV,
            PIP_CONSTRAINT=str(constraints),
            PATH=f"{root}/venv/bin:" + ENV["PATH"],
            PIP_NO_CACHE_DIR="1",
            HOME=root,
        )
        for args in [
            ["python", "-m", "pip", "install", project["name"]],
            ["python", "-m", "pip", "show", project["name"]],
            ["tachles", "setup"],
            ["tachles", "demo"],
        ]:
            output = subprocess.check_output(args, cwd=root, env=env, text=True)
            sys.stdout.write(output)
            if "show" in args:
                require(
                    f"Version: {project['version']}" in output.splitlines(),
                    "Wrong public version",
                )
            if "demo" in args:
                require("HELLO" in output, "Missing reply")


LINKED_EXAMPLES = (
    "src/tachles/spawner/demo.py",
    "examples/request_reply.py",
    "examples/team.py",
)


def check_links(readme: str, repository: str) -> None:
    """Only publish immutable examples and images already present in main history."""
    blob = re.escape(f"https://github.com/{repository}/blob/")
    raw = re.escape(f"https://raw.githubusercontent.com/{repository}/")
    links = re.findall(raw + r"([0-9a-f]{40})/([^\s\")]+)", readme)
    for path in LINKED_EXAMPLES:
        link = re.search(blob + r"([0-9a-f]{40})/" + re.escape(path) + r"\)", readme)
        if not link:
            raise ValueError(f"Missing immutable link to {path}")
        links.append((link[1], path))
    for commit, path in links:
        subprocess.run(
            ["git", "merge-base", "--is-ancestor", commit, "HEAD"], check=True
        )
        require(
            subprocess.check_output(["git", "show", f"{commit}:{path}"])
            == Path(path).read_bytes(),
            f"Stale link to {path}",
        )


def main(action: str) -> None:
    project = tomllib.loads(Path("pyproject.toml").read_text())["project"]
    commit, run = ENV["COMMIT"], ENV["ORIGINAL_RUN"]
    require(
        subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        == commit,
        "Wrong checkout",
    )
    tag = "v" + project["version"]
    if action == "preflight":
        check_links(Path("README.md").read_text(), ENV["GITHUB_REPOSITORY"])
        check_run(commit, run)
        require(
            not tag_exists(tag, commit) and inventory(project) is None,
            "Existing version, resume instead",
        )
        return
    if action == "restore":
        restore(Path("backup.zip"), DIST)
    candidate = record(DIST, project, commit, run, build=action == "seal")
    if action == "seal":
        return
    approval = identity(candidate, ENV["ORIGINAL_ID"])
    if action == "summary":
        with Path(ENV["GITHUB_STEP_SUMMARY"]).open("a") as out:
            out.write(
                f"Original artifact {ENV['ORIGINAL_ID']}\n\n```json\n{json.dumps(candidate, indent=2)}\n```\n\nApproval `{approval}`\n"
            )
        with Path(ENV["GITHUB_OUTPUT"]).open("a") as out:
            out.write(f"approval={approval}\n")
        return
    verify_approval(approval, ENV["APPROVAL"])
    if action in {"check", "restore"}:
        return
    check_run(commit, run)
    if action == "resume":
        return
    exists = tag_exists(tag, commit)
    if action == "publish":
        require(
            ENV["AUTHORIZED"] == approval
            and ENV["GITHUB_REF"] == "refs/heads/main"
            and ENV["GITHUB_ACTIONS"] == "true"
            and ENV["GITHUB_JOB"] == "publish",
            "Not approved",
        )
        paths = uploads(candidate, inventory(project), ENV["STARTED"], approval)
        require(not paths or not exists, "Premature tag")
        if paths:
            subprocess.run(
                [
                    "uv",
                    "publish",
                    "--trusted-publishing",
                    "always",
                    *(str(DIST / name) for name in paths),
                ],
                check=True,
            )
        return
    verify_inventory(candidate, approval, lambda: inventory(project))
    if action == "verify":
        public_install(project)
    elif action == "github":
        github_release(candidate, tag)
    else:
        raise ValueError(action)


if __name__ == "__main__":
    main(sys.argv[1])
