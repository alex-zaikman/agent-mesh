"""Publication can resume only from verified original bytes and evidence."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from tests.toolkit.promotion import (
    LINKED_EXAMPLES,
    check_links,
    check_run,
    github_release,
    identity,
    read,
    record,
    restore,
    uploads,
    verify_approval,
    verify_inventory,
)
from tests.toolkit.rehearsal import (
    COMMIT,
    IMAGE,
    PROJECT,
    REPOSITORY,
    RUN,
    SOURCE,
    WHEEL,
    PartialRelease,
    api_response,
    backup,
    inventory,
    pinned_readme,
    prepare,
    qualify_sample,
)


class TestPromotion:
    @pytest.mark.parametrize(
        ("response", "started", "expected"),
        [
            (None, "", [WHEEL, SOURCE]),
            (inventory(WHEEL), "approved", [SOURCE]),
            (inventory(SOURCE), "approved", [WHEEL]),
            (inventory(WHEEL, SOURCE), "approved", []),
        ],
    )
    def test_lost_acknowledgment_never_repeats_a_matching_upload(
        self, tmp_path: Path, response: dict | None, started: str, expected: list[str]
    ) -> None:
        assert (
            uploads(prepare(tmp_path / "pair"), response, started, "approved")
            == expected
        )

    @pytest.mark.parametrize(
        ("response", "started", "message"),
        [
            (None, "approved", "Prior upload"),
            (inventory(), "approved", "Ambiguous"),
            (inventory(WHEEL), "", "independent evidence"),
            (inventory(SOURCE), "another run", "independent evidence"),
            (inventory("other.whl"), "approved", "Conflicting"),
            (inventory(WHEEL, WHEEL), "approved", "Conflicting"),
        ],
    )
    def test_unverified_public_state_blocks_upload(
        self, tmp_path: Path, response: dict | None, started: str, message: str
    ) -> None:
        with pytest.raises(ValueError, match=message):
            uploads(prepare(tmp_path / "pair"), response, started, "approved")

    def test_public_digest_conflict_stops_recovery(self, tmp_path: Path) -> None:
        state = inventory(SOURCE)
        state["urls"][0]["digests"]["sha256"] = "0" * 64
        with pytest.raises(ValueError, match="Conflicting"):
            uploads(prepare(tmp_path / "pair"), state, "approved", "approved")

    @pytest.mark.parametrize(
        "pending", [[], [None], [None, inventory(WHEEL)], [inventory(SOURCE)]]
    )
    def test_public_verification_waits_only_for_missing_files(
        self, tmp_path: Path, pending: list[dict | None]
    ) -> None:
        responses = iter([*pending, inventory(WHEEL, SOURCE)])
        waits = []
        verify_inventory(
            prepare(tmp_path / "pair"), "approved", responses.__next__, waits.append
        )
        assert (list(responses), waits) == ([], [10] * len(pending))

    @pytest.mark.parametrize("pending", [None, inventory(WHEEL)])
    def test_persistent_missing_files_stop_verification(
        self, tmp_path: Path, pending: dict | None
    ) -> None:
        waits = []
        with pytest.raises(ValueError, match="Incomplete public inventory"):
            verify_inventory(
                prepare(tmp_path / "pair"), "approved", lambda: pending, waits.append
            )
        assert waits == [10] * 6

    @pytest.mark.parametrize(
        ("response", "message"),
        [(inventory("other.whl"), "Conflicting"), (inventory(), "Ambiguous")],
    )
    def test_public_verification_stops_immediately_on_conflict(
        self, tmp_path: Path, response: dict, message: str
    ) -> None:
        responses = iter([response, inventory(WHEEL, SOURCE)])
        with pytest.raises(ValueError, match=message):
            verify_inventory(
                prepare(tmp_path / "pair"), "approved", responses.__next__, pytest.fail
            )

    def test_expired_artifact_recovers_from_matching_backup(
        self, tmp_path: Path
    ) -> None:
        pair = tmp_path / "pair"
        retained = identity(prepare(pair), "42")
        restored = tmp_path / "restored"
        restore(backup(pair), restored)
        assert identity(record(restored, PROJECT, COMMIT, RUN), "42") == retained

    @pytest.mark.parametrize("original", ["", "different digest"])
    def test_missing_or_changed_evidence_blocks_promotion(
        self, tmp_path: Path, original: str
    ) -> None:
        with pytest.raises(ValueError, match="approval"):
            verify_approval(identity(prepare(tmp_path / "pair"), "42"), original)

    def test_backup_with_an_internally_consistent_replacement_is_rejected(
        self, tmp_path: Path
    ) -> None:
        pair = tmp_path / "pair"
        approved = identity(prepare(pair), "42")
        (pair / "manifest.json").unlink()
        (pair / WHEEL).write_bytes(b"replacement")
        record(pair, PROJECT, COMMIT, RUN, build=True)
        restored = tmp_path / "restored"
        restore(backup(pair), restored)
        with pytest.raises(ValueError, match="approval"):
            verify_approval(
                identity(record(restored, PROJECT, COMMIT, RUN), "42"), approved
            )

    @pytest.mark.parametrize(
        ("filename", "error"), [(WHEEL, "manifest"), ("extra.whl", "inventory")]
    )
    def test_changed_or_added_file_is_rejected(
        self, tmp_path: Path, filename: str, error: str
    ) -> None:
        pair = tmp_path / "pair"
        prepare(pair)
        (pair / filename).write_bytes(b"replacement")
        with pytest.raises(ValueError, match=error):
            record(pair, PROJECT, COMMIT, RUN)

    @pytest.mark.parametrize(
        ("project", "sha", "run", "error"),
        [
            (dict(PROJECT, version="1.0.1"), COMMIT, RUN, "inventory"),
            (PROJECT, "b" * 40, RUN, "manifest"),
            (PROJECT, COMMIT, "102", "manifest"),
        ],
    )
    def test_record_cannot_follow_a_different_candidate(
        self, tmp_path: Path, project: dict, sha: str, run: str, error: str
    ) -> None:
        pair = tmp_path / "pair"
        prepare(pair)
        with pytest.raises(ValueError, match=error):
            record(pair, project, sha, run)

    @pytest.mark.parametrize("status", ["failure", "cancelled", None])
    def test_unsuccessful_ci_blocks_preparation(self, status: str | None) -> None:
        def query(path: str) -> dict:
            if path == f"actions/runs/{RUN}":
                return {
                    "head_sha": COMMIT,
                    "head_branch": "main",
                    "path": ".github/workflows/release.yml",
                    "event": "workflow_dispatch",
                }
            assert (
                path
                == f"actions/workflows/ci.yml/runs?branch=main&event=push&head_sha={COMMIT}&per_page=1"
            )
            return {"workflow_runs": [{"head_sha": COMMIT, "conclusion": status}]}

        with pytest.raises(ValueError, match="successful main CI"):
            check_run(COMMIT, RUN, query)

    def test_partial_github_release_finishes_once(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        peer = PartialRelease()
        candidate = prepare(tmp_path / "pair")
        for _ in range(2):
            github_release(candidate, "v1.0.0", peer.query, peer.execute)
        assert peer.uploads == [
            "".join(
                f"{candidate['files'][name]}  {name}\n" for name in (WHEEL, SOURCE)
            ).encode()
        ]

    def test_conflicting_tag_stops_release(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        peer = PartialRelease("b" * 40)
        with pytest.raises(ValueError, match="Wrong tag"):
            github_release(
                prepare(tmp_path / "pair"), "v1.0.0", peer.query, peer.execute
            )

    async def test_only_explicit_absence_allows_a_new_release(self) -> None:
        async with api_response(404, b'{"message":"Not Found"}') as url:
            assert await asyncio.to_thread(read, url, absent=True) is None

    async def test_ambiguous_success_cannot_authorize_a_new_release(self) -> None:
        async with api_response(200, b"null") as url:
            with pytest.raises(ValueError, match="Unexpected API response"):
                await asyncio.to_thread(read, url, absent=True)

    @pytest.mark.parametrize("options", [(), ("-k", "test_pass"), ("--collect-only",)])
    def test_incomplete_qualification_fails(
        self, tmp_path: Path, options: tuple[str, ...]
    ) -> None:
        result = qualify_sample(tmp_path, *options)
        assert result.returncode == 1
        assert "Missing qualification evidence:" in result.stderr
        assert "sample.py::test_absent" in result.stderr
        assert "absent.py" in result.stderr

    def test_readme_pinned_to_the_checkout_passes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        readme = pinned_readme(tmp_path)
        monkeypatch.chdir(tmp_path)

        check_links(readme, REPOSITORY)

    @pytest.mark.parametrize(
        "path", [LINKED_EXAMPLES[0], IMAGE], ids=["example", "image"]
    )
    def test_file_changed_after_its_pin_blocks_release(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, path: str
    ) -> None:
        readme = pinned_readme(tmp_path)
        (tmp_path / path).write_text("changed")
        monkeypatch.chdir(tmp_path)

        with pytest.raises(ValueError, match="Stale link"):
            check_links(readme, REPOSITORY)
