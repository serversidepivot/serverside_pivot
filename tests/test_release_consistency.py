"""Tests for single-source versioning, release workflow parity, and release notes."""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from scripts import sync_version
from scripts.ci import check_tag_version, extract_release_notes, verify_published_release


ROOT = Path(__file__).resolve().parent.parent


def _copy_version_tree(tmp_path: Path) -> Path:
    for rel_path, _ in sync_version.VERSION_TARGETS:
        src = ROOT / rel_path
        dst = tmp_path / rel_path
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
    shutil.copy2(ROOT / "VERSION", tmp_path / "VERSION")
    shutil.copy2(ROOT / "CHANGELOG.md", tmp_path / "CHANGELOG.md")
    return tmp_path


def test_repo_manifests_and_changelog_match_authoritative_version() -> None:
    version, issues = sync_version.sync_versions(ROOT, check=True, check_changelog=True)
    assert version == (ROOT / "VERSION").read_text(encoding="utf-8").strip()
    assert issues == []


def test_sync_version_sets_and_detects_drift(tmp_path: Path) -> None:
    repo = _copy_version_tree(tmp_path)
    (repo / "CHANGELOG.md").write_text(
        "# Changelog\n\n## [0.0.99] - 2026-11-13\n\n### Added\n- Test release.\n",
        encoding="utf-8",
    )

    version, issues = sync_version.sync_versions(repo, set_version="0.0.99")
    assert version == "0.0.99"
    assert issues == []

    _, check_issues = sync_version.sync_versions(repo, check=True, check_changelog=True)
    assert check_issues == []

    # Introduce drift in npm package.json only.
    pkg_json = repo / "serverside_pivot" / "package.json"
    data = json.loads(pkg_json.read_text(encoding="utf-8"))
    data["version"] = "0.0.98"
    pkg_json.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")

    _, drift_issues = sync_version.sync_versions(repo, check=True, check_changelog=True)
    assert drift_issues == ["version mismatch: serverside_pivot/package.json != 0.0.99"]


def test_check_tag_version_accepts_matching_tag_and_rejects_mismatch(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    repo = _copy_version_tree(tmp_path)
    version = sync_version.read_authoritative_version(repo)

    monkeypatch.setenv("GITHUB_REF_NAME", f"v{version}")
    with pytest.raises(SystemExit) as exc:
        check_tag_version.main(["--root", str(repo)])
    assert exc.value.code == 0

    monkeypatch.setenv("GITHUB_REF_NAME", "v9.9.9")
    with pytest.raises(SystemExit) as exc:
        check_tag_version.main(["--root", str(repo)])
    assert exc.value.code == 1


def test_extract_release_notes_reads_current_version_and_fails_on_missing(tmp_path: Path) -> None:
    out_file = tmp_path / "notes.md"
    rc = extract_release_notes.main(["--root", str(ROOT), "--output", str(out_file)])
    assert rc == 0
    content = out_file.read_text(encoding="utf-8")
    version = sync_version.read_authoritative_version(ROOT)
    assert content.startswith(f"## v{version}\n")
    assert len(content.splitlines()) >= 3

    assert extract_release_notes.main(["--root", str(ROOT), "--version", "9.9.9"]) == 1


def test_verify_published_release_wait_and_commit_check(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = {"pypi": 0, "npm": 0}

    def fake_fetch(url: str, timeout: float = 15.0):
        if url.startswith("https://pypi.org/"):
            calls["pypi"] += 1
            return {"info": {"version": "0.0.91"}}
        calls["npm"] += 1
        return {"version": "0.0.91", "gitHead": "abc123"}

    monkeypatch.setattr(verify_published_release, "_fetch_json", fake_fetch)
    pypi_data, npm_data = verify_published_release.wait_for_registry_versions(
        pypi_package="serverside-pivot",
        npm_package="serverside_pivot",
        version="0.0.91",
        timeout_seconds=5,
        poll_interval=0,
    )
    assert pypi_data["info"]["version"] == "0.0.91"
    assert npm_data["gitHead"] == "abc123"


def test_release_and_ci_workflows_enforce_dual_registry_publish_and_verification() -> None:
    release_text = (ROOT / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
    assert "skipping npm publish" not in release_text

    jobs = yaml.safe_load(release_text)["jobs"]
    step_names = {job: [step.get("name", "") for step in jobs[job]["steps"]] for job in jobs}

    assert "Extract and verify release notes" in step_names["validate"]
    publishing = step_names["publish"]
    assert (
        publishing.index("Require npm publish credentials before publishing")
        < publishing.index("Publish to PyPI")
        < publishing.index("Publish to npm")
    )
    assert "Verify published PyPI and npm artifacts in clean environments" in step_names["verify-published"]
    assert "Publish GitHub Release notes" in step_names["release-notes"]

    # Nothing is published before every check passed, and the release notes follow the verified packages.
    assert set(jobs["publish"]["needs"]) == {"validate", "operator-evidence"}
    assert jobs["verify-published"]["needs"] == "publish"
    assert jobs["release-notes"]["needs"] == "verify-published"

    ci_wf = yaml.safe_load((ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8"))
    ci_steps = ci_wf["jobs"]["python-tests"]["steps"]
    assert any(
        "scripts/sync_version.py --check" in step.get("run", "")
        for step in ci_steps
    )


def test_ci_and_release_run_the_same_complete_suite() -> None:
    commands = []
    for workflow, job in (("ci.yml", "python-tests"), ("release.yml", "validate")):
        jobs = yaml.safe_load((ROOT / ".github" / "workflows" / workflow).read_text(encoding="utf-8"))["jobs"]
        (step,) = [step for step in jobs[job]["steps"]
                   if step.get("name") == "Run complete Python and browser-capability suite"]
        commands.append(step["run"].splitlines())
    assert commands[0] == commands[1]
    several, one_by_one = commands[0]
    left_out = re.findall(r'--ignore-glob="\*/([^"]+)"', several)
    assert left_out and left_out == [pattern.removeprefix("tests/") for pattern in one_by_one.split()[4:]]


def test_ci_and_release_verify_the_public_api_of_the_built_packages_the_same_way() -> None:
    commands = []
    for workflow, job in (("ci.yml", "package-smoke"), ("release.yml", "validate")):
        jobs = yaml.safe_load((ROOT / ".github" / "workflows" / workflow).read_text(encoding="utf-8"))["jobs"]
        steps = jobs[job]["steps"]
        (index,) = [i for i, step in enumerate(steps) if "check_api_compatibility.py" in step.get("run", "")]
        if "publish" in jobs:  # the packages are published by a job that waits for this one
            assert job in jobs["publish"]["needs"]
        commands.append([line for line in steps[index]["run"].splitlines() if "check_api_compatibility.py" in line])
    assert commands[0] == commands[1]
    assert "--wheel" in commands[0][0] and "--npm-package" in commands[0][0]
