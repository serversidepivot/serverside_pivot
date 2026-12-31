"""The release job that publishes does nothing else.

The steps that build, install and test hold no right to publish and no secret. A separate job downloads the
files that they built and publishes them, and the published packages are verified without that right.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

WORKFLOWS = Path(__file__).resolve().parents[2] / ".github" / "workflows"
EVERY_WORKFLOW = sorted(path.name for path in WORKFLOWS.glob("*.yml"))
AT_A_COMMIT = re.compile(r"^[\w.-]+/[\w.-]+@[0-9a-f]{40} # v\d+\.\d+\.\d+$")


def text_of(name):
    return (WORKFLOWS / name).read_text(encoding="utf-8")


def workflow(name):
    return yaml.safe_load(text_of(name))


@pytest.fixture(scope="module")
def release():
    return workflow("release.yml")["jobs"]


def commands(job):
    return "\n".join(str(step.get("run", "")) for step in job["steps"])


def actions(job):
    return [step["uses"].split("@")[0] for step in job["steps"] if "uses" in step]


def test_the_job_that_publishes_only_downloads_the_built_files_and_publishes_them(release):
    publish = release["publish"]

    assert [step.get("name") for step in publish["steps"]] == [
        "Download the files to publish", "Require npm publish credentials before publishing", "Publish to PyPI",
        "Publish to npm"]
    assert actions(publish) == ["actions/download-artifact", "pypa/gh-action-pypi-publish"]
    for word in ("install", "npm ci", "python", "pytest", "npx", "curl", "git "):
        assert word not in commands(publish), word


def test_the_published_files_are_those_that_every_check_passed(release):
    validate, publish = release["validate"], release["publish"]
    uploaded = next(step["with"] for step in validate["steps"] if step.get("name") == "Upload the files to publish")
    downloaded, to_pypi, to_npm = publish["steps"][0]["with"], publish["steps"][2]["with"], publish["steps"][3]["run"]

    assert set(publish["needs"]) == {"validate", "operator-evidence"}
    assert [step["name"] for step in validate["steps"][-3:]] == [
        "Stage the files to publish", "Upload the files to publish", "Upload the release notes"
    ], "the files are uploaded after the last check"
    assert uploaded["name"] == downloaded["name"] and uploaded["if-no-files-found"] == "error"
    assert to_pypi["packages-dir"] == f"{downloaded['path']}/pypi/"
    assert f"npm publish {downloaded['path']}/npm/*.tgz --access public" in to_npm


def test_only_the_job_that_publishes_holds_the_right_to_publish_and_the_token(release):
    document = workflow("release.yml")
    assert document["permissions"] == {}, "each job names the rights that it needs"
    assert {name: job["permissions"] for name, job in release.items()} == {
        "validate": {"contents": "read"},
        "operator-evidence": {"contents": "read"},
        "publish": {"id-token": "write"},
        "verify-published": {"contents": "read"},
        "release-notes": {"contents": "write"},
    }

    jobs = text_of("release.yml").split("\njobs:\n")[1]
    by_job = dict(zip(release, re.split(r"(?m)^  [\w-]+:\n", jobs)[1:], strict=True))
    assert [name for name, text in by_job.items() if "secrets." in text] == ["publish"]
    assert [name for name, text in by_job.items() if "github.token" in text] == ["release-notes"]


def test_the_steps_that_build_install_and_test_run_in_no_environment(release):
    """The environment is that of the publishing job, and of the checks that read its variables."""
    assert {name for name, job in release.items() if "environment" in job} == {"publish", "operator-evidence"}
    assert release["publish"]["environment"] == "pypi-release"

    evidence = release["operator-evidence"]
    assert actions(evidence) == ["actions/checkout", "actions/setup-python", "actions/upload-artifact"]
    assert "install" not in commands(evidence)
    for name in ("validate", "verify-published", "release-notes"):
        assert "vars." not in str(release[name]), name


def test_the_published_packages_are_verified_without_a_right_or_a_secret(release):
    verify = release["verify-published"]
    assert verify["needs"] == "publish" and verify["permissions"] == {"contents": "read"}
    assert "verify_published_release.py" in commands(verify)
    assert release["release-notes"]["needs"] == "verify-published"


def test_the_release_keeps_its_trigger(release):
    """PyPI trusts this file, on a tag, in the ``pypi-release`` environment."""
    document = workflow("release.yml")
    assert document.get("on", document.get(True)) == {"push": {"tags": ["v*.*.*"]}}
    assert (WORKFLOWS / "release.yml").is_file()


@pytest.mark.parametrize("name", EVERY_WORKFLOW)
def test_every_action_is_pinned_to_a_commit(name):
    used = re.findall(r"uses: (.+)", text_of(name))
    assert used and [action for action in used if not AT_A_COMMIT.match(action.strip())] == []


@pytest.mark.parametrize("name", EVERY_WORKFLOW)
def test_every_workflow_names_its_permissions(name):
    document = workflow(name)
    assert "permissions" in document
    granted = [document["permissions"], *(job.get("permissions", {}) for job in document["jobs"].values())]
    writes = sorted({right for rights in granted for right, level in rights.items() if level == "write"})
    assert writes == (["contents", "id-token"] if name == "release.yml" else [])
