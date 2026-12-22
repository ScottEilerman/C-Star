import errno
import fcntl
import logging
import os
import re
import shutil
import stat
import subprocess
import threading
import time
import typing as t
from collections.abc import Callable, Generator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest import mock

import pytest

from cstar.base.exceptions import CstarError
from cstar.base.gitutils import _local_repo_damage
from cstar.io import retriever
from cstar.io.source_data import SourceData
from cstar.io.staged_data import StagedRepository
from cstar.roms.external_codebase import ROMSExternalCodeBase

if t.TYPE_CHECKING:
    from cstar.io.stager import CachedRemoteRepositoryStager as CRRS


@pytest.fixture
def mock_home_dir(tmp_path: Path) -> Generator[Callable[[], Path], None, None]:
    """Fixture that replaces the default home directory with a temporary
    home directory.
    """
    state_dir = tmp_path / "test-asset-cache"
    state_dir.mkdir(parents=True, exist_ok=True)

    with mock.patch(
        "cstar.execution.file_system.DirectoryManager.state_home",
        return_value=state_dir,
    ) as mock_state_home:
        yield mock_state_home


@pytest.fixture
def cache_home(tmp_path: Path) -> Generator[Path, None, None]:
    """Point the repository cache at an empty temporary directory."""
    cache_dir = tmp_path / "cache-home"
    with mock.patch(
        "cstar.execution.file_system.DirectoryManager.cache_home",
        return_value=cache_dir,
    ):
        yield cache_dir


@pytest.fixture
def held_cache_lock(
    remote_repo_uri: str, cache_home: Path
) -> Generator[t.IO[str], None, None]:
    """Hold the repository cache lock for `remote_repo_uri`, as another step would.

    Lock attempts are retried every 0.05 s at most while it is held, and the wait
    is logged at once.
    """
    cache_path = t.cast("CRRS", SourceData(remote_repo_uri).stager)._get_cache_path()
    cache_home.mkdir(parents=True)
    with (
        (cache_home / f"{cache_path.name}.lock").open("a") as holder,
        mock.patch("cstar.execution.file_system.LOCK_POLL_INTERVAL", 0.05),
        mock.patch("cstar.execution.file_system.LOCK_LOG_DELAY", 0.0),
    ):
        fcntl.flock(holder, fcntl.LOCK_EX)
        yield holder


def _git(repo: Path, *args: str) -> str:
    """Run git in `repo` as a test user, and return what it prints."""
    identity = ("user.name=test", "user.email=test@example.com", "commit.gpgsign=false")
    options = [arg for item in identity for arg in ("-c", item)]
    return subprocess.run(
        ["git", "-C", str(repo), *options, *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


@pytest.fixture
def upstream(tmp_path: Path) -> Path:
    """Return a git repository with one commit, on the branch `main`.

    Its name ends in `.git`, so its address is known to be a repository's without
    asking the remote.
    """
    repo = tmp_path / "upstream" / "c-star.git"
    repo.mkdir(parents=True)
    (repo / "README.md").write_text("upstream\n")
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "add", "README.md")
    _git(repo, "commit", "-q", "-m", "init")
    return repo


@pytest.fixture
def remote_repo_uri(upstream: Path) -> str:
    """Return a remote-style (`file://localhost/...`) URI to a local git repository.

    It classifies as a remote repository, so the cached stager runs real git
    commands against it without reaching the network.
    """
    return f"file://localhost{upstream.as_posix()}"


@pytest.fixture
def cached_clone(
    tmp_path: Path, upstream: Path, remote_repo_uri: str, cache_home: Path
) -> Generator[Path, None, None]:
    """Cache a clone of `upstream`, and return its path.

    The clone's first commit is tagged `v1`, and its second one is the head of
    `main`. The upstream has moved on to a third since. Clones are retried at once.
    """
    _git(upstream, "tag", "v1")
    _commit_readme(upstream, "second\n")
    source_data = SourceData(remote_repo_uri)
    source_data.stage(tmp_path / "earlier-step")
    _commit_readme(upstream, "third\n")
    with mock.patch("cstar.io.retriever.CLONE_RETRY_DELAY", 0):
        yield t.cast("CRRS", source_data.stager)._get_cache_path()


@pytest.fixture(params=["unset", "false", "true"])
def pull_rebase(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> str:
    """Set git's `pull.rebase` as users can in their own settings, and return it.

    With `false` a plain `git pull` merges a history that has diverged, and with `true`
    it rebases onto it. Either can commit, so git needs the name of a user.
    """
    settings = {"user.name": "test", "user.email": "test@example.com"}
    if request.param != "unset":
        settings["pull.rebase"] = request.param
    monkeypatch.setenv("GIT_CONFIG_COUNT", str(len(settings)))
    for i, (key, value) in enumerate(settings.items()):
        monkeypatch.setenv(f"GIT_CONFIG_KEY_{i}", key)
        monkeypatch.setenv(f"GIT_CONFIG_VALUE_{i}", value)
    return request.param


def _commit_readme(repo: Path, text: str) -> None:
    """Commit a new `README.md` to `repo`."""
    (repo / "README.md").write_text(text)
    _git(repo, "commit", "-q", "-a", "-m", text.strip())


def _go_offline(upstream: Path) -> None:
    """Move the upstream away, so that every git command that contacts it fails."""
    upstream.rename(upstream.with_name("out-of-reach"))


def _contents(root: Path) -> dict[str, bytes]:
    """Map each file under `root` to its content, less what a failed pull writes."""
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in root.rglob("*")
        if path.is_file() and path.name not in ("FETCH_HEAD", "ORIG_HEAD")
    }


def _directories(cache_home: Path) -> list[Path]:
    """List the directories in the cache, which holds lock files too."""
    return [path for path in cache_home.iterdir() if path.is_dir()]


@pytest.mark.usefixtures("mock_home_dir")
def test_cached_stager(tmp_path: Path, remote_repo_uri: str) -> None:
    """Verify that the cached stager retrieves and caches the remote repo.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to store repository clones
    remote_repo_uri : str
        URI of the repository to stage
    """
    source_data = SourceData(remote_repo_uri)
    stage_path = tmp_path / "my-roms"

    staged_data = source_data.stage(stage_path)
    stager: CRRS = t.cast("CRRS", source_data.stager)
    cached_data_path = stager._get_cache_path()

    files_1 = {x.resolve().as_posix() for x in staged_data.path.iterdir()}
    files_2 = {x.resolve().as_posix() for x in cached_data_path.iterdir()}

    # confirm the repository is retrieved.
    assert files_1
    assert files_2

    # confirm the cache and target files do not resolve and overlap
    assert not files_1.intersection(files_2)


@pytest.mark.usefixtures("mock_home_dir")
def test_cached_stager_reuse(tmp_path: Path, remote_repo_uri: str) -> None:
    """Verify that the cached stager performs a single clone and
    re-uses the cached copy on repeat requests for the repository.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to store repository clones
    remote_repo_uri : str
        URI of the repository to stage
    """
    source_data_1 = SourceData(remote_repo_uri)
    stage_path_1 = tmp_path / "my-roms-1"
    staged_data_1 = source_data_1.stage(stage_path_1)

    source_data_2 = SourceData(remote_repo_uri, identifier="main")
    stage_path_2 = tmp_path / "my-roms-2"

    fake_pull = mock.MagicMock()
    fake_clone = mock.MagicMock()
    fake_checkout = mock.MagicMock()

    with (
        mock.patch("cstar.io.retriever._pull", new=fake_pull) as mock_pull,
        mock.patch("cstar.io.retriever._clone", new=fake_clone) as mock_clone,
        mock.patch("cstar.io.retriever._checkout", new=fake_checkout) as mock_checkout,
    ):
        staged_data_2 = source_data_2.stage(stage_path_2)

    # confirm the remote is not cloned
    mock_clone.assert_not_called()

    # confirm the cached copy is updated
    mock_pull.assert_called_once()

    # confirm that checkout is called
    mock_checkout.assert_called_once()

    # confirm both targets contain files.
    files_1 = {x.resolve().as_posix() for x in staged_data_1.path.iterdir()}
    files_2 = {x.resolve().as_posix() for x in staged_data_2.path.iterdir()}

    assert files_1
    assert files_2

    # confirm the cache and target files do not resolve and overlap
    assert not files_1.intersection(files_2)


def test_cached_stager_refresh_failure(
    tmp_path: Path, remote_repo_uri: str, cache_home: Path, cached_clone: Path
) -> None:
    """Verify that a branch is cloned again if the cached clone cannot be refreshed.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    cached_clone : Path
        The cached clone, which the upstream has moved on from
    """
    with mock.patch(
        "cstar.io.retriever._pull", side_effect=RuntimeError("no pull")
    ) as mock_pull:
        staged = SourceData(remote_repo_uri, identifier="main").stage(tmp_path / "step")

    mock_pull.assert_called_once()
    assert (staged.path / "README.md").read_text() == "third\n"
    assert (cached_clone / "README.md").read_text() == "third\n"
    assert _directories(cache_home) == [cached_clone]


@pytest.mark.parametrize("target", ["v1", "commit", "short commit"])
def test_cached_stager_offline_uses_the_cached_clone(
    tmp_path: Path,
    upstream: Path,
    remote_repo_uri: str,
    cached_clone: Path,
    caplog: pytest.LogCaptureFixture,
    target: str,
) -> None:
    """Verify that a tag or a commit is staged from the cached clone without a network.

    One warning names the commit, which is also the one the staged copy reports for
    the run's record.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    upstream : Path
        The repository behind `remote_repo_uri`
    remote_repo_uri : str
        URI of the repository to stage
    cached_clone : Path
        The cached clone
    caplog : pytest.LogCaptureFixture
        Captures the warning
    target : str
        The tag to stage, or which form of the tagged commit's hash
    """
    commit = _git(upstream, "rev-parse", "v1")
    before = _contents(cached_clone)
    _go_offline(upstream)

    identifier = {"commit": commit, "short commit": commit[:12]}.get(target, target)
    staged = SourceData(remote_repo_uri, identifier=identifier).stage(tmp_path / "step")

    assert isinstance(staged, StagedRepository)
    assert (staged.path / "README.md").read_text() == "upstream\n"
    assert staged.checkout_hash == commit
    [warning] = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert f"using its commit {commit}" in warning.getMessage()
    assert "was not checked against the remote" in warning.getMessage()
    assert _contents(cached_clone) == before


def test_codebase_setup_offline_uses_the_cached_clone(
    tmp_path: Path, upstream: Path, remote_repo_uri: str, cached_clone: Path
) -> None:
    """Verify that a codebase is set up from the cached clone without a network, up to
    its compilation, which is mocked.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the codebase into
    upstream : Path
        The repository behind `remote_repo_uri`
    remote_repo_uri : str
        URI of the codebase
    cached_clone : Path
        The cached clone
    """
    commit = _git(upstream, "rev-parse", "v1")
    _go_offline(upstream)
    codebase = ROMSExternalCodeBase(source_repo=remote_repo_uri, checkout_target="v1")

    # a root left by an earlier step makes the codebase look for its state
    with (
        mock.patch.dict(os.environ, {codebase.root_env_var: str(tmp_path / "step")}),
        mock.patch.object(codebase, "_configure") as mock_configure,
    ):
        codebase.setup(tmp_path / "step")

    mock_configure.assert_called_once()
    assert codebase.working_copy is not None
    assert codebase.working_copy.checkout_hash == commit


@pytest.mark.parametrize("target", ["main", "v2", "0" * 40])
def test_cached_stager_offline_keeps_a_clone_it_cannot_use(
    tmp_path: Path,
    upstream: Path,
    remote_repo_uri: str,
    cache_home: Path,
    cached_clone: Path,
    target: str,
) -> None:
    """Verify that staging fails without a network, and leaves the cached clone alone,
    for a branch and for a tag or a commit that the clone does not hold.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    upstream : Path
        The repository behind `remote_repo_uri`
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    cached_clone : Path
        The cached clone
    target : str
        The branch, tag or commit to stage
    """
    before = _contents(cached_clone)
    _go_offline(upstream)

    with pytest.raises(
        CstarError,
        match=f"only a tag or commit that it holds, not '{target}'.*was not replaced",
    ):
        SourceData(remote_repo_uri, identifier=target).stage(tmp_path / "step")

    assert _contents(cached_clone) == before
    assert _directories(cache_home) == [cached_clone]
    assert not (tmp_path / "step").exists()


def _remove_head(clone: Path) -> None:
    (clone / ".git" / "HEAD").unlink()


def _leave_lock(clone: Path) -> None:
    (clone / ".git" / "index.lock").touch()


def _modify_file(clone: Path) -> None:
    (clone / "README.md").write_text("modified\n")


def _corrupt_tagged_file(clone: Path) -> None:
    """Change a byte of the `README.md` of `v1`, which `git pull` does not read."""
    [pack] = (clone / ".git" / "objects" / "pack").glob("*.pack")
    blob = _git(clone, "rev-parse", "v1:README.md")
    objects = _git(clone, "verify-pack", "-v", str(pack.with_suffix(".idx")))
    [entry] = [line for line in objects.splitlines() if line.startswith(blob)]
    size, offset = (int(field) for field in entry.split()[3:5])

    content = bytearray(pack.read_bytes())
    content[offset + size - 1] ^= 0xFF
    pack.chmod(0o644)
    pack.write_bytes(content)


# with what the message says about each
DAMAGE: t.Final = [
    (_remove_head, "git cannot read it"),
    (_leave_lock, "an interrupted git command left .*index.lock"),
    (_modify_file, "it has modified files"),
    (_corrupt_tagged_file, "`git fsck` finds missing or damaged objects"),
]


@pytest.mark.parametrize("moved_on", [True, False])
@pytest.mark.parametrize(("damage", "reason"), DAMAGE)
def test_cached_stager_replaces_a_damaged_clone(
    tmp_path: Path,
    upstream: Path,
    remote_repo_uri: str,
    cache_home: Path,
    cached_clone: Path,
    caplog: pytest.LogCaptureFixture,
    damage: Callable[[Path], None],
    reason: str,
    moved_on: bool,
) -> None:
    """Verify that a new clone takes the place of a damaged one, for the same tag that
    a sound clone would serve.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    upstream : Path
        The repository behind `remote_repo_uri`
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    cached_clone : Path
        The cached clone
    caplog : pytest.LogCaptureFixture
        Captures the reason
    damage : Callable
        Damages the cached clone
    reason : str
        What the warning says about the damage
    moved_on : bool
        Whether the upstream has a commit that the clone lacks. Without one,
        `git pull` succeeds in most of the damaged clones.
    """
    if not moved_on:
        _git(upstream, "reset", "-q", "--hard", "HEAD~1")
    mode = stat.S_IMODE(cached_clone.stat().st_mode)
    damage(cached_clone)

    staged = SourceData(remote_repo_uri, identifier="v1").stage(tmp_path / "step")

    assert (staged.path / "README.md").read_text() == "upstream\n"
    expected = "third\n" if moved_on else "second\n"
    assert (cached_clone / "README.md").read_text() == expected
    assert _local_repo_damage(cached_clone) == ""
    assert stat.S_IMODE(cached_clone.stat().st_mode) == mode
    assert _directories(cache_home) == [cached_clone]
    assert re.search(f"Replaced the cached clone of .*: {reason}", caplog.text)


@pytest.mark.parametrize(("damage", "reason"), DAMAGE)
def test_cached_stager_offline_rejects_a_damaged_clone(
    tmp_path: Path,
    upstream: Path,
    remote_repo_uri: str,
    cache_home: Path,
    cached_clone: Path,
    damage: Callable[[Path], None],
    reason: str,
) -> None:
    """Verify that a damaged clone is neither used nor removed without a network.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    upstream : Path
        The repository behind `remote_repo_uri`
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    cached_clone : Path
        The cached clone
    damage : Callable
        Damages the cached clone
    reason : str
        What the error says about the damage
    """
    damage(cached_clone)
    before = _contents(cached_clone)
    _go_offline(upstream)

    with pytest.raises(CstarError, match=f"(?s){reason}.*was not replaced"):
        SourceData(remote_repo_uri, identifier="v1").stage(tmp_path / "step")

    assert _contents(cached_clone) == before
    assert _directories(cache_home) == [cached_clone]
    assert not (tmp_path / "step").exists()


def test_cached_stager_replaces_a_clone_that_cannot_be_refreshed(
    tmp_path: Path,
    upstream: Path,
    remote_repo_uri: str,
    cache_home: Path,
    cached_clone: Path,
) -> None:
    """Verify that a sound clone is replaced if the remote answers but `git pull` fails,
    although the clone holds the tag: here the remote has rewritten `main`, and moved
    the tag.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    upstream : Path
        The repository behind `remote_repo_uri`
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    cached_clone : Path
        The cached clone
    """
    _git(upstream, "reset", "-q", "--hard", "v1")
    _commit_readme(upstream, "rewritten\n")
    _git(upstream, "tag", "-f", "v1")

    staged = SourceData(remote_repo_uri, identifier="v1").stage(tmp_path / "step")

    assert (staged.path / "README.md").read_text() == "rewritten\n"
    assert (cached_clone / "README.md").read_text() == "rewritten\n"
    assert _directories(cache_home) == [cached_clone]


@pytest.mark.usefixtures("pull_rebase")
@pytest.mark.parametrize("new_commit", [True, False], ids=["replaced", "moved-back"])
def test_cached_stager_stages_a_rewritten_branch_as_the_remote_has_it(
    tmp_path: Path,
    upstream: Path,
    remote_repo_uri: str,
    cached_clone: Path,
    new_commit: bool,
) -> None:
    """Verify that a branch whose history the remote has rewritten is staged at the
    remote's own commit, whatever the user has git do with diverged histories.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    upstream : Path
        The repository behind `remote_repo_uri`
    remote_repo_uri : str
        URI of the repository to stage
    cached_clone : Path
        The cached clone
    new_commit : bool
        Whether the remote's branch has a new commit in place of those it dropped
    """
    _git(upstream, "reset", "-q", "--hard", "v1")
    if new_commit:
        (upstream / "other.txt").write_text("merges without a conflict\n")
        _git(upstream, "add", "other.txt")
        _git(upstream, "commit", "-q", "-m", "rewritten")

    staged = SourceData(remote_repo_uri, identifier="main").stage(tmp_path / "step")

    head = _git(upstream, "rev-parse", "HEAD")
    assert _git(staged.path, "rev-parse", "HEAD") == head
    assert _git(cached_clone, "rev-parse", "HEAD") == head


@pytest.mark.usefixtures("pull_rebase")
def test_cached_stager_keeps_a_commit_that_the_remote_has_dropped(
    tmp_path: Path, upstream: Path, remote_repo_uri: str, cached_clone: Path
) -> None:
    """Verify that a commit is staged from the cached clone if `git pull` fails because
    the remote has rewritten its history: a new clone would lack that commit. The two
    histories conflict, so a merge would stop halfway.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    upstream : Path
        The repository behind `remote_repo_uri`
    remote_repo_uri : str
        URI of the repository to stage
    cached_clone : Path
        The cached clone
    """
    commit = _git(cached_clone, "rev-parse", "HEAD")
    _git(upstream, "reset", "-q", "--hard", "v1")
    _commit_readme(upstream, "rewritten\n")
    before = _contents(cached_clone)

    staged = SourceData(remote_repo_uri, identifier=commit).stage(tmp_path / "step")

    assert (staged.path / "README.md").read_text() == "second\n"
    after = _contents(cached_clone)
    assert {name: after[name] for name in before} == before


def test_cached_stager_uses_the_cached_clone_if_cloning_fails(
    tmp_path: Path,
    remote_repo_uri: str,
    cache_home: Path,
    cached_clone: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify that a remote that answers, but can be neither pulled from nor cloned,
    counts as out of reach.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    cached_clone : Path
        The cached clone
    caplog : pytest.LogCaptureFixture
        Captures the warning
    """
    before = _contents(cached_clone)

    with (
        mock.patch("cstar.io.retriever._pull", side_effect=RuntimeError("no pull")),
        mock.patch("cstar.io.retriever._clone", side_effect=RuntimeError("no clone")),
    ):
        staged = SourceData(remote_repo_uri, identifier="v1").stage(tmp_path / "step")

    assert (staged.path / "README.md").read_text() == "upstream\n"
    [warning] = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert "was not checked against the remote" in warning.getMessage()
    assert "nor replaced by a new clone: All 3 clone" in warning.getMessage()
    assert _contents(cached_clone) == before
    assert _directories(cache_home) == [cached_clone]


def test_cached_stager_names_the_damage_if_the_target_is_unknown(
    tmp_path: Path, remote_repo_uri: str, cached_clone: Path
) -> None:
    """Verify that the error names both faults if the clone is damaged and the remote
    does not know the tag either.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    remote_repo_uri : str
        URI of the repository to stage
    cached_clone : Path
        The cached clone
    """
    _modify_file(cached_clone)

    with pytest.raises(CstarError, match=r"it has modified files.*\(v2\)"):
        SourceData(remote_repo_uri, identifier="v2").stage(tmp_path / "step")

    assert (cached_clone / "README.md").read_text() == "modified\n"


def test_cached_stager_completes_an_interrupted_swap(
    tmp_path: Path, upstream: Path, remote_repo_uri: str, cached_clone: Path
) -> None:
    """Verify that the new clone that a killed step left aside is used, but not an old
    one that was replaced.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    upstream : Path
        The repository behind `remote_repo_uri`
    remote_repo_uri : str
        URI of the repository to stage
    cached_clone : Path
        The cached clone
    """
    # what `_replace_cache` leaves when it is killed between its two renames, and after
    # them
    complete = _contents(cached_clone)
    workspace = cached_clone.with_name(f"{cached_clone.name}.new-")
    for killed in ("swapping/old", "swapped/old"):
        Path(f"{workspace}{killed}").mkdir(parents=True)
    cached_clone.rename(Path(f"{workspace}swapping/new"))
    _go_offline(upstream)

    staged = SourceData(remote_repo_uri, identifier="v1").stage(tmp_path / "step")

    assert (staged.path / "README.md").read_text() == "upstream\n"
    assert _contents(cached_clone) == complete


def test_cached_stager_leaves_an_interrupted_clone_aside(
    tmp_path: Path, remote_repo_uri: str, cached_clone: Path
) -> None:
    """Verify that a new clone without an old one beside it, which may be incomplete, is
    not used.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    remote_repo_uri : str
        URI of the repository to stage
    cached_clone : Path
        The cached clone
    """
    # what `_replace_cache` leaves when it is killed while it clones
    interrupted = cached_clone.with_name(f"{cached_clone.name}.new-cloning") / "new"
    interrupted.parent.mkdir()
    cached_clone.rename(interrupted)

    SourceData(remote_repo_uri, identifier="v1").stage(tmp_path / "step")

    assert (interrupted / ".git").exists()
    assert (cached_clone / ".git").exists()


def test_cached_stager_puts_the_old_clone_back(
    tmp_path: Path, remote_repo_uri: str, cache_home: Path, cached_clone: Path
) -> None:
    """Verify that the old clone returns if the new one cannot take its place.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    cached_clone : Path
        The cached clone
    """
    _modify_file(cached_clone)
    real_rename = Path.rename

    def refuse_new_clone(path: Path, target: Path) -> Path:
        if target == cached_clone and path.name == "new":
            raise OSError(errno.EIO, "Simulated failure to move the new clone")
        return real_rename(path, target)

    with (
        mock.patch.object(Path, "rename", autospec=True, side_effect=refuse_new_clone),
        pytest.raises(
            CstarError, match="made or put in its place: .*Simulated failure"
        ),
    ):
        SourceData(remote_repo_uri, identifier="v1").stage(tmp_path / "step")

    assert (cached_clone / "README.md").read_text() == "modified\n"
    assert _directories(cache_home) == [cached_clone]


def test_cached_stager_fills_an_empty_cache_directory(
    tmp_path: Path, remote_repo_uri: str, cache_home: Path
) -> None:
    """Verify that a cache directory without a clone gets one, and that a repository
    around the cache is not taken for it.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    """
    source_data = SourceData(remote_repo_uri, identifier="main")
    cache_path = t.cast("CRRS", source_data.stager)._get_cache_path()
    cache_path.mkdir(parents=True)
    _git(cache_home, "init", "-q")

    with mock.patch("cstar.io.retriever._pull") as mock_pull:
        staged = source_data.stage(tmp_path / "step")

    mock_pull.assert_not_called()
    assert (staged.path / "README.md").read_text() == "upstream\n"
    assert (cache_path / ".git").is_dir()


def test_cached_stager_failed_first_clone_leaves_no_cache(
    tmp_path: Path, upstream: Path, remote_repo_uri: str, cache_home: Path
) -> None:
    """Verify that a first clone that fails leaves nothing that a later step would
    take for a cached clone.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    upstream : Path
        The repository behind `remote_repo_uri`
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    """
    _go_offline(upstream)

    with pytest.raises(RuntimeError, match="Cannot resolve checkout_target 'v1'"):
        SourceData(remote_repo_uri, identifier="v1").stage(tmp_path / "step")

    assert _directories(cache_home) == []


def test_cached_stager_concurrent_stages_clone_once(
    tmp_path: Path, remote_repo_uri: str, cache_home: Path
) -> None:
    """Verify that two steps staging one repository at once take turns on the cache.

    The clone is slowed down so that, without the cache lock, the second stage would
    find the half-cloned cache and pull or remove it under the first.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    """
    real_clone = retriever._clone

    def slow_clone(*args: t.Any, **kwargs: t.Any) -> None:
        time.sleep(0.3)
        real_clone(*args, **kwargs)

    sources = [SourceData(remote_repo_uri), SourceData(remote_repo_uri)]
    targets = [tmp_path / "step-1", tmp_path / "step-2"]
    barrier = threading.Barrier(len(sources))

    def stage(source: SourceData, target: Path) -> Path:
        barrier.wait()
        return source.stage(target).path

    with (
        mock.patch("cstar.io.retriever._clone", side_effect=slow_clone) as spy_clone,
        mock.patch("cstar.execution.file_system.LOCK_POLL_INTERVAL", 0.05),
        ThreadPoolExecutor(max_workers=len(sources)) as pool,
    ):
        futures = [pool.submit(stage, s, d) for s, d in zip(sources, targets)]
        staged_paths = [f.result() for f in futures]

    spy_clone.assert_called_once()
    assert staged_paths == targets
    for target in targets:
        assert (target / "README.md").read_text() == "upstream\n"


def test_cached_stager_locks_beside_the_cache(
    tmp_path: Path, remote_repo_uri: str, cache_home: Path
) -> None:
    """Verify that the cache lock file sits beside the cache and is held for the copy.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    """
    source_data = SourceData(remote_repo_uri)
    stager: CRRS = t.cast("CRRS", source_data.stager)
    cache_path = stager._get_cache_path()
    lock_path = cache_path.parent / f"{cache_path.name}.lock"
    held_during_copy: list[bool] = []

    real_copytree = shutil.copytree

    def probe_then_copy(src: Path, dst: Path, *args: t.Any, **kwargs: t.Any) -> Path:
        if Path(src) != cache_path:
            # copytree copies each subdirectory through a call of its own
            return real_copytree(src, dst, *args, **kwargs)
        with lock_path.open("a") as probe:
            try:
                fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                held_during_copy.append(True)
            else:
                fcntl.flock(probe, fcntl.LOCK_UN)
                held_during_copy.append(False)
        return real_copytree(src, dst, *args, **kwargs)

    with mock.patch("cstar.io.stager.shutil.copytree", side_effect=probe_then_copy):
        source_data.stage(tmp_path / "my-roms")

    assert held_during_copy == [True]
    assert lock_path.is_file()
    assert lock_path.parent == cache_home
    assert not (cache_path / lock_path.name).exists()
    assert (tmp_path / "my-roms" / "README.md").is_file()


def test_cached_stager_without_flock_support_stages_unlocked(
    tmp_path: Path,
    remote_repo_uri: str,
    cache_home: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify that a file system without `flock` still stages, through the cache.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    caplog : pytest.LogCaptureFixture
        Captures the warning
    """
    source_data = SourceData(remote_repo_uri)
    cache_path = t.cast("CRRS", source_data.stager)._get_cache_path()
    target = tmp_path / "my-roms"

    with mock.patch(
        "cstar.execution.file_system.fcntl.flock",
        side_effect=OSError(errno.ENOLCK, os.strerror(errno.ENOLCK)),
    ):
        source_data.stage(target)

    assert (target / "README.md").is_file()
    assert (cache_path / "README.md").is_file()
    assert f"File locking is not supported at {cache_path}.lock" in caplog.text


def test_cached_stager_waits_for_a_held_lock(
    tmp_path: Path,
    remote_repo_uri: str,
    cache_home: Path,
    held_cache_lock: t.IO[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify that a step logs while it waits, then stages through the cache.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    held_cache_lock : IO[str]
        The cache lock, held by "another step" until released below
    caplog : pytest.LogCaptureFixture
        Captures the wait message
    """
    caplog.set_level(logging.INFO, logger="cstar.execution.file_system")
    source_data = SourceData(remote_repo_uri)
    cache_path = t.cast("CRRS", source_data.stager)._get_cache_path()
    target = tmp_path / "my-roms"
    waiting = f"Waiting for the lock at {cache_path}.lock"

    with ThreadPoolExecutor(max_workers=1) as pool:
        staged = pool.submit(source_data.stage, target)
        deadline = time.monotonic() + 10
        while waiting not in caplog.text and time.monotonic() < deadline:
            time.sleep(0.01)
        fcntl.flock(held_cache_lock, fcntl.LOCK_UN)
        staged.result()

    assert waiting in caplog.text
    assert (cache_path / "README.md").is_file()
    assert (target / "README.md").is_file()


def test_cached_stager_clones_privately_after_timeout(
    tmp_path: Path,
    remote_repo_uri: str,
    cache_home: Path,
    held_cache_lock: t.IO[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify that a step refused the lock past the timeout clones into its target.

    The cache is never created: only the lock holder may touch it.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    held_cache_lock : IO[str]
        The cache lock, held by "another step" for the whole test
    caplog : pytest.LogCaptureFixture
        Captures the warning
    """
    source_data = SourceData(remote_repo_uri)
    cache_path = t.cast("CRRS", source_data.stager)._get_cache_path()
    target = tmp_path / "my-roms"
    held_cache_lock.write(
        '{"host":"c-17","pid":41233,"since":"2026-12-08T19:02:13Z",'
        '"command":"cstar blueprint run","job":"98765"}\n'
    )
    held_cache_lock.flush()

    with (
        mock.patch("cstar.io.stager.CACHE_LOCK_TIMEOUT", 0.2),
        mock.patch(
            "cstar.io.retriever._clone", side_effect=retriever._clone
        ) as spy_clone,
    ):
        source_data.stage(target)

    spy_clone.assert_called_once()
    assert spy_clone.call_args.kwargs["local_path"] == target
    assert (target / "README.md").is_file()
    assert not cache_path.exists()
    assert f"The repository cache {cache_path} stayed locked" in caplog.text
    assert "PID 41233 on c-17 (job 98765)" in caplog.text


def test_cached_stager_refresh_runs_no_git_maintenance(
    tmp_path: Path,
    remote_repo_uri: str,
    cache_home: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cache refresh leaves the cache alone once `git pull` returns.

    `git pull` ends by starting `git maintenance run --auto`, which by default
    detaches and writes a commit-graph into the cache while the step copies the
    cache, outside the cache lock; the copy then fails on a file renamed under it.
    Here maintenance is made synchronous and eager (through a global git
    config), so any maintenance the refresh starts leaves a commit-graph behind.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    monkeypatch : pytest.MonkeyPatch
        Points git at the eager maintenance config
    """
    git_config = tmp_path / "gitconfig"
    git_config.write_text(
        "[maintenance]\n"
        "\tautoDetach = false\n"
        '[maintenance "commit-graph"]\n'
        "\tenabled = true\n"
        "\tauto = 1\n"
        "[gc]\n"
        "\tautoDetach = false\n"
    )
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(git_config))

    source_data = SourceData(remote_repo_uri)
    source_data.stage(tmp_path / "first")
    cache_path = t.cast("CRRS", source_data.stager)._get_cache_path()

    upstream = tmp_path / "upstream" / "c-star.git"
    (upstream / "README.md").write_text("changed\n")
    subprocess.run(
        [
            "git",
            "-C",
            str(upstream),
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-qam",
            "change",
        ],
        check=True,
    )

    staged = SourceData(remote_repo_uri).stage(tmp_path / "second")

    assert (staged.path / "README.md").read_text() == "changed\n"
    info = cache_path / ".git" / "objects" / "info"
    assert not list(info.glob("commit-graph*")), sorted(info.iterdir())


def test_cached_stager_stages_paths_with_spaces(
    tmp_path: Path, remote_repo_uri: str
) -> None:
    """Verify a repository is cached, refreshed, copied and checked out when the
    cache and the target directory names hold a space.

    Nothing is mocked but the cache location: the clone, the pull that refreshes
    the cache on the second stage, the copy and the checkout all run for real.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    remote_repo_uri : str
        URI of the repository to stage
    """
    with mock.patch(
        "cstar.execution.file_system.DirectoryManager.cache_home",
        return_value=tmp_path / "cache home",
    ):
        first = SourceData(remote_repo_uri, identifier="main").stage(
            tmp_path / "a b" / "first"
        )
        second = SourceData(remote_repo_uri, identifier="main").stage(
            tmp_path / "a b" / "second"
        )

    for staged in (first, second):
        assert (staged.path / "README.md").read_text() == "upstream\n"
        branch = subprocess.run(
            ["git", "-C", str(staged.path), "branch", "--show-current"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        assert branch == "main"


@pytest.mark.skipif(
    os.geteuid() == 0, reason="root reads files whatever their permissions"
)
def test_cached_stager_raises_when_the_cache_copy_fails(
    tmp_path: Path, remote_repo_uri: str, cache_home: Path
) -> None:
    """Verify a failed copy from the repository cache stops staging, naming the
    copy, and removes the partial copy instead of leaving an incomplete repository
    for a later step to trip on.

    Parameters
    ----------
    tmp_path : Path
        A temporary path to stage the repository into
    remote_repo_uri : str
        URI of the repository to stage
    cache_home : Path
        The temporary cache directory
    """
    source_data = SourceData(remote_repo_uri)
    source_data.stage(tmp_path / "first")
    cache_path = t.cast("CRRS", source_data.stager)._get_cache_path()

    unreadable = cache_path / "unreadable.txt"
    unreadable.write_text("secret\n")
    unreadable.chmod(0)
    try:
        with pytest.raises(
            CstarError, match="Unable to copy the repository cache"
        ) as exc_info:
            SourceData(remote_repo_uri).stage(tmp_path / "second")
    finally:
        unreadable.chmod(0o644)

    assert "unreadable.txt" in str(exc_info.value)
    assert not (tmp_path / "second").exists()
