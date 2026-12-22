import logging
import os
import shutil
from collections.abc import Generator
from pathlib import Path
from typing import Any
from unittest import mock

import pytest

from cstar.roms.gpu_external_codebase import (
    MARBL_SOURCE_SENTINEL,
    ROMSGpuExternalCodeBase,
)
from cstar.tests.unit_tests.git_repository import git

GPU_REPO = "https://github.com/CWorthy-ocean/roms-marbl-gpu.git"
SERVER = "https://example.invalid/"
SSH_SERVER = "git@example.invalid:"


@pytest.fixture
def clone(tmp_path: Path) -> Path:
    """A directory standing in for a clone of roms-marbl-gpu."""
    path = tmp_path / "roms-marbl-gpu"
    path.mkdir()
    return path


def _commit_marbl(marbl: Path, text: str) -> str:
    """Commit `text` as MARBL's source in `marbl`, and return the commit."""
    source = marbl / "src" / Path(MARBL_SOURCE_SENTINEL).name
    source.parent.mkdir(exist_ok=True)
    source.write_text(text)
    git(marbl, "add", "-A")
    git(marbl, "commit", "-q", "-m", text)
    return git(marbl, "rev-parse", "HEAD")


def _release_model(model: Path, *, marbl_url: str = "", marbl_commit: str = "") -> None:
    """Move the model's tag 0.2.0 to a commit that records another MARBL."""
    if marbl_url:
        git(model, "config", "-f", ".gitmodules", "submodule.MARBL.url", marbl_url)
        git(model, "add", ".gitmodules")
    if marbl_commit:
        entry = f"160000,{marbl_commit},MARBL"
        git(model, "update-index", "--cacheinfo", entry)
    git(model, "commit", "-q", "--allow-empty", "-m", "release")
    git(model, "tag", "-f", "0.2.0")


@pytest.fixture
def upstream(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Generator[Path]:
    """Serve `model.git` and `MARBL.git`, in the returned folder, under `SERVER`.

    The model's tag 0.2.0 records MARBL's tag v1 as its submodule, and MARBL's branch
    has moved on since. Git rewrites `SERVER` to the folder, so renaming the folder
    takes both repositories off the network. It is a `file://` address because a clone
    of a bare path also gets the commits that no branch or tag leads to. The repository
    cache is a temporary directory, and clones are retried at once.
    """
    folder = tmp_path / "upstream"
    for number, address in enumerate((SERVER, SSH_SERVER)):
        monkeypatch.setenv(
            f"GIT_CONFIG_KEY_{number}", f"url.file://{folder}/.insteadOf"
        )
        monkeypatch.setenv(f"GIT_CONFIG_VALUE_{number}", address)
    monkeypatch.setenv("GIT_CONFIG_COUNT", "2")
    monkeypatch.setenv("ROMS_GPU_ROOT", "set by the test, replaced by _configure")

    marbl, model = folder / "MARBL.git", folder / "model.git"
    for repo in (marbl, model):
        repo.mkdir(parents=True)
        git(repo, "init", "-q", "-b", "main")
    _commit_marbl(marbl, "recorded")
    git(marbl, "tag", "v1")
    git(model, "submodule", "add", "-q", f"{SERVER}MARBL.git", "MARBL")
    _release_model(model)
    _commit_marbl(marbl, "newer")

    with (
        mock.patch(
            "cstar.execution.file_system.DirectoryManager.cache_home",
            return_value=tmp_path / "cache-home",
        ),
        mock.patch("cstar.io.retriever.CLONE_RETRY_DELAY", 0),
    ):
        yield folder


def _set_up_model(clone: Path) -> ROMSGpuExternalCodeBase:
    """Set up the model's tag 0.2.0 in `clone`, as a step does."""
    codebase = ROMSGpuExternalCodeBase(f"{SERVER}model.git", "0.2.0")
    codebase.setup(clone)
    return codebase


def _assert_holds_marbl(clone: Path, text: str) -> None:
    """Check that `clone` holds the MARBL it records, with `text` as its source.

    The model's Makefile takes the version it reports from `git describe --dirty`,
    which must not call the clone modified.
    """
    assert (clone / MARBL_SOURCE_SENTINEL).read_text() == text
    assert git(clone / "MARBL", "rev-parse", "HEAD") == git(
        clone, "rev-parse", "HEAD:MARBL"
    )
    assert git(clone, "status", "--porcelain") == ""
    assert git(clone, "describe", "--tags", "--always", "--dirty") == "0.2.0"


class TestROMSGpuExternalCodeBaseProperties:
    def test_defaults(self) -> None:
        """The defaults pin the roms-marbl-gpu repository at its tested release."""
        codebase = ROMSGpuExternalCodeBase()

        assert codebase._default_source_repo == GPU_REPO
        assert codebase._default_checkout_target == "0.2.0"
        assert codebase.root_env_var == "ROMS_GPU_ROOT"
        assert codebase.source.location == GPU_REPO
        assert codebase.source.checkout_target == "0.2.0"

    def test_init_with_args(self) -> None:
        """A source repository and checkout target replace the defaults."""
        codebase = ROMSGpuExternalCodeBase(
            source_repo="https://github.com/example/fork.git",
            checkout_target="a-branch",
        )

        assert codebase.source.location == "https://github.com/example/fork.git"
        assert codebase.source.checkout_target == "a-branch"
        assert codebase.to_dict() == {
            "source_repo": "https://github.com/example/fork.git",
            "checkout_target": "a-branch",
        }

    def test_key_names_the_codebase_subdirectory(self) -> None:
        """The GPU model is the simulation's only ROMS codebase, so it takes the
        `roms` subdirectory of the codebase directory, as ucla-roms does.
        """
        assert ROMSGpuExternalCodeBase().key == "roms"


class TestROMSGpuExternalCodeBaseConfigure:
    def test_configure_fetches_the_marbl_submodule_in_the_clone(
        self, upstream: Path, clone: Path
    ) -> None:
        """A plain clone leaves MARBL's directory empty, so `_configure` fetches
        the submodule in the clone, and exports `ROMS_GPU_ROOT`.
        """
        _set_up_model(clone)

        _assert_holds_marbl(clone, "recorded")
        assert os.environ["ROMS_GPU_ROOT"] == str(clone)

    @pytest.mark.parametrize("marbl_url", [f"{SERVER}MARBL.git", "../MARBL.git"])
    def test_configure_needs_no_network_once_a_step_has_fetched_marbl(
        self, upstream: Path, tmp_path: Path, clone: Path, marbl_url: str
    ) -> None:
        """A later step gets the model and MARBL from the repository cache."""
        _release_model(upstream / "model.git", marbl_url=marbl_url)
        (tmp_path / "earlier-step").mkdir()
        _set_up_model(tmp_path / "earlier-step")
        upstream.rename(tmp_path / "out-of-reach")

        _set_up_model(clone)

        _assert_holds_marbl(clone, "recorded")

    def test_configure_keeps_a_submodule_already_fetched(
        self,
        upstream: Path,
        tmp_path: Path,
        clone: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Out of reach of the model's repository a clone cannot be compared with it,
        so it is configured again, which leaves its MARBL as it is.
        """
        codebase = _set_up_model(clone)
        upstream.rename(tmp_path / "out-of-reach")

        with caplog.at_level(logging.WARNING):
            codebase.configure()

        _assert_holds_marbl(clone, "recorded")
        assert "Could not stage the MARBL submodule" not in caplog.text

    def test_configure_leaves_no_half_copied_marbl(
        self, upstream: Path, clone: Path
    ) -> None:
        """Git reports a half-copied MARBL as unmodified, so a step stopped during the
        copy must leave the directory empty, for the next `configure` to fill.
        """
        copytree = shutil.copytree

        def stop_halfway(source: Any, target: Any, *args: Any, **kwargs: Any) -> None:
            if not Path(source, "src").exists():  # not MARBL
                copytree(source, target, *args, **kwargs)
                return
            copytree(Path(source, "src"), Path(target, "src"))
            raise KeyboardInterrupt

        codebase = ROMSGpuExternalCodeBase(f"{SERVER}model.git", "0.2.0")
        with (
            mock.patch("cstar.io.stager.shutil.copytree", stop_halfway),
            pytest.raises(KeyboardInterrupt),
        ):
            codebase.setup(clone)
        assert not any((clone / "MARBL").iterdir())

        codebase.configure()

        _assert_holds_marbl(clone, "recorded")

    def test_configure_fetches_the_submodules_of_marbl(
        self, upstream: Path, clone: Path
    ) -> None:
        """A submodule that MARBL records comes with it."""
        nested, marbl = upstream / "nested.git", upstream / "MARBL.git"
        git(marbl, "clone", "-q", "--bare", str(marbl), str(nested))
        git(marbl, "submodule", "add", "-q", f"{SERVER}nested.git", "nested")
        commit = _commit_marbl(marbl, "with a submodule")
        _release_model(upstream / "model.git", marbl_commit=commit)

        _set_up_model(clone)

        _assert_holds_marbl(clone, "with a submodule")
        assert any((clone / "MARBL" / "nested").iterdir())

    def test_configure_fetches_a_commit_that_the_cache_lacks(
        self, upstream: Path, clone: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A clone holds no commit outside the branches and tags, but git can fetch one."""
        marbl = upstream / "MARBL.git"
        git(marbl, "checkout", "-q", "--detach")
        commit = _commit_marbl(marbl, "on no branch")
        git(marbl, "checkout", "-q", "main")
        _release_model(upstream / "model.git", marbl_commit=commit)

        with caplog.at_level(logging.WARNING):
            _set_up_model(clone)

        _assert_holds_marbl(clone, "on no branch")
        assert "Could not stage the MARBL submodule" in caplog.text

    def test_configure_fetches_from_an_address_that_the_cache_does_not_take(
        self, upstream: Path, clone: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Git takes an SSH address without a scheme; C-Star's sources do not."""
        _release_model(upstream / "model.git", marbl_url=f"{SSH_SERVER}MARBL.git")

        with caplog.at_level(logging.WARNING):
            _set_up_model(clone)

        _assert_holds_marbl(clone, "recorded")
        assert "Could not stage the MARBL submodule" in caplog.text

    def test_configure_fetches_marbl_when_its_copy_cannot_be_moved_into_place(
        self,
        upstream: Path,
        clone: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A file system error is no reason to fail while git can still fetch MARBL."""
        rename = Path.rename

        def refuse_marbl(path: Path, target: Path) -> Path:
            if target == clone / "MARBL":
                raise OSError("Invalid cross-device link")
            return rename(path, target)

        monkeypatch.setattr(Path, "rename", refuse_marbl)

        with caplog.at_level(logging.WARNING):
            _set_up_model(clone)

        _assert_holds_marbl(clone, "recorded")
        assert "Invalid cross-device link" in caplog.text

    def test_configure_raises_when_the_submodule_cannot_be_fetched(
        self, upstream: Path, clone: Path
    ) -> None:
        """With MARBL neither cached nor in reach the setup stops, saying what failed."""
        (upstream / "MARBL.git").rename(upstream / "out-of-reach")

        with pytest.raises(
            RuntimeError,
            match=r"(?s)Error when fetching the MARBL submodule of roms-marbl-gpu\. "
            r"Return Code.*STDERR:.*MARBL\.git",
        ):
            _set_up_model(clone)


class TestROMSGpuExternalCodeBaseIsBuiltAt:
    def test_true_when_the_marbl_source_is_present(self, clone: Path) -> None:
        sentinel = clone / MARBL_SOURCE_SENTINEL
        sentinel.parent.mkdir(parents=True)
        sentinel.write_text("module marbl_interface\n")

        assert ROMSGpuExternalCodeBase()._is_built_at(clone) is True

    def test_false_for_a_clone_without_the_submodule(self, clone: Path) -> None:
        """The submodule's directory is empty until it is fetched."""
        (clone / "MARBL").mkdir()

        assert ROMSGpuExternalCodeBase()._is_built_at(clone) is False

    def test_false_when_the_named_path_is_not_a_file(self, clone: Path) -> None:
        (clone / MARBL_SOURCE_SENTINEL).mkdir(parents=True)

        assert ROMSGpuExternalCodeBase()._is_built_at(clone) is False

    def test_the_sentinel_is_a_file_the_gpu_build_compiles(self) -> None:
        assert MARBL_SOURCE_SENTINEL == "MARBL/src/marbl_interface.F90"
