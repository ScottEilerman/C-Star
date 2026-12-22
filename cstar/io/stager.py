import shutil
import tempfile
from abc import ABC
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, Final, cast

from cstar.base.exceptions import CstarError
from cstar.base.gitutils import (
    _local_repo_damage,
    _remote_answers,
    _resolve_pinned_target,
)
from cstar.base.log import get_logger
from cstar.base.utils import slugify
from cstar.execution.file_system import (
    DirectoryManager,
    LockTimeoutError,
    LockUnsupportedError,
    locked,
    symlink_relative,
)
from cstar.io.constants import SourceClassification
from cstar.io.staged_data import StagedFile, StagedRepository

if TYPE_CHECKING:
    from cstar.io.retriever import RemoteRepositoryRetriever
    from cstar.io.source_data import SourceData

log = get_logger(__name__)

CACHE_LOCK_TIMEOUT: Final[float] = 30 * 60.0
"""Seconds a step waits for another step to finish with a repository cache before
cloning the repository straight into its own directory instead."""

_registry: dict[SourceClassification, type["Stager"]] = {}


def register_stager(
    wrapped_cls: type["Stager"],
) -> type["Stager"]:
    """Decorator that registers the decorated type as an available Stager"""
    _registry[wrapped_cls._classification] = wrapped_cls

    return wrapped_cls


def get_stager(source: "SourceData") -> "Stager":
    """Retrieve a Stager from the registry given a SourceData instance.

    Parameters
    ----------
    source (SourceData):
       The data for which to retrieve the stager

    Returns
    -------
    Stager
        The stager matching the source classification

    Raises
    ------
    ValueError
        if no registered stager is associated with this classification
    """
    classification = source.classification
    if stager := _registry.get(classification):
        return stager(source=source)
    raise ValueError(f"No stager for {classification}")


class Stager(ABC):
    """Class to handle the staging of data on the local filesystem for access by C-Star.

    Attributes
    ----------
    retriever:
       The Retriever associated with this Stager, for obtaining data before staging it

    Methods
    -------
    stage:
       Stages the data in a chosen local directory
    """

    _classification: ClassVar[SourceClassification]

    def __init__(self, source: "SourceData"):
        self.source = source

    def _refuse_name(self, name: str) -> None:
        """Raise if a file name to stage under was given to a stager that cannot honor it."""
        if name:
            msg = f"{type(self).__name__} cannot stage under a different name: {name!r}"
            raise ValueError(msg)

    def stage(
        self, target_dir: "Path", name: str = ""
    ) -> StagedFile | StagedRepository:
        """Stage this data using an appropriate strategy.

        Parameters
        ----------
        target_dir : Path
            The local directory in which to stage the data
        name : str
            The file name to stage under; empty means the source's own name.
            Only a local binary file can be staged under another name.
        """
        self._refuse_name(name)
        retrieved_path = self.source.retriever.save(target_dir=target_dir)
        return StagedFile(
            source=self.source,
            path=retrieved_path,
            sha256=self.source.file_hash,
            stat=None,
        )


@register_stager
class RemoteBinaryFileStager(Stager):
    _classification = SourceClassification.REMOTE_BINARY_FILE


@register_stager
class RemoteTextFileStager(Stager):
    _classification = SourceClassification.REMOTE_TEXT_FILE


@register_stager
class LocalBinaryFileStager(Stager):
    _classification = SourceClassification.LOCAL_BINARY_FILE

    # Used for e.g. a local netCDF InputDataset
    def stage(self, target_dir: "Path", name: str = "") -> "StagedFile":
        """Create a local symlink to a binary file on the current filesystem.

        Parameters
        ----------
        target_dir, Path:
            The local directory in which to stage the file
        name, str:
            The file name to stage under; empty means the source's own name
        """
        # symlink_to succeeds even when the target is absent, and the model would
        # then fail much later with an opaque I/O error; check up front instead.
        source_path = Path(self.source.location)
        if not source_path.exists():
            msg = f"Cannot stage input dataset: file does not exist: {source_path}"
            raise FileNotFoundError(msg)

        target_path = target_dir / (name or self.source.basename)
        symlink_relative(
            target_path, source_path.resolve(), within=DirectoryManager.data_home()
        )

        return StagedFile(
            source=self.source, path=target_path, sha256=(self.source.file_hash or None)
        )


@register_stager
class LocalTextFileStager(Stager):
    _classification = SourceClassification.LOCAL_TEXT_FILE


class RemoteRepositoryStager(Stager):
    _classification = SourceClassification.REMOTE_REPOSITORY

    # Used for e.g. an ExternalCodeBase
    def stage(self, target_dir: "Path", name: str = "") -> "StagedRepository":
        """Clone and checkout a git repository at a given target.

        Parameters
        ----------
        target_dir : Path
            The local directory in which to stage the repository
        name : str
            Must be empty: a repository cannot be staged under another name
        """
        self._refuse_name(name)
        retrieved_path = self.source.retriever.save(target_dir=target_dir)
        retriever = cast("RemoteRepositoryRetriever", self.source.retriever)
        retriever.checkout(target_dir=target_dir)
        return StagedRepository(source=self.source, path=retrieved_path)


@register_stager
class CachedRemoteRepositoryStager(Stager):
    _classification = SourceClassification.REMOTE_REPOSITORY

    # Used for e.g. an ExternalCodeBase
    def stage(self, target_dir: "Path", name: str = "") -> "StagedRepository":
        """Clone and checkout a git repository at a given target.

        Store the result in a local repository cache for re-use. Refreshing the
        cache and copying it to `target_dir` hold an exclusive lock on a file
        beside the cache, so steps staging the same repository at once take turns.
        A new clone replaces a cache that is damaged, and one that cannot be refreshed
        unless it holds the commit asked for. If no new clone can be had, a sound cache
        that holds the tag asked for is used too, and any other fails the step and stays
        as it was. Using a cache that was not refreshed logs a warning that names the
        commit.
        A step still refused the lock after `CACHE_LOCK_TIMEOUT` seconds clones the
        repository straight into `target_dir` and leaves the cache alone. On a file
        system without `flock` support the cache is used without the lock, with a
        warning.

        Parameters
        ----------
        target_dir : Path
            The local directory in which to stage the repository
        name : str
            Must be empty: a repository cannot be staged under another name

        Returns
        -------
        StagedRepository
        """
        self._refuse_name(name)
        cache_path = self._get_cache_path()
        lock_path = cache_path.parent / f"{cache_path.name}.lock"
        try:
            with locked(lock_path, timeout=CACHE_LOCK_TIMEOUT):
                self._copy_from_cache(cache_path, target_dir)
        except LockUnsupportedError:
            log.warning(
                "File locking is not supported at %s; using the repository cache "
                "without a lock",
                lock_path,
            )
            self._copy_from_cache(cache_path, target_dir)
        except LockTimeoutError as ex:
            log.warning(
                "The repository cache %s stayed locked for %.0f s; cloning %s "
                "straight into %s instead%s",
                cache_path,
                CACHE_LOCK_TIMEOUT,
                self.source.location,
                target_dir,
                f". {ex.holder}" if ex.holder else "",
            )
            self.source.retriever.save(target_dir=target_dir)

        remote = cast("RemoteRepositoryRetriever", self.source.retriever)
        remote.checkout(target_dir=target_dir)

        return StagedRepository(source=self.source, path=target_dir)

    def _copy_from_cache(self, cache_path: "Path", target_dir: "Path") -> None:
        """Bring the repository cache up to date if possible; copy it to `target_dir`.

        Parameters
        ----------
        cache_path : Path
            The repository cache, cloned here when it does not exist yet
        target_dir : Path
            The local directory in which to stage the repository
        """
        if not cache_path.exists():
            # a step killed while it swapped the clones left both of them aside
            for new_clone in cache_path.parent.glob(f"{cache_path.name}.new-*/new"):
                if new_clone.with_name("old").exists():
                    new_clone.rename(cache_path)
                    break

        # without a `.git` of its own, git would refresh an enclosing repository
        if not (cache_path / ".git").exists():
            self._replace_cache(cache_path)
        else:
            refreshed = self.source.retriever.refresh(target_dir=cache_path)
            damage = _local_repo_damage(cache_path)
            if damage or not refreshed:
                self._recover_cache(cache_path, damage)

        if target_dir.exists():
            target_dir.rmdir()

        try:
            shutil.copytree(cache_path, target_dir, symlinks=True)
        except OSError as ex:  # includes shutil.Error, listing the files not copied
            # the target was empty or absent before the copy: all of it is partial
            shutil.rmtree(target_dir, ignore_errors=True)
            msg = f"Unable to copy the repository cache {cache_path} to {target_dir}: {ex}"
            raise CstarError(msg) from ex

    def _recover_cache(self, cache_path: "Path", damage: str) -> None:
        """Replace a cache that is damaged or could not be refreshed, or accept it.

        Parameters
        ----------
        cache_path : Path
            The repository cache
        damage : str
            What is wrong with the clone in it, or an empty string if it is sound

        Raises
        ------
        CstarError
            If the cache can neither be replaced nor used. It is left as it was.
        """
        location, target = self.source.location, self.source.checkout_target
        commit, is_tag = "", False
        if damage:
            reason = damage
        elif target and (commit := _resolve_pinned_target(cache_path, target)):
            reason = "it could not be refreshed"
            is_tag = not commit.startswith(target)
        else:
            reason = (
                "it could not be refreshed, and without that it serves only a tag or "
                f"commit that it holds, not {target!r} (a branch can have moved)"
            )

        # a tag can have moved, but a commit that the clone holds needs no new clone,
        # which can lack it if the remote has rewritten its history
        if not commit or (is_tag and _remote_answers(location)):
            try:
                self._replace_cache(cache_path)
                log.warning("Replaced the cached clone of %s: %s", location, reason)
                return
            except (CstarError, RuntimeError, ValueError, OSError) as ex:
                if not commit:
                    msg = (
                        f"Unable to stage {location}: its cached clone {cache_path} "
                        f"cannot be used ({reason}), and was not replaced, because a "
                        f"new clone could not be made or put in its place: {ex}"
                    )
                    raise CstarError(msg) from ex
                reason = f"it could not be refreshed, nor replaced by a new clone: {ex}"

        log.warning(
            "Staging the cached clone of %s, using its commit %s for %r, which was not "
            "checked against the remote: %s",
            location,
            commit,
            target,
            reason,
        )

    def _replace_cache(self, cache_path: "Path") -> None:
        """Clone the repository beside the cache, then put the clone in its place.

        An existing cache is removed only once the new clone has taken its place.

        Parameters
        ----------
        cache_path : Path
            The repository cache, which need not exist yet
        """
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        # `mkdtemp` makes a private directory, so the clone goes in one of its own
        workspace = Path(
            tempfile.mkdtemp(dir=cache_path.parent, prefix=f"{cache_path.name}.new-")
        )
        new_clone, old_clone = workspace / "new", workspace / "old"
        try:
            self.source.retriever.save(target_dir=new_clone)
            if cache_path.exists():
                cache_path.rename(old_clone)
            new_clone.rename(cache_path)
        finally:
            # if this fails too, the old clone is kept where it is
            if old_clone.exists() and not cache_path.exists():
                old_clone.rename(cache_path)
            shutil.rmtree(workspace, ignore_errors=True)

    def _get_cache_path(self) -> "Path":
        """Calculate the path where the stager will cache the repository.

        Returns
        -------
        Path
        """
        cache_dir = DirectoryManager.cache_home()
        source_key = slugify(self.source.location)
        return cache_dir / source_key
