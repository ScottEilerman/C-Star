"""Copy a run elsewhere as a plan derived from its manifest: see `cstar run promote`.

A run directory holds a few small files that describe it, the products its steps
recorded, and a good deal that only mattered while it ran: compiled code, cloned
codebases, per-rank output pieces. `plan_promotion` lists what a copy should
hold, from the manifest alone: it walks only the small directories (`attempts/`,
each step's `logs/`) and, when asked, the large extras, and never reads a file's
contents. `execute_plan` makes the copy beside its destination and renames it
into place, so a failed copy leaves nothing at the destination.
"""

import hashlib
import os
import shutil
import stat
import sys
import threading
import typing as t
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field, replace
from enum import StrEnum
from fnmatch import fnmatchcase
from itertools import chain, count
from pathlib import Path

from cstar.base.digest import SHA256_SCHEME
from cstar.base.exceptions import CstarError
from cstar.base.log import get_logger
from cstar.execution.file_system import DirectoryManager, symlink_relative
from cstar.orchestration.manifest import (
    ATTEMPTS_DIR_NAME,
    RUN_MANIFEST_NAME,
    STEP_PROGRESS_NAME,
    STEP_RECORD_NAME,
    TRANSFORMED_WORKPLAN_GLOBS,
    read_run_manifest,
)
from cstar.roms.file_system import RomsFileSystemManager

if t.TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable, Iterator, Mapping

    from cstar.orchestration.manifest import RunManifest

log = get_logger(__name__)

GROUP_ARTIFACTS: t.Final[str] = "artifacts"
"""The group of the files that describe the run: manifest, workplans, attempts, step records, logs."""

GROUP_EXTRAS: t.Final[str] = "extras"
"""The group of the large extras a plan includes when asked."""

_LEGACY_GLOBS: t.Final[tuple[str, ...]] = (
    *(f"{glob}.*" for glob in TRANSFORMED_WORKPLAN_GLOBS),
    "*_original.bak*",
    "*.vars*",
)
"""Globs, relative to a run directory, of the copies of the workplan that runs
scheduled before carried inputs left there, including their rotated `.1`, `.2` forms.
"""

_WORK_GLOBS: t.Final[tuple[str, ...]] = ("*.yaml", "*.yml")
"""Globs, relative to a step's work directory, of the files that hold its blueprint and directives."""

_COPY_BLOCK_BYTES: t.Final[int] = 64 * 2**20
"""The bytes `_copy_file` reads and writes at a time. Parallel file systems
report blocks of megabytes (GPFS's `st_blksize`), and a copy in blocks this
large runs several times faster there than the kernel's `sendfile` or
`copy_file_range`.
"""


CHECKSUMS_NAME: t.Final[str] = "promote-sha256.txt"
"""The list of a copy's file hashes, at its root, in the form `sha256sum -c` reads."""


def product_group(step: str) -> str:
    """Name the group of the products one step recorded.

    Parameters
    ----------
    step : str
        The step's name.

    Returns
    -------
    str
    """
    return f"products of {step}"


class Mode(StrEnum):
    """How a run is promoted."""

    copy = "copy"
    """A copy of the plan's files."""
    link = "link"
    """A symlink to the run in its place."""
    move = "move"
    """A copy, after which the source is removed."""
    materialize = "materialize"
    """A copy replacing an earlier link."""


class Include(StrEnum):
    """The large extras a plan may include."""

    builds = "builds"
    """Each ROMS step's compile-time code, runtime code and cloned codebases."""
    temp_output = "temp-output"
    """Each step's `temp_output/`, the per-rank output pieces."""
    all = "all"
    """The whole run directory."""


class DestinationState(StrEnum):
    """What a promotion's destination holds."""

    free = "free"
    """Nothing exists there."""
    link_to_run = "link-to-run"
    """A symlink to a directory that holds this run."""
    promoted = "promoted"
    """A directory that holds this run."""
    other_run = "other-run"
    """A directory that holds a different run."""
    occupied = "occupied"
    """Something else exists there: no run manifest can be read."""


@dataclass(frozen=True)
class Entry:
    """One path a copy plan holds."""

    relative: Path
    """The path, relative to the run root."""
    size_bytes: int
    """The file's size; 0 for a directory or a symlink."""
    kind: t.Literal["file", "link", "dir"]
    """A regular file, a symlink (never followed), or a directory."""
    copy_as: Path | None = None
    """The path in the copy, when it is not `relative`."""

    @property
    def target(self) -> Path:
        """The path in the copy, relative to its root."""
        return self.copy_as or self.relative


@dataclass(frozen=True)
class CopyPlan:
    """The paths of a run a copy holds, by group."""

    source: Path
    """The run root, absolute."""
    groups: "Mapping[str, tuple[Entry, ...]]"
    """The entries by group: `GROUP_ARTIFACTS`, then `product_group(step)` for
    each step with a record in manifest order, then `GROUP_EXTRAS` when non-empty.
    A path is in the first group that planned it.
    """
    missing_products: tuple[Path, ...]
    """The recorded products that are not on disk, relative to the run root."""
    directories: tuple[Path, ...]
    """The directories to create even when empty, relative to the run root: each
    step's working directory.
    """

    @property
    def entries(self) -> list[Entry]:
        """Every entry of every group, in order."""
        return list(chain.from_iterable(self.groups.values()))

    @property
    def total_bytes(self) -> int:
        """The size of the plan's files."""
        return sum(e.size_bytes for e in chain.from_iterable(self.groups.values()))

    @property
    def file_count(self) -> int:
        """The number of regular files in the plan."""
        entries = chain.from_iterable(self.groups.values())
        return sum(1 for entry in entries if entry.kind == "file")


_State = tuple[str, int, int, str | None]
"""A source path's kind, a file's size and mtime, and a symlink's target."""


@dataclass
class Checksums:
    """The comparison of every file of a copy with its source; `execute_plan` fills it."""

    replan: "Callable[[], CopyPlan]"
    """Plan the copy again, as the plan being compared was planned."""
    workers: int = 1
    """The files copied, and then read back, at once."""
    seen: dict[Path, _State | None] = field(default_factory=dict)
    """Each planned source path as it was before the copy; `None` when it was gone."""
    digests: dict[Path, str] = field(default_factory=dict)
    """The `sha256:<hex>` of each file as it was read from the source, by its path in the copy."""
    links: int = 0
    """The symlinks compared."""
    problems: list[str] = field(default_factory=list)
    """One line for each difference, and for each path that changed in the source."""


def keep_checksum_list(plan: CopyPlan) -> CopyPlan:
    """Keep the list an earlier promotion wrote, under a name the new list leaves free.

    It may be the only evidence of a file damaged since it was written.

    Parameters
    ----------
    plan : CopyPlan
        The plan.

    Returns
    -------
    CopyPlan
        The plan, with that list copied as `promote-sha256.<n>.txt`.
    """
    taken = {entry.relative for entry in plan.entries}
    stem, suffix = os.path.splitext(CHECKSUMS_NAME)
    names = (Path(f"{stem}.{n}{suffix}") for n in count(1))
    free = next(name for name in names if name not in taken)
    groups = {
        group: tuple(
            replace(e, copy_as=free)
            if e.relative == Path(CHECKSUMS_NAME) and e.kind != "dir"
            else e
            for e in entries
        )
        for group, entries in plan.groups.items()
    }
    return replace(plan, groups=groups)


def _state(root: Path, entry: Entry) -> _State | None:
    """Give what tells whether a planned source path changed, or `None` when it is gone.

    A file is followed, so a symlinked product has its target's size and mtime.
    """
    path = root / entry.relative
    try:
        info = path.lstat()
        target = os.readlink(path) if stat.S_ISLNK(info.st_mode) else None
        if entry.kind != "file":
            return entry.kind, 0, 0, target
        info = path.stat()
    except (FileNotFoundError, NotADirectoryError):
        return None
    return entry.kind, info.st_size, info.st_mtime_ns, target


def source_changes(root: Path, checksums: Checksums) -> list[str]:
    """List the source again and name what differs from before the copy.

    Parameters
    ----------
    root : Path
        The source run.
    checksums : Checksums
        The comparison, with the source as it was.

    Returns
    -------
    list[str]
        One line for each path that is new, gone or changed; one line when the
        source cannot be listed or looked at.
    """
    try:
        now = {e.relative: _state(root, e) for e in checksums.replan().entries}
    except (CstarError, OSError) as ex:
        return [f"the source cannot be looked at again: {ex}"]

    problems = []
    for relative in sorted({*checksums.seen, *now}):
        before, after = checksums.seen.get(relative), now.get(relative)
        if relative not in checksums.seen:
            problems.append(f"{relative}: new in the source")
        elif before is None or after is None:
            problems.append(f"{relative}: gone from the source")
        elif before != after:
            problems.append(f"{relative}: changed in the source")
    return problems


def _entry(root: Path, relative: Path) -> Entry | None:
    """Describe one path of a run without following it.

    Parameters
    ----------
    root : Path
        The run root.
    relative : Path
        The path, relative to the run root.

    Returns
    -------
    Entry | None
        The entry, or `None` when the path does not exist or is neither a regular
        file, a symlink nor a directory (a fifo or socket cannot be copied).
    """
    try:
        info = (root / relative).lstat()
    except (FileNotFoundError, NotADirectoryError):
        return None

    if stat.S_ISLNK(info.st_mode):
        return Entry(relative, 0, "link")
    if stat.S_ISDIR(info.st_mode):
        return Entry(relative, 0, "dir")
    if stat.S_ISREG(info.st_mode):
        return Entry(relative, info.st_size, "file")

    log.debug("Skipping %s: not a regular file", root / relative)
    return None


def _unlisted(error: OSError) -> None:
    """Refuse to take a directory that cannot be listed for an empty one.

    Parameters
    ----------
    error : OSError
        What listing it raised.

    Raises
    ------
    CstarError
        Unless the directory is gone, which leaves nothing to list.
    """
    if isinstance(error, FileNotFoundError | NotADirectoryError):
        return
    msg = f"Cannot list the directory {error.filename}: {error.strerror}."
    raise CstarError(msg) from error


def _matching(directory: Path, pattern: str) -> list[str]:
    """Give the sorted names in a directory that match a glob; see `_unlisted`."""
    try:
        names = os.listdir(directory)
    except OSError as ex:
        _unlisted(ex)
        return []
    return sorted(name for name in names if fnmatchcase(name, pattern))


def _tree(root: Path, relative: Path) -> "Iterator[Entry]":
    """List a path of a run and everything under it, never following a symlink.

    Parameters
    ----------
    root : Path
        The run root.
    relative : Path
        The path to list, relative to the run root; `.` for the whole run (which
        is not listed itself).

    Yields
    ------
    Entry
        The path (unless it is the run root) and each descendant, in a stable order.
    """
    top = _entry(root, relative)
    if relative == Path() and root.is_dir():
        # the root is given by the user, and may be a symlink to the run
        top = Entry(relative, 0, "dir")
    if top is None:
        return
    if relative != Path():
        yield top
    if top.kind != "dir":
        return

    for dirpath, dirnames, filenames in os.walk(
        root / relative, onerror=_unlisted, followlinks=False
    ):
        here = Path(dirpath).relative_to(root)
        dirnames.sort()
        filenames.sort()
        for name in list(dirnames):
            child = _entry(root, here / name)
            if child is None:
                dirnames.remove(name)
                continue
            if child.kind == "link":
                dirnames.remove(name)
            yield child
        for name in filenames:
            if (child := _entry(root, here / name)) is None:
                continue
            if child.kind == "dir":
                # `os.walk` could not read its type, and does not walk it
                msg = f"Cannot list the directory {root / child.relative}."
                raise CstarError(msg)
            yield child


def _take(seen: set[Path], entries: "Iterable[Entry]") -> tuple[Entry, ...]:
    """Keep the entries no earlier group planned, and mark them planned.

    Parameters
    ----------
    seen : set[Path]
        The paths already planned; updated.
    entries : Iterable[Entry]
        The candidate entries.

    Returns
    -------
    tuple[Entry, ...]
    """
    taken: list[Entry] = []
    for entry in entries:
        if entry.relative not in seen:
            seen.add(entry.relative)
            taken.append(entry)
    return tuple(taken)


def _within(root: Path, name: str, *, base: Path = Path()) -> Path:
    """Resolve a relative path the manifest or a step record holds, lexically.

    Parameters
    ----------
    root : Path
        The run root, for the message.
    name : str
        The path as recorded.
    base : Path
        The directory it is relative to, relative to the run root.

    Returns
    -------
    Path
        The path relative to the run root, with `.` and `..` folded.

    Raises
    ------
    CstarError
        If the path is absolute or leaves the run directory.
    """
    path = Path(os.path.normpath(base / name))
    if path.is_absolute() or path.parts[:1] == ("..",):
        msg = f"The path {name!r} the run records leaves the run directory {root}."
        raise CstarError(msg)
    return path


def _artifacts(root: Path, manifest: "RunManifest") -> "Iterator[Entry]":
    """List the small files that describe a run.

    Parameters
    ----------
    root : Path
        The run root.
    manifest : RunManifest
        The run's manifest.

    Yields
    ------
    Entry
    """
    names = [RUN_MANIFEST_NAME]
    # every plan, a 0.17 `.yml` the `.yaml` replaced included: a copy leaves none behind
    for pattern in (*TRANSFORMED_WORKPLAN_GLOBS, *_LEGACY_GLOBS):
        names += _matching(root, pattern)
    for relative in (Path(name) for name in names):
        if (entry := _entry(root, relative)) is not None:
            yield entry
    yield from _tree(root, Path(ATTEMPTS_DIR_NAME))

    for step in manifest.steps:
        working = _within(root, step.working_dir)
        fs = RomsFileSystemManager(root / working)
        for name in (STEP_RECORD_NAME, STEP_PROGRESS_NAME):
            if (entry := _entry(root, working / name)) is not None:
                yield entry
        yield from _tree(root, working / fs.logs_dir.relative_to(fs.root_dir))
        work = working / fs.run_dir.relative_to(fs.root_dir)
        for pattern in _WORK_GLOBS:
            for name in _matching(root / work, pattern):
                if (entry := _entry(root, work / name)) is not None:
                    yield entry


def _products(
    root: Path, working: Path, paths: "Iterable[str]", missing: list[Path]
) -> "Iterator[Entry]":
    """List the products a step recorded, as the files they are.

    Parameters
    ----------
    root : Path
        The run root.
    working : Path
        The step's working directory, relative to the run root.
    paths : Iterable[str]
        The recorded product paths, relative to the step's working directory.
    missing : list[Path]
        Collects the products that are not on disk; updated.

    Yields
    ------
    Entry
        One entry of kind `file` for each product; a symlinked product has the
        size of its target, since the copy follows it.
    """
    for name in paths:
        relative = _within(root, name, base=working)
        found = _entry(root, relative)
        if found is not None and found.kind == "link":
            try:
                info = (root / relative).stat()
            except OSError:
                found = None
            else:
                found = Entry(relative, info.st_size, "file")
                if stat.S_ISDIR(info.st_mode):
                    found = Entry(relative, 0, "dir")
        if found is None:
            missing.append(relative)
        elif found.kind == "dir":
            log.debug("Skipping product %s: a directory", root / relative)
        else:
            yield found


def _extras(
    root: Path, manifest: "RunManifest", include: "Collection[Include]"
) -> "Iterator[Entry]":
    """List the large extras a plan includes.

    Parameters
    ----------
    root : Path
        The run root.
    manifest : RunManifest
        The run's manifest.
    include : Collection[Include]
        The extras asked for.

    Yields
    ------
    Entry
    """
    if Include.all in include:
        yield from _tree(root, Path())
        return

    for step in manifest.steps:
        working = _within(root, step.working_dir)
        fs = RomsFileSystemManager(root / working)
        wanted: list[Path] = []
        if Include.builds in include:
            wanted += [fs.compile_time_code_dir, fs.runtime_code_dir, fs.codebases_dir]
        if Include.temp_output in include:
            wanted.append(fs.temp_output_dir)
        for directory in wanted:
            yield from _tree(root, working / directory.relative_to(fs.root_dir))


def plan_promotion(
    root: Path, manifest: "RunManifest", *, include: "Collection[Include]" = ()
) -> CopyPlan:
    """Plan the copy of a run: its small artifacts, its recorded products and the extras asked for.

    Nothing is written, no file's contents are read, and each planned path is
    stat'ed once. Only `attempts/`, each step's `logs/` and the extras asked for
    are walked.

    Parameters
    ----------
    root : Path
        The run root.
    manifest : RunManifest
        The run's manifest, with its step records folded in (`fold_step_records`).
    include : Collection[Include]
        The large extras to include; `Include.all` makes the others redundant.

    Returns
    -------
    CopyPlan

    Raises
    ------
    CstarError
        If the manifest names a step directory or a product outside the run, or
        a directory to be listed cannot be.
    """
    root = root.absolute()
    seen: set[Path] = set()
    groups: dict[str, tuple[Entry, ...]] = {
        GROUP_ARTIFACTS: _take(seen, _artifacts(root, manifest))
    }
    missing: list[Path] = []
    directories: dict[Path, None] = {}

    for step in manifest.steps:
        working = _within(root, step.working_dir)
        if working != Path():
            directories[working] = None
        if step.record is not None:
            paths = (product.path for product in step.record.products)
            groups[product_group(step.name)] = _take(
                seen, _products(root, working, paths, missing)
            )

    if extras := _take(seen, _extras(root, manifest, include)):
        groups[GROUP_EXTRAS] = extras

    plan = CopyPlan(root, groups, tuple(missing), tuple(directories))
    log.debug(
        "Planned %d files (%d bytes) of %s; %d recorded products missing",
        plan.file_count,
        plan.total_bytes,
        root,
        len(missing),
    )
    return plan


def destination_state(destination: Path, *, uuid: str) -> DestinationState:
    """Find out what a promotion's destination holds.

    Parameters
    ----------
    destination : Path
        The path the run would be promoted to.
    uuid : str
        The uuid of the run's manifest.

    Returns
    -------
    DestinationState
    """
    if not os.path.lexists(destination):
        return DestinationState.free

    try:
        found = read_run_manifest(destination)
    except (CstarError, OSError):
        found = None
    if found is None:
        return DestinationState.occupied
    if found.id != uuid:
        return DestinationState.other_run
    if destination.is_symlink():
        return DestinationState.link_to_run
    return DestinationState.promoted


def staging_dir(destination: Path) -> Path:
    """Name the directory a promotion copies into before renaming it to its destination.

    Parameters
    ----------
    destination : Path
        The path the run is promoted to.

    Returns
    -------
    Path
        A sibling of `destination`, so the rename never crosses a file system.
    """
    return destination.parent / f".{destination.name}.promoting"


def _link_text(plan: CopyPlan, entry: Entry) -> str:
    """Give the text a copied symlink should hold.

    A link into the source, absolute or relative, ends up relative to the same
    path in the copy, so the copy stays self-contained once the source is gone.
    A relative link that climbs out of the source becomes absolute, naming the
    file it reached from the source (the copy sits elsewhere, so the text would
    resolve to something else); any other absolute link keeps its text.

    Parameters
    ----------
    plan : CopyPlan
        The plan being executed.
    entry : Entry
        The symlink's entry.

    Returns
    -------
    str
    """
    text = os.readlink(plan.source / entry.relative)
    prefixes = {os.path.normpath(plan.source), os.path.normpath(plan.source.resolve())}

    if not os.path.isabs(text):
        here = os.path.dirname(plan.source / entry.relative)
        target = os.path.normpath(os.path.join(here, text))
        if any(_is_under(target, prefix) for prefix in prefixes):
            return text
        return target

    target = os.path.normpath(text)
    for prefix in prefixes:
        if _is_under(target, prefix):
            below = os.path.relpath(target, prefix)
            return os.path.relpath(below, entry.relative.parent)
    return text


def _is_under(path: str, prefix: str) -> bool:
    """Whether a normalized path is a directory or a path inside it."""
    return path == prefix or path.startswith(prefix + os.sep)


def _copy_into(
    plan: CopyPlan, staging: Path, checksums: Checksums | None = None
) -> int:
    """Copy a plan's entries under a directory.

    Parameters
    ----------
    plan : CopyPlan
        The plan to copy.
    staging : Path
        The directory to copy into; it exists.
    checksums : Checksums | None
        When given, the files are hashed as they are copied, `checksums.workers`
        at once, after every directory and link is made.

    Returns
    -------
    int
        The bytes of the files copied.
    """
    for directory in plan.directories:
        (staging / directory).mkdir(parents=True, exist_ok=True)

    copied = 0
    hashed: list[Entry] = []
    for entry in plan.entries:
        source, target = plan.source / entry.relative, staging / entry.target
        if entry.kind == "dir":
            target.mkdir(parents=True, exist_ok=True)
            continue

        target.parent.mkdir(parents=True, exist_ok=True)
        if entry.kind == "link":
            try:
                target.symlink_to(_link_text(plan, entry))
            except FileNotFoundError:
                if checksums is None or os.path.lexists(source):
                    raise
                checksums.problems.append(f"{entry.relative}: gone from the source")
        else:
            if checksums is None:
                _copy_file(source, target)
            else:
                hashed.append(entry)
            copied += entry.size_bytes

    if checksums is not None:

        def copy(entry: Entry, stop: threading.Event) -> str | None:
            source = plan.source / entry.relative
            digest = hashlib.sha256()
            try:
                _copy_file(source, staging / entry.target, digest, stop)
            except FileNotFoundError:
                if source.exists():
                    raise
                return None
            return f"{SHA256_SCHEME}:{digest.hexdigest()}"

        digests = _in_threads(checksums.workers, copy, hashed)
        for entry, digest in zip(hashed, digests, strict=True):
            if digest is None:
                checksums.problems.append(f"{entry.relative}: gone from the source")
            else:
                checksums.digests[entry.target] = digest
    return copied


class _Stopped(Exception):
    """A thread gave up its file because another failed, or the user interrupted."""


def _blocks(file: t.BinaryIO, stop: threading.Event | None) -> "Iterator[bytes]":
    """Read a file in blocks, giving up between two of them once `stop` is set."""
    while stop is None or not stop.is_set():
        if not (block := file.read(_COPY_BLOCK_BYTES)):
            return
        yield block
    raise _Stopped


def _copy_file(
    source: Path,
    target: Path,
    digest: "hashlib._Hash | None" = None,
    stop: threading.Event | None = None,
) -> None:
    """Copy a file's content in large blocks, then its metadata, as `shutil.copy2` does.

    `shutil.copy2` goes through `sendfile` on Linux, which GPFS serves at a
    fraction of the speed of buffered reads and writes of `_COPY_BLOCK_BYTES`.

    Parameters
    ----------
    source : Path
        The file to copy; a symlink is followed.
    target : Path
        The path of the copy; it is overwritten.
    digest : hashlib._Hash | None
        When given, it is updated with every block read, and the copy is flushed
        to the file system (and, on Linux, dropped from the page cache) so that
        reading it back asks the file system for it.
    stop : threading.Event | None
        With `digest`, checked between blocks; once set the copy is given up.
    """
    with source.open("rb") as src, target.open("wb") as dst:
        if digest is None:
            shutil.copyfileobj(src, dst, length=_COPY_BLOCK_BYTES)
        else:
            for block in _blocks(src, stop):
                digest.update(block)
                dst.write(block)
            dst.flush()
            os.fsync(dst.fileno())
            if sys.platform == "linux":
                os.posix_fadvise(dst.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
    shutil.copystat(source, target)


_I = t.TypeVar("_I")
_T = t.TypeVar("_T")


def _in_threads(
    workers: int,
    function: "Callable[[_I, threading.Event], _T]",
    items: "Iterable[_I]",
) -> "list[_T]":
    """Call a function on each item, `workers` at once, keeping the order.

    On the first exception, or an interrupt, the event the calls are given is
    set: those running give up at their next block, those not started do
    nothing, and the exception is raised once all have ended.
    """
    stop = threading.Event()

    def guarded(item: _I) -> _T:
        if stop.is_set():
            raise _Stopped
        try:
            return function(item, stop)
        except BaseException:
            stop.set()
            raise

    pool = ThreadPoolExecutor(max_workers=workers)
    try:
        futures = [pool.submit(guarded, item) for item in items]
        for future in as_completed(futures):
            error = future.exception()
            if error is not None and not isinstance(error, _Stopped):
                raise error
        return [future.result() for future in futures]
    finally:
        stop.set()
        pool.shutdown(cancel_futures=True)


def _compare(plan: CopyPlan, staging: Path, checksums: Checksums) -> None:
    """Read the copy back, then look at the source again, collecting the problems.

    Parameters
    ----------
    plan : CopyPlan
        The plan that was copied.
    staging : Path
        The copy.
    checksums : Checksums
        The source as it was, and the hashes of what was read from it; its
        problems and links are updated.
    """
    links = [entry for entry in plan.entries if entry.kind == "link"]
    checksums.links = len(links)
    for entry in links:
        try:
            if os.readlink(staging / entry.target) != _link_text(plan, entry):
                checksums.problems.append(
                    f"{entry.target}: the link differs from the source's"
                )
        except OSError as ex:
            checksums.problems.append(f"{entry.target}: cannot be compared: {ex}")

    def read_back(relative: Path, stop: threading.Event) -> str | None:
        digest = hashlib.sha256()
        try:
            with (staging / relative).open("rb") as file:
                for block in _blocks(file, stop):
                    digest.update(block)
        except OSError as ex:
            return f"{relative}: cannot be read back: {ex}"
        if f"{SHA256_SCHEME}:{digest.hexdigest()}" != checksums.digests[relative]:
            return f"{relative}: the copy differs from the source"
        return None

    found = _in_threads(checksums.workers, read_back, checksums.digests)
    checksums.problems += [problem for problem in found if problem]

    # last, so that a change at any time during the copy or the read-back shows
    checksums.problems += source_changes(plan.source, checksums)
    checksums.problems = list(dict.fromkeys(checksums.problems))


def _checksum_line(relative: Path, digest: str) -> bytes:
    """Format one line of the list as `sha256sum` writes it."""
    name = os.fsencode(relative.as_posix())
    escaped = name.replace(b"\\", b"\\\\").replace(b"\n", b"\\n").replace(b"\r", b"\\r")
    mark = b"\\" if escaped != name else b""
    hexdigest = digest.removeprefix(f"{SHA256_SCHEME}:").encode()
    return mark + hexdigest + b"  " + escaped + b"\n"


def write_checksums(
    destination: Path, checksums: Checksums, *, rewritten: "Iterable[Path]" = ()
) -> Path:
    """Write the list of a compared copy's hashes at its root.

    Parameters
    ----------
    destination : Path
        The copy.
    checksums : Checksums
        The comparison, which found no problem.
    rewritten : Iterable[Path]
        The files, relative to the copy, that may have been written since the
        comparison: those that exist are hashed, so the list describes the copy.

    Returns
    -------
    Path
        The list.
    """
    digests = dict(checksums.digests)
    for relative in rewritten:
        if (path := destination / relative).is_file():
            with path.open("rb") as file:
                digest = hashlib.file_digest(file, SHA256_SCHEME)
            digests[relative] = f"{SHA256_SCHEME}:{digest.hexdigest()}"

    path = destination / CHECKSUMS_NAME
    partial = destination / f".{CHECKSUMS_NAME}.partial"
    try:
        partial.write_bytes(
            b"".join(
                _checksum_line(relative, digests[relative])
                for relative in sorted(digests, key=os.fsencode)
            )
        )
        os.replace(partial, path)
    finally:
        partial.unlink(missing_ok=True)
    return path


def execute_plan(
    plan: CopyPlan,
    destination: Path,
    *,
    replace_link: bool = False,
    checksums: Checksums | None = None,
) -> int:
    """Copy a plan to its destination, never overwriting.

    The copy is made in `staging_dir(destination)` and renamed into place, so an
    interrupted or failed copy leaves nothing at the destination, and removes
    its staging directory.

    Parameters
    ----------
    plan : CopyPlan
        The plan to copy.
    destination : Path
        The path of the copy, which must not exist.
    replace_link : bool
        Whether `destination` is a symlink the copy replaces; it is unlinked
        only after the copy succeeded.
    checksums : Checksums | None
        When given, every file is hashed as it is read for the copy, the copy is
        read back, and the source is listed again. What differs is collected
        in it, not raised, and the copy is still renamed into place.

    Returns
    -------
    int
        The bytes of the files copied.

    Raises
    ------
    CstarError
        If `destination` exists (and is not a symlink being replaced), its
        staging directory is left over from an earlier promotion, or the file
        system of `destination` has less free space than the plan's files.
    """
    if replace_link:
        if not destination.is_symlink():
            msg = f"Cannot replace {destination}: it is not a symlink."
            raise CstarError(msg)
    elif os.path.lexists(destination):
        msg = f"{destination} already exists; promote refuses to overwrite it."
        raise CstarError(msg)

    staging = staging_dir(destination)
    if os.path.lexists(staging):
        msg = (
            f"{staging} is left over from an earlier promotion of {destination}. "
            "Remove it and promote again."
        )
        raise CstarError(msg)

    destination.parent.mkdir(parents=True, exist_ok=True)
    free = shutil.disk_usage(destination.parent).free
    if free < plan.total_bytes:
        msg = (
            f"The copy needs {plan.total_bytes} bytes and {destination.parent} "
            f"has {free} free: short by {plan.total_bytes - free} bytes."
        )
        raise CstarError(msg)
    if checksums is not None:
        checksums.seen = {e.relative: _state(plan.source, e) for e in plan.entries}
    staging.mkdir()
    try:
        copied = _copy_into(plan, staging, checksums)
        if checksums is not None:
            # before the rename: the source may be named by the link it replaces
            _compare(plan, staging, checksums)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise

    previous = os.readlink(destination) if replace_link else None
    try:
        if previous is not None:
            destination.unlink()
        os.rename(staging, destination)
    except BaseException:
        if previous is not None and not os.path.lexists(destination):
            destination.symlink_to(previous)
        shutil.rmtree(staging, ignore_errors=True)
        raise

    log.debug(
        "Copied %d files (%d bytes) and %d other entries of %s to %s",
        plan.file_count,
        copied,
        len(plan.entries) - plan.file_count,
        plan.source,
        destination,
    )
    return copied


def link_run(destination: Path, root: Path) -> None:
    """Make a symlink at `destination` to a run, relative when both lie in the project home.

    Parameters
    ----------
    destination : Path
        The path of the link, which must not exist.
    root : Path
        The run root.

    Raises
    ------
    CstarError
        If `destination` exists.
    """
    if os.path.lexists(destination):
        msg = f"{destination} already exists; promote refuses to overwrite it."
        raise CstarError(msg)
    symlink_relative(destination, root, within=DirectoryManager.project_home())
    log.debug("Linked %s to %s", destination, root)


def remove_run(root: Path) -> None:
    """Remove a run directory.

    Parameters
    ----------
    root : Path
        The run root: a directory, not a symlink (the caller unlinks a linked run).

    Raises
    ------
    CstarError
        If `root` is not a directory, or is a symlink.
    """
    if root.is_symlink() or not root.is_dir():
        msg = f"Refusing to remove {root}: it is not a run directory."
        raise CstarError(msg)
    shutil.rmtree(root)
    log.debug("Removed %s", root)
