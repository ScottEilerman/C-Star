"""Pure generators and normalizers for recurring workplan shapes.

Each generator builds the `Step` objects (and any external `runs`) for one
shape -- time-chunked runs, a spin-up ramp, forge-then-run, an upscaling chain
-- without reading blueprints or touching the file system, so a UI can drive it
and show the result before anything is written. `normalize_legacy` rewrites
removed or path-based spellings of an existing workplan into their current
form and reports every rewrite.
"""

import copy
import itertools
import re
import typing as t
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from types import MappingProxyType

import yaml
from pydantic import Field, model_validator

from cstar.applications.ucla_roms.models import APP_NAME
from cstar.applications.ucla_roms.transforms import (
    ContinuanceDirective,
    NestingDirective,
)
from cstar.applications.ucla_roms_gpu.models import APP_NAME as GPU_APP_NAME
from cstar.base.utils import WALLTIME_RE, deep_merge
from cstar.orchestration.compute_environment import (
    KEY_CHAIN_SUBMISSION,
    ChainSubmission,
)
from cstar.orchestration.models import (
    BLUEPRINT_METADATA_FIELDS,
    KEY_SCHEDULER,
    ConfiguredBaseModel,
    DeferredBlueprintRef,
    InlineBlueprintRef,
    RunRef,
    Step,
    StepRef,
    Workplan,
)
from cstar.roms.outputs import RestartFile, restart_timestamp
from cstar.roms.precheck import is_whole_multiple

if t.TYPE_CHECKING:
    from cstar.applications.core import EmittedBlueprint

TIMESTAMP_FMT: t.Final[str] = "%Y-%m-%d %H:%M:%S"
"""The canonical timestamp form written into a `continue-from` directive."""

_LEGACY_OUTPUT_PATTERN: t.Final[re.Pattern[str]] = re.compile(
    r"/joined_output(?=[/;\s]|$)"
)
"""A `joined_output` path segment of the legacy output layout."""

_WORD_BREAKS: t.Final[re.Pattern[str]] = re.compile(r"[\W_]+")
"""A run of characters that separates the words of a step name."""

INLINE_APPLICATIONS: t.Final[frozenset[str]] = frozenset(
    {"nest_ic", "upscaler", "hello_world"}
)
"""Applications whose blueprint is fully described by a step's overrides."""

_UPSCALER: t.Final[str] = "upscaler"
"""The application name of the upscaler."""

_UPSCALE_LEVEL_APPLICATIONS: t.Final[tuple[str, ...]] = (APP_NAME, GPU_APP_NAME)
"""The applications an upscaling level may run."""

_NOT_YET_A_PARENT: t.Final[Mapping[str, str]] = MappingProxyType(
    {
        GPU_APP_NAME: (
            "re-running a roms-marbl-gpu parent with the upscaled CDR file as its "
            "`cdr_forcing` has not been tested"
        )
    }
)
"""Level applications that cannot run a parent level yet, with the reason.

Every level but the innermost is a parent: it is re-run as `<parent>_up` with
the upscaled CDR file as its `cdr_forcing`. Delete an entry once that
application is shown to read the file.
"""

_KEY_RUNTIME_PARAMS: t.Final[str] = "runtime_params"
_KEY_END_DATE: t.Final[str] = "end_date"
_KEY_CDR_FORCING: t.Final[str] = "cdr_forcing"
_KEY_NAMELIST_OVERRIDES: t.Final[str] = "namelist_overrides"
_KEY_BASIC_OUTPUT: t.Final[str] = "basic_output_settings"
_KEY_OUTPUT_PERIOD_RST: t.Final[str] = "output_period_rst"
_KEY_MONTHLY_RESTARTS: t.Final[str] = "monthly_restarts"
_KEY_WRT_FILE_RST: t.Final[str] = "wrt_file_rst"
_NRPF_PREFIX: t.Final[str] = "nrpf"
_KEY_NRPF_RST: t.Final[str] = "nrpf_rst"


class Generated(t.NamedTuple):
    """The result of a workplan-shape generator."""

    steps: list[Step]
    """The generated steps, in dependency order."""
    runs: dict[str, RunRef]
    """The external run aliases the steps reference."""


class StepSource(ConfiguredBaseModel):
    """Where a restart comes from: another step, or a fixed path."""

    step: str = Field(default="")
    """A local step name, or a `<step>@<alias>` token for a step of another run."""

    run_id: str = Field(default="")
    """The run-id to declare for the alias when `step` names an external alias."""

    path: str = Field(default="")
    """A fixed directory or file path; mutually exclusive with `step`."""

    timestamp: datetime | None = Field(default=None)
    """The restart to select instead of the latest in the source."""

    @model_validator(mode="after")
    def _one_source(self) -> "StepSource":
        """Require exactly one of `step` and `path`, and `run_id` only for an
        external step.
        """
        if bool(self.step) == bool(self.path):
            msg = "A restart source needs exactly one of `step` and `path`"
            raise ValueError(msg)
        if self.run_id and not (self.step and StepRef.parse(self.step).is_external):
            msg = "`run_id` is only meaningful when `step` names a step of another run"
            raise ValueError(msg)
        return self


class Change(ConfiguredBaseModel):
    """One rewrite made by `normalize_legacy`."""

    step: str
    """The name of the step that was rewritten."""
    field: str
    """The dotted path of the rewritten field within the step."""
    before: str
    """The value before the rewrite."""
    after: str
    """The value after the rewrite."""
    reason: str
    """Why the rewrite was made."""


Window: t.TypeAlias = tuple[datetime, datetime]
"""A half-open simulation window as `(start, end)`."""


def _require_span(start: datetime, end: datetime) -> None:
    """Reject a span that is empty or runs backwards."""
    if end <= start:
        msg = f"end ({end}) must be after start ({start})"
        raise ValueError(msg)


def month_windows(start: datetime, end: datetime) -> list[Window]:
    """Split a span at calendar-month boundaries.

    The first and last windows are partial when `start` or `end` is not on a
    month boundary; no empty window is produced.

    Parameters
    ----------
    start : datetime
        The start of the span.
    end : datetime
        The end of the span; must be after `start`.

    Returns
    -------
    list[tuple[datetime, datetime]]
    """
    _require_span(start, end)

    windows: list[Window] = []
    cursor = start
    while cursor < end:
        year, month = (
            (cursor.year + 1, 1)
            if cursor.month == 12
            else (cursor.year, cursor.month + 1)
        )
        boundary = datetime(year, month, 1, tzinfo=cursor.tzinfo)
        windows.append((cursor, min(boundary, end)))
        cursor = boundary
    return windows


def fixed_windows(start: datetime, end: datetime, length: timedelta) -> list[Window]:
    """Split a span into windows of a fixed length; the last may be shorter.

    Parameters
    ----------
    start : datetime
        The start of the span.
    end : datetime
        The end of the span; must be after `start`.
    length : timedelta
        The length of each window; must be positive.

    Returns
    -------
    list[tuple[datetime, datetime]]
    """
    _require_span(start, end)
    if length <= timedelta(0):
        msg = f"window length must be positive, got {length}"
        raise ValueError(msg)

    windows: list[Window] = []
    cursor = start
    while cursor < end:
        windows.append((cursor, min(cursor + length, end)))
        cursor += length
    return windows


def equal_windows(start: datetime, end: datetime, n: int) -> list[Window]:
    """Split a span into `n` windows of equal length.

    Parameters
    ----------
    start : datetime
        The start of the span.
    end : datetime
        The end of the span; must be after `start`.
    n : int
        The number of windows; must be positive.

    Returns
    -------
    list[tuple[datetime, datetime]]
    """
    _require_span(start, end)
    if n < 1:
        msg = f"the number of windows must be at least 1, got {n}"
        raise ValueError(msg)

    edges = [start + (end - start) * i // n for i in range(n)] + [end]
    if any(a >= b for a, b in itertools.pairwise(edges)):
        msg = f"cannot split {start} to {end} into {n} non-empty windows"
        raise ValueError(msg)
    return list(itertools.pairwise(edges))


def _source_directive(source: StepSource) -> dict[str, t.Any]:
    """Render a restart source as a `continue-from` directive config."""
    config: dict[str, t.Any] = (
        {ContinuanceDirective.KEY_STEP: str(StepRef.parse(source.step))}
        if source.step
        else {ContinuanceDirective.KEY_PATH: source.path}
    )
    if source.timestamp is not None:
        config[ContinuanceDirective.KEY_TIMESTAMP] = source.timestamp.strftime(
            TIMESTAMP_FMT
        )
    return config


def _chunk_names(prefix: str, count: int) -> list[str]:
    """Name the `count` steps of a chunk chain `<prefix>-NN`, zero-padded."""
    width = max(2, len(str(count)))
    return [f"{prefix}-{i:0{width}d}" for i in range(1, count + 1)]


def _adopt_source(
    source: StepSource, depends_on: Sequence[str]
) -> tuple[list[str], dict[str, RunRef]]:
    """Add the step a restart source names to `depends_on`.

    Returns the dependencies, and the run alias to declare when the source is
    a step of another run.
    """
    deps = list(depends_on)
    runs: dict[str, RunRef] = {}
    if source.step:
        ref = StepRef.parse(source.step)
        if ref.is_external and source.run_id:
            runs[ref.run] = RunRef(run_id=source.run_id)
        if str(ref) not in deps:
            deps.append(str(ref))
    return deps, runs


def _chain(
    base: Step,
    windows: Sequence[Window],
    extras: Sequence[Mapping[str, t.Any]],
    *,
    prefix: str,
    first_source: StepSource | None,
    walltime: str | Callable[[datetime, datetime], str] | None,
    restart_cadence: Mapping[str, t.Any] | None,
    chain_directive: bool,
    chain_submission: ChainSubmission | None = None,
) -> Generated:
    """Build one chained step per window; shared by `chunk_steps` and `spinup_ramp`.

    Parameters
    ----------
    base : Step
        The step the chunks are derived from.
    windows : Sequence[tuple[datetime, datetime]]
        The `(start, end)` of each chunk; only the end is written.
    extras : Sequence[Mapping[str, Any]]
        Per-window blueprint overrides merged on top of the base overrides.
    prefix : str
        The step name prefix.
    first_source : StepSource | None
        Where the first chunk continues from.
    walltime : str | Callable[[datetime, datetime], str] | None
        The SLURM max walltime, or a function of the window.
    restart_cadence : Mapping[str, Any] | None
        `basic_output_settings` namelist overrides applied to every chunk.
    chain_directive : bool
        Whether to chain chunks with `continue-from` directives as well as
        `depends_on`.
    chain_submission : ChainSubmission | None
        When set, written as `chain_submission` into every segment's scheduler
        overrides (the first included); unset writes nothing.

    Returns
    -------
    Generated
    """
    if not windows:
        msg = "at least one window is required"
        raise ValueError(msg)
    if not prefix.strip():
        msg = "the step name prefix must not be empty"
        raise ValueError(msg)
    if first_source is not None and not chain_directive:
        msg = "a first restart source needs `chain_directive=True`"
        raise ValueError(msg)

    names = _chunk_names(prefix, len(windows))
    cont_key = ContinuanceDirective.key()

    first_deps, runs = (
        _adopt_source(first_source, base.depends_on)
        if first_source is not None
        else (list(base.depends_on), {})
    )

    steps: list[Step] = []
    for i, ((start, end), extra) in enumerate(zip(windows, extras, strict=True)):
        overrides = deep_merge(
            base.blueprint_overrides,
            {_KEY_RUNTIME_PARAMS: {_KEY_END_DATE: end}},
        )
        if restart_cadence:
            overrides = deep_merge(
                overrides,
                {_KEY_NAMELIST_OVERRIDES: {_KEY_BASIC_OUTPUT: dict(restart_cadence)}},
            )
        overrides = deep_merge(overrides, dict(extra))

        compute = base.compute_overrides
        if walltime is not None:
            wt = walltime(start, end) if callable(walltime) else walltime
            if not re.fullmatch(WALLTIME_RE, wt):
                msg = (
                    f"walltime {wt!r} for window {start} to {end} does not match "
                    "the SLURM walltime format (e.g. 03:00:00 or 1-12:00:00)"
                )
                raise ValueError(msg)
            compute = deep_merge(compute, {KEY_SCHEDULER: {"max_walltime": wt}})
        if chain_submission is not None:
            compute = deep_merge(
                compute, {KEY_SCHEDULER: {KEY_CHAIN_SUBMISSION: chain_submission}}
            )

        directives = copy.deepcopy(base.directives)
        if chain_directive:
            if i > 0:
                directives[cont_key] = {ContinuanceDirective.KEY_STEP: names[i - 1]}
            elif first_source is not None:
                directives[cont_key] = _source_directive(first_source)

        steps.append(
            Step(
                name=names[i],
                application=base.application,
                blueprint=base.blueprint_path,
                depends_on=first_deps if i == 0 else [names[i - 1]],
                blueprint_overrides=overrides,
                compute_overrides=copy.deepcopy(compute),
                workflow_overrides=copy.deepcopy(base.workflow_overrides),
                directives=directives,
            )
        )

    return Generated(steps=steps, runs=runs)


def _segment_restart_overrides(
    window: Window, segment_restarts: Mapping[str, Mapping[str, float]]
) -> dict[str, t.Any]:
    """The namelist overrides that make one chunk restart at its end alone.

    Restarts are on, the restart period is the chunk's length, with
    `monthly_restarts` off, and each named `nrpf` key is the chunk's length over
    its stream's output period: one file per chunk, which divides the restart
    period.
    """
    start, end = window
    seconds = (end - start).total_seconds()
    if seconds != int(seconds):
        msg = (
            f"the window {start} to {end} is not a whole number of seconds, "
            "and a run stops at its last whole second, before such a restart"
        )
        raise ValueError(msg)
    groups: dict[str, dict[str, t.Any]] = {
        _KEY_BASIC_OUTPUT: {
            _KEY_WRT_FILE_RST: True,
            _KEY_OUTPUT_PERIOD_RST: seconds,
            _KEY_MONTHLY_RESTARTS: False,
        }
    }
    for group, periods in segment_restarts.items():
        settings = groups.setdefault(group, {})
        for key, period in periods.items():
            if not key.startswith(_NRPF_PREFIX) or key == _KEY_NRPF_RST:
                msg = (
                    "`segment_restarts` sets the records per file (`nrpf`) of "
                    f"output streams only, not {group}.{key}"
                )
                raise ValueError(msg)
            if (
                period <= 0
                or period > seconds
                or not is_whole_multiple(seconds, period)
            ):
                msg = (
                    f"{group}.{key}: the output period ({period} s) must be "
                    f"positive and divide the window {start} to {end} "
                    f"({seconds} s), or no number of records per file lets "
                    "the chunk restart at its end"
                )
                raise ValueError(msg)
            settings[key] = round(seconds / period)
    return {_KEY_NAMELIST_OVERRIDES: groups}


def chunk_steps(
    base: Step,
    windows: Sequence[Window],
    *,
    prefix: str,
    first_source: StepSource | None = None,
    walltime: str | Callable[[datetime, datetime], str] | None = None,
    restart_cadence: Mapping[str, t.Any] | None = None,
    chain_directive: bool = True,
    chain_submission: ChainSubmission | None = None,
    segment_restarts: Mapping[str, Mapping[str, float]] | None = None,
) -> Generated:
    """Split one run into chained steps, one per time window.

    Each chunk overrides `runtime_params.end_date`, and the output namelist
    settings that `restart_cadence` or `segment_restarts` give; the start of a
    chunk comes from the restart of the previous one. The blueprint file is
    never read.

    Parameters
    ----------
    base : Step
        The step the chunks are derived from.
    windows : Sequence[tuple[datetime, datetime]]
        The `(start, end)` of each chunk.
    prefix : str
        The step name prefix; chunk `i` is named `<prefix>-<i>`, zero-padded.
    first_source : StepSource | None
        Where the first chunk continues from; by default it starts from the
        blueprint's own initial conditions.
    walltime : str | Callable[[datetime, datetime], str] | None
        The SLURM max walltime of every chunk, or a function of its window.
    restart_cadence : Mapping[str, Any] | None
        `basic_output_settings` namelist overrides applied to every chunk.
    chain_directive : bool
        Chain chunks with `continue-from` directives as well as `depends_on`;
        `False` for applications without directives.
    chain_submission : ChainSubmission | None
        Written into every chunk's scheduler overrides when set.
    segment_restarts : Mapping[str, Mapping[str, float]] | None
        Restart each chunk at its end without `monthly_restarts`, for a model
        that has no calendar restarts (`ucla_roms_gpu`): every chunk turns
        restarts on, sets `output_period_rst` to its own length and turns
        `monthly_restarts` off. Each `{group: {nrpf key: output period in s}}`
        entry sets that `nrpf` to the chunk's length over the period, one file
        per chunk; name every output stream the run writes, with the output
        period its blueprint gives, since each must divide the restart period.
        `{}` sets the restart period alone. A key that is not an `nrpf` key, or
        a period that does not divide a chunk's length, raises. Not with
        `restart_cadence`. The restart lands on a chunk's end only when the
        first window starts where the run does (the blueprint's `start_date`,
        or the restart of `first_source`) and the model's time step divides
        every chunk's length; only a `first_source` timestamp other than the
        first window's start, and a window that is not a whole number of
        seconds, raise here.

    Returns
    -------
    Generated
    """
    if segment_restarts is not None and restart_cadence is not None:
        msg = "give `restart_cadence` or `segment_restarts`, not both"
        raise ValueError(msg)
    if (
        segment_restarts is not None
        and windows
        and first_source is not None
        and first_source.timestamp is not None
        and first_source.timestamp != windows[0][0]
    ):
        msg = (
            f"the first window starts at {windows[0][0]}, not at the restart "
            f"it continues from ({first_source.timestamp}), so its restart "
            "would not land at its end"
        )
        raise ValueError(msg)
    extras = (
        [_segment_restart_overrides(w, segment_restarts) for w in windows]
        if segment_restarts is not None
        else [{} for _ in windows]
    )
    return _chain(
        base,
        windows,
        extras,
        prefix=prefix,
        first_source=first_source,
        walltime=walltime,
        restart_cadence=restart_cadence,
        chain_directive=chain_directive,
        chain_submission=chain_submission,
    )


def spinup_ramp(
    base: Step,
    ramp: Sequence[tuple[timedelta, float]],
    *,
    start: datetime,
    prefix: str,
    first_source: StepSource | None = None,
    restart_cadence: Mapping[str, t.Any] | None = None,
    chain_submission: ChainSubmission | None = None,
) -> Generated:
    """Chain a spin-up whose time step grows from one segment to the next.

    Parameters
    ----------
    base : Step
        The step the segments are derived from.
    ramp : Sequence[tuple[timedelta, float]]
        The `(duration, dt)` of each segment, in order.
    start : datetime
        The start of the first segment; later segments follow consecutively.
    prefix : str
        The step name prefix.
    first_source : StepSource | None
        Where the first segment continues from.
    restart_cadence : Mapping[str, Any] | None
        `basic_output_settings` namelist overrides applied to every segment.
    chain_submission : ChainSubmission | None
        Written into every segment's scheduler overrides when set.

    Returns
    -------
    Generated
    """
    if any(duration <= timedelta(0) for duration, _ in ramp):
        msg = "every ramp duration must be positive"
        raise ValueError(msg)

    windows: list[Window] = []
    cursor = start
    for duration, _ in ramp:
        windows.append((cursor, cursor + duration))
        cursor += duration

    return _chain(
        base,
        windows,
        [{_KEY_NAMELIST_OVERRIDES: {"time_stepping": {"dt": dt}}} for _, dt in ramp],
        prefix=prefix,
        first_source=first_source,
        walltime=None,
        restart_cadence=restart_cadence,
        chain_directive=True,
        chain_submission=chain_submission,
    )


def forge_then_run(
    forge_blueprint: Path,
    emitted: "EmittedBlueprint",
    *,
    names: tuple[str, str] = ("forge", APP_NAME),
) -> Generated:
    """Generate a forge step followed by the run of the blueprint it emits.

    Parameters
    ----------
    forge_blueprint : Path
        The forge blueprint file.
    emitted : EmittedBlueprint
        The blueprint the forge step publishes.
    names : tuple[str, str]
        The names of the forge and run steps.

    Returns
    -------
    Generated
    """
    forge_name, run_name = names
    forge_step = Step(
        name=forge_name,
        application="forge",
        blueprint=str(forge_blueprint.expanduser().resolve()),
    )
    run_step = Step(
        name=run_name,
        application=emitted.application,
        depends_on=[forge_name],
        blueprint=DeferredBlueprintRef(from_step=forge_name, filename=emitted.filename),
        # a deferred blueprint cannot be inspected at submit time; size the step
        # from the emitted blueprint's partitioning
        compute_overrides={KEY_SCHEDULER: emitted.compute_needs.scheduler_overrides()},
    )
    return Generated(steps=[forge_step, run_step], runs={})


BlueprintSource: t.TypeAlias = Path | str | DeferredBlueprintRef | InlineBlueprintRef
"""What a `Step` accepts as its blueprint."""


@dataclass(frozen=True)
class _Level:
    """One grid level of an upscaling chain: its steps and what to call it."""

    name: str
    """The step's own name, or the prefix of its chunk chain."""
    steps: tuple[Step, ...]
    """The step, or the chunks of the chain in order."""
    chunked: bool
    """Whether `steps` is a chunk chain, even of one chunk."""


def _end_date(step: Step) -> datetime:
    """Return the `runtime_params.end_date` a step overrides."""
    params = t.cast(
        "Mapping[str, t.Any]", step.blueprint_overrides[_KEY_RUNTIME_PARAMS]
    )
    return t.cast("datetime", params[_KEY_END_DATE])


def _as_level(item: Step | Sequence[Step]) -> _Level:
    """Normalize one entry of `upscale_chain`'s levels, refusing a malformed chain."""
    if isinstance(item, Step):
        return _Level(name=item.name, steps=(item,), chunked=False)

    steps = tuple(item)
    if not steps:
        msg = "A level given as a sequence of chunks must not be empty"
        raise ValueError(msg)
    names = [s.name for s in steps]
    prefix, sep, _ = names[0].rpartition("-")
    expected = _chunk_names(prefix, len(steps))
    if not (sep and prefix) or names != expected:
        msg = (
            f"Chunk chain {names} is not one `chunk_steps` chain: its names must be "
            f"<prefix>-NN in order, e.g. {_chunk_names('prefix', len(steps))}; "
            f"for prefix {prefix!r} they would be {expected}"
        )
        raise ValueError(msg)

    cont_key = ContinuanceDirective.key()
    for previous, step in itertools.pairwise(steps):
        cont = step.directives.get(cont_key)
        source = (
            cont.get(ContinuanceDirective.KEY_STEP)
            if isinstance(cont, Mapping)
            else None
        )
        if source != previous.name:
            msg = (
                f"Chunk {step.name!r} of level {prefix!r} must continue from "
                f"{previous.name!r} (a `{cont_key}` directive naming it); "
                f"it continues from {source!r}"
            )
            raise ValueError(msg)
    for step in steps:
        params = step.blueprint_overrides.get(_KEY_RUNTIME_PARAMS)
        if not (isinstance(params, Mapping) and _KEY_END_DATE in params):
            msg = (
                f"Chunk {step.name!r} of level {prefix!r} must override "
                f"`{_KEY_RUNTIME_PARAMS}.{_KEY_END_DATE}`"
            )
            raise ValueError(msg)
    return _Level(name=prefix, steps=steps, chunked=True)


def _check_unchunked(levels: Sequence[Step]) -> None:
    """Refuse levels that look like time chunks of one run."""
    by_name = {step.name: step for step in levels}
    for step in levels:
        cont = step.directives.get(ContinuanceDirective.key())
        source = (
            by_name.get(str(cont.get(ContinuanceDirective.KEY_STEP, "")))
            if isinstance(cont, Mapping)
            else None
        )
        if source is not None and source.blueprint_path == step.blueprint_path:
            msg = (
                f"Level {step.name!r} continues from {source.name!r} on the same "
                "blueprint, so they look like chunks of one run passed as separate "
                "levels; pass the chunks of a run together as one sequence "
                "(the steps `chunk_steps` returned) in `levels`"
            )
            raise ValueError(msg)


def upscale_chain(
    levels: Sequence[Step | Sequence[Step]],
    *,
    use_pio_of: Callable[[Step], bool],
    up_blueprints: Mapping[str, BlueprintSource] | None = None,
    up_starts: Mapping[str, StepSource] | None = None,
) -> Generated:
    """Generate the upscaling steps that feed each grid level back to its parent.

    For each adjacent pair of levels, an `upscaler` step converts the child's
    output and a copy of the parent (`<parent>_up`) re-runs with the result as
    its `cdr_forcing`. A later pair upscales from the previous pair's re-run
    parent rather than the original.

    A level is a `Step` (one run) or the sequence of steps `chunk_steps`
    returned (a run split in time). When the innermost level is chunked, each
    upscaler reads every chunk's output and joins them into one file, and each
    `<parent>_up` is a chain of chunks of its own, one per innermost chunk with
    the same end dates, each continuing from the previous. A chunked parent
    must end its chunks where the innermost level does, and a parent can be
    chunked only when the innermost level is. Joining chunk output needs the
    averaging bounds that ucla-roms writes after release 0.12.0; the upscaler
    refuses older output from more than one run.

    Each `<parent>_up` step re-runs the parent step with the same end date (a
    parent of one step for every chunk): its dependencies, compute and
    workflow overrides, directives and blueprint overrides, plus the upscaled
    `cdr_forcing`. The first chunk keeps the parent's restart source; later
    chunks continue from the previous `<parent>_up` chunk. Without
    `up_blueprints` they use the parent's blueprint, which then must be one
    whose namelist reads the CDR file: a Forge blueprint made with
    `cdr.mode: upscaled`, with no `cdr_forcing` of its own. The upscaled file
    becomes the only `cdr_forcing` entry.

    Parameters
    ----------
    levels : Sequence[Step | Sequence[Step]]
        The `ucla_roms` or `ucla_roms_gpu` levels, innermost grid first. A
        `ucla_roms_gpu` level cannot be a parent level yet, so it must be the
        innermost; the error says why.
    use_pio_of : Callable[[Step], bool]
        Whether a level's build uses ParallelIO, which the upscaler must match;
        called with the first step of the parent level.
    up_blueprints : Mapping[str, BlueprintSource] | None
        The blueprint of the `<parent>_up` steps of each parent level, keyed by
        the level's name (its chain prefix when chunked). When given, it names
        every parent level.
    up_starts : Mapping[str, StepSource] | None
        Where the first `<parent>_up` step of a parent level continues from,
        keyed by the level's name. By default it starts as the parent does,
        which suits a parent that starts with its child; give this for a parent
        that spins up before it.

    Returns
    -------
    Generated

    Raises
    ------
    ValueError
        If fewer than two levels are given, a level is neither `ucla_roms` nor
        `ucla_roms_gpu`, a parent level is `ucla_roms_gpu`, a chunk
        chain is not one `chunk_steps` chain (names, continue-from directives,
        `runtime_params.end_date`), chunks are passed as separate levels, a
        parent is chunked when the innermost level is not or ends its chunks
        elsewhere, a parent carries its own `cdr_forcing` (a CDR release on the
        parent cannot be upscaled onto yet), a key of `up_blueprints` or
        `up_starts` names no parent level, `up_blueprints` leaves a parent level
        out, or generated step names collide with existing ones.
    """
    if len(levels) < 2:
        msg = "upscaling needs at least two levels"
        raise ValueError(msg)
    normalized = [_as_level(item) for item in levels]
    all_steps = [step for level in normalized for step in level.steps]
    if bad := [
        s.name for s in all_steps if s.application not in _UPSCALE_LEVEL_APPLICATIONS
    ]:
        supported = " or ".join(_UPSCALE_LEVEL_APPLICATIONS)
        msg = f"upscaling levels other than {supported} is not yet supported: {bad}"
        raise ValueError(msg)
    _check_unchunked([level.steps[0] for level in normalized])

    parents = normalized[1:]
    for level in parents:
        for step in level.steps:
            if reason := _NOT_YET_A_PARENT.get(step.application):
                msg = (
                    f"Step {step.name!r} of level {level.name!r} runs "
                    f"{step.application}, which cannot run a parent level yet (a "
                    f"parent is any level but the innermost): {reason}"
                )
                raise ValueError(msg)
    if with_cdr := [
        s.name
        for level in parents
        for s in level.steps
        if _KEY_CDR_FORCING in s.blueprint_overrides
    ]:
        msg = (
            f"Parent step(s) {with_cdr} override `{_KEY_CDR_FORCING}`: a parent "
            "carrying its own CDR release cannot be upscaled onto yet"
        )
        raise ValueError(msg)
    valid = [level.name for level in parents]
    for option, keyed in (("up_blueprints", up_blueprints), ("up_starts", up_starts)):
        if stray := sorted(set(keyed or {}) - set(valid)):
            msg = (
                f"`{option}` names {stray}, which are not parent levels; valid: {valid}"
            )
            raise ValueError(msg)
    if up_blueprints is not None and (
        missing := [name for name in valid if name not in up_blueprints]
    ):
        msg = (
            f"`up_blueprints` names no blueprint for parent level(s) {missing}; "
            "give one for every parent level (a parent's own blueprint, if it "
            "reads the CDR file), or leave `up_blueprints` out"
        )
        raise ValueError(msg)
    innermost = normalized[0]
    ends = [_end_date(s) for s in innermost.steps] if innermost.chunked else []
    for parent in parents:
        if not parent.chunked:
            continue
        if not innermost.chunked:
            msg = (
                f"Parent level {parent.name!r} is split into chunks but level "
                f"{innermost.name!r} is not: pass {innermost.name!r} as chunks "
                f"that end where {parent.name!r}'s chunks end"
            )
            raise ValueError(msg)
        if (parent_ends := [_end_date(s) for s in parent.steps]) != ends:
            msg = (
                f"Parent level {parent.name!r} ends its chunks at "
                f"{[str(e) for e in parent_ends]}, but level {innermost.name!r} at "
                f"{[str(e) for e in ends]}: a chunked parent must end its chunks "
                f"where {innermost.name!r} does. Chunk {parent.name!r} at the same "
                "end dates, with any spin-up or tail as steps of their own, or pass "
                "it as one step"
            )
            raise ValueError(msg)

    steps: list[Step] = []
    runs: dict[str, RunRef] = {}
    cont_key = ContinuanceDirective.key()
    child = innermost
    source = child.steps
    for parent in parents:
        first = parent.steps[0]
        upscale_name = f"upscale_{child.name}_{parent.name}"
        locations = ["{{output_dir: " + s.name + "}}" for s in source]
        steps.append(
            Step(
                name=upscale_name,
                application=_UPSCALER,
                blueprint=InlineBlueprintRef(),
                depends_on=[s.name for s in source],
                blueprint_overrides={
                    **(
                        {"uscl_file_locations": locations}
                        if child.chunked
                        else {"uscl_file_location": locations[0]}
                    ),
                    "pio": use_pio_of(first),
                },
            )
        )

        blueprint = (
            up_blueprints[parent.name]
            if up_blueprints is not None
            else first.blueprint_path
        )
        # `Workplan` refuses a deferred blueprint whose producer is not a dependency
        producer = (
            str(StepRef.parse(blueprint.from_step))
            if isinstance(blueprint, DeferredBlueprintRef)
            else None
        )
        depends_on = [*first.depends_on, upscale_name]
        if producer is not None and producer not in depends_on:
            depends_on.append(producer)
        cdr = {
            _KEY_CDR_FORCING: {
                "data": [
                    {"location": "{{output_dir: " + upscale_name + "}}/upscaled_cdr.nc"}
                ]
            }
        }
        base = Step(
            name=f"{parent.name}_up",
            application=first.application,
            blueprint=blueprint,
            depends_on=depends_on,
            blueprint_overrides=deep_merge(first.blueprint_overrides, cdr),
            compute_overrides=copy.deepcopy(first.compute_overrides),
            workflow_overrides=copy.deepcopy(first.workflow_overrides),
            directives=copy.deepcopy(first.directives),
        )
        start = (up_starts or {}).get(parent.name)

        if child.chunked:
            # only each window's end is written, so the start is a placeholder
            generated = _chain(
                base,
                [(end, end) for end in ends],
                [{} for _ in ends],
                prefix=base.name,
                first_source=start,
                walltime=None,
                restart_cadence=None,
                chain_directive=True,
            )
            runs.update(generated.runs)
            parent_up = [generated.steps[0]]
            for i, up in enumerate(generated.steps[1:], start=1):
                deps = list(up.depends_on)
                update: dict[str, t.Any] = {}
                if parent.chunked:
                    # re-run parent chunk i, which ends where this chunk does
                    chunk, previous = parent.steps[i], parent.steps[i - 1].name
                    deps += [d for d in chunk.depends_on if d not in (previous, *deps)]
                    update = {
                        "blueprint_overrides": deep_merge(
                            chunk.blueprint_overrides, cdr
                        ),
                        "compute_overrides": copy.deepcopy(chunk.compute_overrides),
                        "workflow_overrides": copy.deepcopy(chunk.workflow_overrides),
                        "directives": {
                            **{
                                key: copy.deepcopy(config)
                                for key, config in chunk.directives.items()
                                if key != cont_key
                            },
                            cont_key: up.directives[cont_key],
                        },
                    }
                if producer is not None and producer not in deps:
                    deps.append(producer)
                parent_up.append(up.model_copy(update={**update, "depends_on": deps}))
        else:
            update = {}
            if start is not None:
                update["depends_on"], start_runs = _adopt_source(start, depends_on)
                update["directives"] = {
                    **base.directives,
                    cont_key: _source_directive(start),
                }
                runs.update(start_runs)
            parent_up = [base.model_copy(update=update)]
        steps.extend(parent_up)

        child = _Level(name=parent.name, steps=tuple(parent_up), chunked=child.chunked)
        source = child.steps

    safe_names: dict[str, list[str]] = {}
    for step in [*all_steps, *steps]:
        safe_names.setdefault(step.safe_name, []).append(step.name)
    if collisions := [names for names in safe_names.values() if len(names) > 1]:
        msg = f"Generated step names collide with existing ones: {collisions}"
        raise ValueError(msg)

    return Generated(steps=steps, runs=runs)


def _show(value: t.Any) -> str:
    """Render a value for a `Change`."""
    return value if isinstance(value, str) else str(value)


def _covered(in_file: t.Any, in_overrides: t.Any) -> bool:
    """Whether the overrides set everything a blueprint file sets under a key."""
    if not isinstance(in_file, Mapping):
        return True
    if not isinstance(in_overrides, Mapping):
        return False
    return all(
        k in in_overrides and _covered(v, in_overrides[k]) for k, v in in_file.items()
    )


def _is_inline_candidate(step: Step) -> bool:
    """Whether a step's blueprint file adds nothing beyond its overrides."""
    if not isinstance(step.blueprint_path, str | Path):
        return False

    path = Path(step.blueprint_path)
    if not path.is_file():
        return False

    try:
        data = yaml.safe_load(path.read_text())
    except (OSError, yaml.YAMLError):
        return False

    if (
        not isinstance(data, Mapping)
        or data.get("application") not in INLINE_APPLICATIONS
    ):
        return False
    if data["application"] != step.application:
        return False

    return all(
        key in step.blueprint_overrides
        and _covered(value, step.blueprint_overrides[key])
        for key, value in data.items()
        if key not in BLUEPRINT_METADATA_FIELDS
    )


def _rewrite_legacy_output(
    value: t.Any, field: str, emit: Callable[[str, str, str], None]
) -> t.Any:
    """Rewrite `/joined_output` to `/output` in every string under `value`."""
    if isinstance(value, str):
        rewritten = _LEGACY_OUTPUT_PATTERN.sub("/output", value)
        if rewritten != value:
            emit(field, value, rewritten)
        return rewritten
    if isinstance(value, dict):
        return {
            k: _rewrite_legacy_output(v, f"{field}.{k}", emit) for k, v in value.items()
        }
    if isinstance(value, list):
        return [
            _rewrite_legacy_output(v, f"{field}[{i}]", emit)
            for i, v in enumerate(value)
        ]
    return value


def _task_dir_key(name: str) -> str:
    """Return the form in which a step name and its task directory compare equal.

    Task directories written by earlier layouts spell word breaks with `-`
    where the step name has `_`, so the two are treated alike.
    """
    return _WORD_BREAKS.sub("-", name.casefold()).strip("-")


def _task_step(
    token: str, tasks_dir: Path, owners: Mapping[str, str], own: str
) -> str | None:
    """Return the step whose task directory contains `token`, if any."""
    path = Path(token)
    if not path.is_absolute():
        return None
    try:
        parts = path.relative_to(tasks_dir).parts
    except ValueError:
        return None
    owner = owners.get(_task_dir_key(parts[0])) if parts else None
    return owner if owner != own else None


def _normalize_step(
    step: Step,
    owners: Mapping[str, str],
    run_root: Path | None,
) -> tuple[Step, list[Change]]:
    """Rewrite one step; see `normalize_legacy`."""
    changes: list[Change] = []

    def record(field: str, before: t.Any, after: t.Any, reason: str) -> None:
        changes.append(
            Change(
                step=step.name,
                field=field,
                before=_show(before),
                after=_show(after),
                reason=reason,
            )
        )

    directives = copy.deepcopy(step.directives)
    overrides = copy.deepcopy(step.blueprint_overrides)
    depends_on = list(step.depends_on)
    nest_key, cont_key = NestingDirective.key(), ContinuanceDirective.key()
    nest = directives.get(nest_key)
    nest = nest if isinstance(nest, dict) else None

    if nest is not None and NestingDirective.KEY_RST_PATH in nest:
        field = f"directives.{nest_key}.{NestingDirective.KEY_RST_PATH}"
        value = nest[NestingDirective.KEY_RST_PATH]
        if cont_key in directives:
            record(
                field,
                value,
                value,
                f"conflict: {cont_key} already present; "
                f"{NestingDirective.KEY_RST_PATH} left in place",
            )
        else:
            del nest[NestingDirective.KEY_RST_PATH]
            directives[cont_key] = {ContinuanceDirective.KEY_PATH: value}
            record(
                field,
                value,
                f"directives.{cont_key}.{ContinuanceDirective.KEY_PATH}",
                f"{NestingDirective.KEY_RST_PATH} was removed in 0.20.0; the restart moved to {cont_key}",
            )
            if not nest:
                del directives[nest_key]
                nest = None

    if (
        nest is not None
        and NestingDirective.KEY_BRY_PATH in nest
        and NestingDirective.KEY_PATH not in nest
        and NestingDirective.KEY_STEP not in nest
    ):
        renamed = {
            (NestingDirective.KEY_PATH if k == NestingDirective.KEY_BRY_PATH else k): v
            for k, v in nest.items()
        }
        nest.clear()
        nest.update(renamed)
        record(
            f"directives.{nest_key}.{NestingDirective.KEY_BRY_PATH}",
            nest[NestingDirective.KEY_PATH],
            f"directives.{nest_key}.{NestingDirective.KEY_PATH}",
            f"{NestingDirective.KEY_BRY_PATH} was removed in 0.20.0; use {NestingDirective.KEY_PATH}",
        )

    def legacy(field: str, before: str, after: str) -> None:
        record(
            field,
            before,
            after,
            "`joined_output` is the legacy output directory; use `output`",
        )

    path_keys = (
        ContinuanceDirective.KEY_PATH,
        NestingDirective.KEY_PATH,
        NestingDirective.KEY_BRY_PATH,
        NestingDirective.KEY_RST_PATH,
    )
    for key in (cont_key, nest_key):
        config = directives.get(key)
        if isinstance(config, dict):
            for path_key in path_keys:
                if isinstance(config.get(path_key), str):
                    config[path_key] = _rewrite_legacy_output(
                        config[path_key], f"directives.{key}.{path_key}", legacy
                    )
    overrides = _rewrite_legacy_output(overrides, "blueprint_overrides", legacy)

    if run_root is not None:
        tasks_dir = run_root / "tasks"

        def depend_on(name: str) -> None:
            if name not in depends_on:
                depends_on.append(name)
                record(
                    "depends_on",
                    "",
                    name,
                    "required by the step reference that replaced a task path",
                )

        cont = directives.get(cont_key)
        if isinstance(cont, dict) and isinstance(
            cont.get(ContinuanceDirective.KEY_PATH), str
        ):
            path = cont[ContinuanceDirective.KEY_PATH]
            if owner := _task_step(path, tasks_dir, owners, step.name):
                rewritten: dict[str, t.Any] = {ContinuanceDirective.KEY_STEP: owner}
                rewritten.update(
                    {
                        k: v
                        for k, v in cont.items()
                        if k != ContinuanceDirective.KEY_PATH
                    }
                )
                restart_ts = restart_timestamp(path)
                if (
                    restart_ts is not None
                    and ContinuanceDirective.KEY_TIMESTAMP not in rewritten
                ):
                    rewritten[ContinuanceDirective.KEY_TIMESTAMP] = restart_ts.strftime(
                        TIMESTAMP_FMT
                    )
                directives[cont_key] = rewritten
                record(
                    f"directives.{cont_key}.{ContinuanceDirective.KEY_PATH}",
                    path,
                    ", ".join(f"{k}: {v}" for k, v in rewritten.items()),
                    "path lies in the task directory of a step of this workplan",
                )
                depend_on(owner)

        nest = directives.get(nest_key)
        if isinstance(nest, dict) and isinstance(
            nest.get(NestingDirective.KEY_PATH), str
        ):
            value = nest[NestingDirective.KEY_PATH]
            tokens = [
                tok.strip()
                for tok in value.split(NestingDirective.SOURCE_DELIMITER)
                if tok.strip()
            ]
            owned = [_task_step(tok, tasks_dir, owners, step.name) for tok in tokens]
            if tokens and all(owned):
                names = [name for name in owned if name]
                step_value = NestingDirective.SOURCE_DELIMITER.join(names)
                rewritten = {
                    (
                        NestingDirective.KEY_STEP
                        if k == NestingDirective.KEY_PATH
                        else k
                    ): (step_value if k == NestingDirective.KEY_PATH else v)
                    for k, v in nest.items()
                }
                directives[nest_key] = rewritten
                record(
                    f"directives.{nest_key}.{NestingDirective.KEY_PATH}",
                    value,
                    f"{NestingDirective.KEY_STEP}: {step_value}",
                    "path lies in the task directory of a step of this workplan",
                )
                for name in dict.fromkeys(names):
                    depend_on(name)

    blueprint: t.Any = step.blueprint_path
    if _is_inline_candidate(step):
        record(
            "blueprint",
            step.blueprint_path,
            InlineBlueprintRef.TOKEN,
            "the step's overrides already set everything the blueprint file sets",
        )
        blueprint = InlineBlueprintRef()

    updated = step.model_copy(
        update={
            "directives": directives,
            "blueprint_overrides": overrides,
            "depends_on": depends_on,
            "blueprint_path": blueprint,
        },
        deep=True,
    )
    return updated, changes


def normalize_legacy(
    wp: Workplan, *, run_root: Path | None = None
) -> tuple[Workplan, list[Change]]:
    """Rewrite removed and path-based spellings of a workplan.

    The rewrites are: a `nest-from` `rst_path` becomes a `continue-from`
    `path`; `bry_path` becomes `path`; the legacy `joined_output` directory
    becomes `output`; with `run_root`, a path into the task directory of a
    step of this workplan becomes a `step` reference (with the `timestamp` of a
    restart file named by a `continue-from` path); and a blueprint file that
    adds nothing beyond the step's overrides becomes `inline`.

    This is the wizard's rewrite on loading a workplan, and the migration for
    the `rst_path` and `bry_path` keys that 0.20.0 removed. The CLI never
    rewrites a workplan file: `cstar workplan check` refuses those keys
    (`NestingDirective`) and leaves the edit to the user.

    Parameters
    ----------
    wp : Workplan
        The workplan to normalize; it is not modified.
    run_root : Path | None
        The run directory the workplan's paths point into, enabling the
        path-to-step rewrite.

    Returns
    -------
    tuple[Workplan, list[Change]]
        The rewritten workplan and every rewrite made.
    """
    keyed: dict[str, list[str]] = {}
    for step in wp.steps:
        keyed.setdefault(_task_dir_key(step.name), []).append(step.name)
    owners = {key: names[0] for key, names in keyed.items() if len(names) == 1}

    steps: list[Step] = []
    changes: list[Change] = []
    for step in wp.steps:
        rewritten, step_changes = _normalize_step(step, owners, run_root)
        steps.append(rewritten)
        changes.extend(step_changes)

    normalized = Workplan.model_validate({**copy.deepcopy(dict(wp)), "steps": steps})
    return normalized, changes


def available_restarts(directory: Path) -> list[datetime]:
    """List the restart timestamps found under a directory.

    Parameters
    ----------
    directory : Path
        The directory to search, whole and partitioned restart files alike.

    Returns
    -------
    list[datetime]
        The sorted, unique timestamps; empty if the directory does not exist.
    """
    if not directory.is_dir():
        return []

    found = {
        rst.timestamp
        for partitioned in (False, True)
        for rst in RestartFile.candidates(directory, partitioned=partitioned)
    }
    return sorted(found)


def predicted_restarts(
    windows: Sequence[Window],
    restart_cadence: Mapping[str, t.Any] | None,
) -> list[datetime]:
    """Predict the restart timestamps a chunked run will write.

    Parameters
    ----------
    windows : Sequence[tuple[datetime, datetime]]
        The `(start, end)` of each chunk; every end is a restart.
    restart_cadence : Mapping[str, Any] | None
        `basic_output_settings` overrides; an `output_period_rst` (seconds)
        adds a restart every period from each window's start, unless
        `monthly_restarts` is set. `None` for chunks from
        `chunk_steps(segment_restarts=...)`, which restart only at their end.

    Returns
    -------
    list[datetime]
        The sorted, unique timestamps.
    """
    found = {end for _, end in windows}

    cadence = restart_cadence or {}
    period = cadence.get(_KEY_OUTPUT_PERIOD_RST)
    if period and period > 0 and not cadence.get(_KEY_MONTHLY_RESTARTS, False):
        step = timedelta(seconds=period)
        for start, end in windows:
            moment = start + step
            while moment < end:
                found.add(moment)
                moment += step

    return sorted(found)
