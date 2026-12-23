"""Work out what a ROMS step of a workplan will run with, before anything runs.

A step's blueprint alone does not say it: a deferred blueprint does not exist yet,
`continue-from` sets the start date from a restart another step will write, and
`nest-from` and `carbonate-sensitivity-from` list files other steps will write.
:class:`PlannedRuns` follows those references through the workplan (and through the
external runs it names) and gives each step's namelist settings, run window and
forcing files, the last as the time span each file will hold.

Nothing is guessed: a fact the workplan does not decide raises
:class:`PlanUnknownError`, whose message says why.
"""

import math
import typing as t
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from functools import cached_property
from pathlib import Path

from pydantic import BaseModel, TypeAdapter

from cstar.applications.core import EmittedRun, get_application
from cstar.applications.nest_ic import NestIcBlueprint
from cstar.applications.ucla_roms.models import UclaRomsBlueprint
from cstar.applications.ucla_roms.transforms import (
    SOURCE_DELIMITER,
    SOURCE_KEY_PATH,
    CarbonateSensitivityDirective,
    ContinuanceDirective,
    NestingDirective,
    split_sources,
)
from cstar.base.exceptions import CstarError, CstarExpectationFailed
from cstar.base.utils import coerce_datetime, deep_merge
from cstar.orchestration.models import DeferredBlueprintRef, StepRef
from cstar.orchestration.orchestration import LiveStep, LiveWorkplan
from cstar.orchestration.transforms import (
    ApplyOverridesDirective,
    ExternalRuns,
    effective_blueprint,
)
from cstar.roms.forcing_window import FileTimes, files_in_window, read_file_times
from cstar.roms.input_dataset import TimeAxis, read_time_axis
from cstar.roms.namelist import RomsNamelistBase
from cstar.roms.outputs import (
    BoundaryFile,
    CarbonateSensitivityFile,
    RestartFile,
    TimestampedOutputFile,
)
from cstar.roms.source_coverage import SourceRecords

if t.TYPE_CHECKING:
    from cstar.applications.ucla_roms_gpu.models import UclaRomsGpuBlueprint

FORCING_KINDS: t.Final = (
    "tidal",
    "river",
    "surface",
    "boundary",
    "corrections",
    "carbonate_sensitivity",
)
"""The blueprint's forcing fields whose files ROMS reads through ``frcfiles``."""

_BOUNDARY: t.Final = "boundary"
_SENSITIVITY: t.Final = "carbonate_sensitivity"

_DAY: t.Final = timedelta(days=1)

EPOCH: t.Final = datetime(2000, 1, 1)
"""The origin of the times given in days here; any date serves."""

_ROUNDING: t.Final = 1e-6
"""Slack when counting whole periods in a window."""


_UNREADABLE: t.Final = (CstarError, CstarExpectationFailed, ValueError, OSError)
"""What loading a blueprint, or asking an application about one, may raise."""


class PlanUnknownError(CstarError):
    """A fact about a planned run that its workplan does not decide."""


class InvalidNamelistError(PlanUnknownError):
    """A namelist whose settings cannot be known because the launch refuses it."""


@dataclass(frozen=True)
class ForcingCount:
    """How many files of one forcing kind a run reads."""

    kind: str
    least: int
    """The files the run is certain to read."""
    most: int
    """The files the run may read."""


def _file_times(variable: str, first: datetime, last: datetime) -> FileTimes:
    """Describe a file that does not exist yet by the span of its records."""
    return FileTimes(
        variables=frozenset({variable}),
        raw_spans={"time": ((first - EPOCH) / _DAY, (last - EPOCH) / _DAY)},
        reference=EPOCH,
        cyclic=False,
    )


def planned_date(value: str | date) -> datetime:
    """Read a date of a blueprint.

    Raises
    ------
    PlanUnknownError
        If it names a time zone, which model time does not have.
    """
    read = coerce_datetime(value)
    if read.tzinfo:
        msg = (
            f"the date {value} names a time zone, and model time has none: leave it out"
        )
        raise PlanUnknownError(msg)
    return read


def _months(start: datetime, end: datetime) -> list[tuple[datetime, datetime]]:
    """Every calendar month that `start` to `end` touches, as its first moment and
    the next month's.
    """
    months = []
    first = datetime(start.year, start.month, 1)
    while first <= end:
        after = datetime(first.year + first.month // 12, first.month % 12 + 1, 1)
        months.append((first, after))
        first = after
    return months


def _positive(settings: Mapping[str, t.Any], key: str, what: str) -> float:
    """Return a setting that must be positive for its stream to be written."""
    value = settings.get(key)
    if not value or value <= 0:
        msg = f"{what} has no positive {key}"
        raise PlanUnknownError(msg)
    return float(value)


def _mapping(value: t.Any, what: str) -> Mapping[str, t.Any]:
    """Return a mapping that overrides may have replaced by something else."""
    if isinstance(value, Mapping):
        return value
    msg = f"{what} is not a mapping"
    raise PlanUnknownError(msg)


def _typed(
    overrides: Mapping[str, t.Any], schema: type[RomsNamelistBase]
) -> dict[str, dict[str, t.Any]]:
    """Give override values the form each namelist field reads them in.

    YAML reads ``1.8e3`` as text, which the namelist takes as a number, and some
    fields take one value for a list. Each field is validated alone: the settings of
    a run still to be emitted lack keys that its producer works out, so the checks
    between fields cannot be made yet.
    """
    typed: dict[str, dict[str, t.Any]] = {}
    for group, values in overrides.items():
        model = getattr(schema.model_fields.get(group), "annotation", None)
        typed[group] = {}
        for key, value in _mapping(values, f"its {group} override").items():
            typed[group][key] = _typed_value(model, key, value)
    return typed


def _typed_value(model: type[BaseModel] | None, key: str, value: t.Any) -> t.Any:
    """Validate the value of one key of a namelist group."""
    if model is None or key not in model.model_fields:
        return value
    try:
        for validator in model.__pydantic_decorators__.field_validators.values():
            if key in validator.info.fields and validator.info.mode == "before":
                value = validator.func(value)
        return TypeAdapter(model.model_fields[key].annotation).validate_python(value)
    except ValueError as err:
        msg = f"its {key} override {value!r} is not a valid value"
        raise PlanUnknownError(msg) from err


def blueprint_settings(
    blueprint: "UclaRomsBlueprint | UclaRomsGpuBlueprint",
) -> dict[str, dict[str, t.Any]]:
    """Read the namelist a blueprint lists, with its `namelist_overrides` applied.

    Parameters
    ----------
    blueprint : UclaRomsBlueprint | UclaRomsGpuBlueprint
        The blueprint.

    Returns
    -------
    dict[str, dict[str, Any]]
        The value of every key of the namelist, by group. Paths and other values
        C-Star sets when it launches the model are still the file's.

    Raises
    ------
    PlanUnknownError
        If the namelist is not a file on this machine, or cannot be read.
    InvalidNamelistError
        If the overrides make a namelist the launch refuses.
    """
    run_time = blueprint.code.run_time
    listed = run_time.filter
    names = [f for f in (listed.files if listed else ()) if str(f).endswith(".nml")]
    folder = Path(str(run_time.location).removeprefix("file://")).expanduser()
    directory = (listed.directory if listed else "") or ""
    path = folder / directory / (names[0] if names else "")
    if len(names) != 1 or not path.is_file():
        msg = f"its namelist is not a file on this machine ({run_time.location})"
        raise PlanUnknownError(msg)
    schema = blueprint.namelist_schema
    try:
        nml = schema.read(path)
    except Exception as err:
        msg = f"its namelist {path} cannot be read: {err}"
        raise PlanUnknownError(msg) from err
    # as the launch layers them
    merged = deep_merge(
        nml.model_dump(), blueprint.namelist_overrides, replace_lists=True
    )
    try:
        return schema.model_validate(merged).model_dump()
    except ValueError as err:
        msg = f"its namelist_overrides are not valid: {err}"
        raise InvalidNamelistError(msg) from err


_T = t.TypeVar("_T")


@dataclass
class _Files:
    """The record times of files on this machine, each file opened once."""

    _spans: dict[Path, FileTimes | None] = field(default_factory=dict)
    _axes: dict[Path, TimeAxis] = field(default_factory=dict)
    _present: dict[Path, bool] = field(default_factory=dict)
    _found: dict[tuple[type[TimestampedOutputFile], str], list[Path]] = field(
        default_factory=dict
    )

    @staticmethod
    def _once(known: dict[Path, _T], path: Path, read: Callable[[Path], _T]) -> _T:
        """Return what `read` gives for `path`, asking it the first time only."""
        if path not in known:
            known[path] = read(path)
        return known[path]

    def present(self, path: Path) -> bool:
        """Whether `path` is a file on this machine."""
        return self._once(self._present, path, Path.is_file)

    def span(self, path: Path) -> FileTimes | None:
        """The time span of a forcing file, as the launch reads it."""
        return self._once(self._spans, path, read_file_times)

    def found(self, file_cls: type[TimestampedOutputFile], source: str) -> list[Path]:
        """The files of a kind under one of a directive's `path` sources."""
        if (file_cls, source) in self._found:
            return self._found[file_cls, source]
        try:
            files = file_cls.find(Path(source))
        except (ValueError, OSError):
            files = None
        if not files:
            msg = f"{source} holds no {file_cls.LABEL} files on this machine"
            raise PlanUnknownError(msg)
        if any(file.is_partitioned for file in files):
            msg = f"the {file_cls.LABEL} files under {source} are not joined"
            raise PlanUnknownError(msg)
        paths = [file.path for file in files]
        self._found[file_cls, source] = paths
        return paths

    def sensitivity_times(self, path: Path) -> TimeAxis:
        """The carbonate sensitivity records of a file."""
        return self._once(self._axes, path, self._read_sensitivity_times)

    def _read_sensitivity_times(self, path: Path) -> TimeAxis:
        if not self.present(path):
            msg = f"{path} is not on this machine"
            raise PlanUnknownError(msg)
        try:
            axis = read_time_axis(path, CarbonateSensitivityFile.TIME_VARIABLE)
        except Exception as err:
            msg = f"{path} cannot be read: {err}"
            raise PlanUnknownError(msg) from err
        if axis is None or not axis.values or axis.reference is None:
            msg = f"{path} does not say when its records are"
            raise PlanUnknownError(msg)
        return axis


class PlannedRuns:
    """The ROMS runs of a workplan, looked up by step name.

    Each run is worked out once, however many steps refer to it.
    """

    def __init__(self, workplan: LiveWorkplan, files: _Files | None = None) -> None:
        """Initialize the lookup.

        Parameters
        ----------
        workplan : LiveWorkplan
            A transformed workplan: its steps carry their overrides in the
            `apply-overrides` directive.
        files : _Files | None
            The files already read, to share with another lookup.
        """
        self.files = files or _Files()
        self._steps = {step.name: step for step in workplan.steps}
        self._external = ExternalRuns(workplan.runs)
        self._elsewhere: dict[str, PlannedRuns] = {}
        self._runs: dict[str, PlannedRun] = {}
        self._emitted: dict[str, EmittedRun] = {}

    def _workplan_of(self, ref: StepRef) -> "PlannedRuns":
        """Return the lookup of the workplan a step reference points into."""
        if not ref.is_external:
            return self
        if ref.run not in self._elsewhere:
            try:
                workplan = self._external.workplan(ref.run)
            except CstarError as err:
                raise PlanUnknownError(str(err)) from err
            self._elsewhere[ref.run] = PlannedRuns(workplan, self.files)
        return self._elsewhere[ref.run]

    def _step(self, name: str) -> LiveStep:
        """Return a step of this workplan."""
        if name not in self._steps:
            msg = f"there is no step {name!r}"
            raise PlanUnknownError(msg)
        return self._steps[name]

    def get(self, token: str) -> "PlannedRun":
        """Return the planned run of a step.

        Parameters
        ----------
        token : str
            A step name, or `<step>@<alias>` for a step of an external run.

        Returns
        -------
        PlannedRun

        Raises
        ------
        PlanUnknownError
            If the external run cannot be found, or the step does not exist.
        """
        ref = StepRef.parse(token)
        if ref.is_external:
            return self._workplan_of(ref).get(ref.step)
        if ref.step not in self._runs:
            self._runs[ref.step] = PlannedRun(self._step(ref.step), self)
        return self._runs[ref.step]

    def emitted(self, token: str) -> EmittedRun:
        """Return what a producing step will emit for a deferred step.

        Parameters
        ----------
        token : str
            The producing step, as `get` takes it.

        Returns
        -------
        EmittedRun

        Raises
        ------
        PlanUnknownError
            If the producer's blueprint cannot be read, or its application
            cannot tell what it will emit.
        """
        ref = StepRef.parse(token)
        if ref.is_external:
            return self._workplan_of(ref).emitted(ref.step)
        if ref.step not in self._emitted:
            producer = self._step(ref.step)
            try:
                emitted = get_application(producer.application).emitted_run(
                    effective_blueprint(producer)
                )
            except _UNREADABLE as err:
                msg = f"what step {ref.step!r} will emit cannot be told: {err}"
                raise PlanUnknownError(msg) from err
            if emitted is None:
                msg = f"what step {ref.step!r} will emit is only known once it has run"
                raise PlanUnknownError(msg)
            self._emitted[ref.step] = emitted
        return self._emitted[ref.step]


class PlannedRun:
    """What one ROMS step will run with. Every property may raise `PlanUnknownError`."""

    def __init__(self, step: LiveStep, runs: PlannedRuns) -> None:
        """Initialize the run.

        Parameters
        ----------
        step : LiveStep
            The transformed step.
        runs : PlannedRuns
            The runs of the workplan the step belongs to.
        """
        self._step = step
        self._runs = runs

    @property
    def name(self) -> str:
        """The name of the step."""
        return self._step.name

    def _directive(self, key: str) -> Mapping[str, t.Any] | None:
        """Return the configuration of one of the step's directives, if it has it."""
        config = self._step.directives.get(key)
        return config if isinstance(config, Mapping) else None

    @cached_property
    def emitted(self) -> EmittedRun | None:
        """What the producer of a deferred step emits; `None` for any other step."""
        ref = self._step.blueprint_path
        if not isinstance(ref, DeferredBlueprintRef):
            return None
        return self._runs.emitted(ref.from_step)

    @cached_property
    def _loaded(self) -> t.Any:
        """The blueprint of a step that has one, its overrides applied."""
        try:
            return effective_blueprint(self._step)
        except _UNREADABLE as err:
            msg = f"the blueprint of step {self.name!r} cannot be read: {err}"
            raise PlanUnknownError(msg) from err

    @property
    def _own(self) -> "UclaRomsBlueprint | UclaRomsGpuBlueprint":
        """`_loaded`, which must be the blueprint of a ROMS run."""
        # Deferred: the GPU application package imports this one.
        from cstar.applications.ucla_roms_gpu.models import UclaRomsGpuBlueprint

        if not isinstance(self._loaded, UclaRomsBlueprint | UclaRomsGpuBlueprint):
            msg = f"step {self.name!r} ({self._step.application}) is not a ROMS run"
            raise PlanUnknownError(msg)
        return self._loaded

    @cached_property
    def blueprint(self) -> dict[str, t.Any]:
        """The step's blueprint with its overrides applied; for a deferred step, the
        parts its producer fixes in advance.
        """
        if self.emitted is None:
            return self._own.model_dump()
        packaged = self._directive(ApplyOverridesDirective.key()) or {}
        overrides = packaged.get(ApplyOverridesDirective.KEY_OVERRIDES) or {}
        return deep_merge(dict(self.emitted.blueprint), dict(overrides))

    @cached_property
    def schema(self) -> type[RomsNamelistBase]:
        """The namelist schema of the model release the step runs."""
        if self.emitted is None:
            return self._own.namelist_schema
        return self.emitted.namelist_schema

    @cached_property
    def settings(self) -> dict[str, dict[str, t.Any]]:
        """The namelist values the step runs with, its overrides applied, by group."""
        if self.emitted is None:
            return blueprint_settings(self._own)
        return deep_merge(
            {group: dict(values) for group, values in self.emitted.settings.items()},
            _typed(self._namelist_overrides, self.schema),
            replace_lists=True,
        )

    @property
    def _namelist_overrides(self) -> Mapping[str, t.Any]:
        """The `namelist_overrides` of the step's blueprint."""
        return _mapping(
            self.blueprint.get("namelist_overrides", {}), "its namelist_overrides"
        )

    def _date(self, key: str) -> datetime:
        """One of the dates of the step's blueprint."""
        dates = _mapping(self.blueprint.get("runtime_params", {}), "its runtime_params")
        try:
            return planned_date(dates[key])
        except (KeyError, TypeError, ValueError, OverflowError) as err:
            msg = f"step {self.name!r} has no usable {key}"
            raise PlanUnknownError(msg) from err

    @property
    def uncounted_tracers(self) -> str:
        """Why the CDR-LiTE tracer counts in `settings` are not the run's; empty when
        they are. A run whose producer cannot count its tracers has some.
        """
        param = _mapping(
            self._namelist_overrides.get("param_settings", {}),
            "its param_settings override",
        )
        if self.emitted is None or {"nt_cdr_oae", "nt_cdr_dor"} <= set(param):
            return ""
        return self.emitted.uncounted_tracers

    def group(self, name: str) -> Mapping[str, t.Any]:
        """Return one namelist group of `settings`, empty if there is none.

        Parameters
        ----------
        name : str
            The group's name.

        Returns
        -------
        Mapping[str, Any]
        """
        return self.settings.get(name) or {}

    @cached_property
    def end(self) -> datetime:
        """The end of the run."""
        if "ntimes" in _mapping(
            self._namelist_overrides.get("time_stepping", {}),
            "its time_stepping override",
        ):
            msg = f"step {self.name!r} overrides ntimes, which sets when it ends"
            raise PlanUnknownError(msg)
        return self._date("end_date")

    @property
    def seconds(self) -> float:
        """How long the run is, in model time: `ntimes` steps when the step overrides
        it, else from its start to its end.
        """
        steps = _mapping(
            self._namelist_overrides.get("time_stepping", {}),
            "its time_stepping override",
        )
        if "ntimes" in steps:
            stepping = self.group("time_stepping")
            what = f"the time stepping of step {self.name!r}"
            return _positive(stepping, "ntimes", what) * _positive(stepping, "dt", what)
        return (self.end - self.start).total_seconds()

    @property
    def _continued(self) -> "PlannedRun | None":
        """The run of this workplan or another whose last restart this one starts from."""
        config = self._directive(ContinuanceDirective.key())
        if config is None or ContinuanceDirective.KEY_TIMESTAMP in config:
            return None
        sources = ContinuanceDirective.referenced_steps(config)
        return self._runs.get(sources[0]) if sources else None

    @cached_property
    def start(self) -> datetime:
        """The start of the run: the restart `continue-from` selects, else the
        blueprint's start date.
        """
        config = self._directive(ContinuanceDirective.key())
        if config is None:
            return self._date("start_date")
        if ContinuanceDirective.KEY_TIMESTAMP in config:
            return ContinuanceDirective.parse_timestamp(
                config[ContinuanceDirective.KEY_TIMESTAMP]
            )
        if (upstream := self._continued) is not None:
            # A chain can be longer than Python's call stack: settle the restarts
            # from its first segment on, so that no segment has to ask back.
            chain = [upstream]
            while "last_restart" not in vars(chain[-1]) and (
                before := chain[-1]._continued
            ):
                chain.append(before)
            for run in reversed(chain):
                _ = run.last_restart
            return upstream.last_restart
        path = Path(str(config.get(ContinuanceDirective.KEY_PATH)))
        try:
            restart = RestartFile.find(path)
        except (ValueError, OSError):
            restart = None
        if restart is None:
            msg = f"the restart it continues from is not on this machine ({path})"
            raise PlanUnknownError(msg)
        return restart.timestamp

    @cached_property
    def last_restart(self) -> datetime:
        """The time of the last restart the run writes, or of the parent restart a
        `nest_ic` step interpolates to a child grid.
        """
        if self.emitted is None and isinstance(self._loaded, NestIcBlueprint):
            try:
                return RestartFile(path=self._loaded.parent_rst).timestamp
            except ValueError as err:
                msg = f"the parent_rst of step {self.name!r} names no restart time"
                raise PlanUnknownError(msg) from err
        output = self.group("basic_output_settings")
        what = f"the restart output of step {self.name!r}"
        if not output.get("wrt_file_rst") or output.get("monthly_restarts"):
            msg = f"{what} is off, or written once a month"
            raise PlanUnknownError(msg)
        period = _positive(output, "output_period_rst", what)
        count = self._periods(period)
        if count < 1:
            msg = f"step {self.name!r} is shorter than its restart period"
            raise PlanUnknownError(msg)
        return self.start + timedelta(seconds=count * period)

    def _periods(self, period: float) -> int:
        """How many whole periods of `period` seconds the run holds."""
        return math.floor((self.end - self.start).total_seconds() / period + _ROUNDING)

    @cached_property
    def boundary_output(self) -> tuple[FileTimes, ...]:
        """The boundary files the run extracts for a nested child, by their records.

        ROMS writes a record every period from one period after the start, and
        starts a file every ``nrpf_extract`` records.
        """
        extract = self.group("extract_data_settings")
        what = f"the boundary extraction of step {self.name!r}"
        if not extract.get("do_extract"):
            msg = f"{what} is off"
            raise PlanUnknownError(msg)
        period = _positive(extract, "output_period_extract", what)
        per_file = int(_positive(extract, "nrpf_extract", what))
        count = self._periods(period)

        def at(record: int) -> datetime:
            return self.start + timedelta(seconds=record * period)

        return tuple(
            _file_times(_BOUNDARY, at(done + 1), at(min(done + per_file, count)))
            for done in range(0, count, per_file)
        )

    @property
    def writes_sensitivities(self) -> bool:
        """Whether the run writes the carbonate sensitivities a CDR-LiTE run reads."""
        gas = self.group("cdr_gas_exch_output_settings")
        return bool(gas.get("do_cdr_gas_exch_output"))

    @cached_property
    def silent_sensitivity_sources(self) -> tuple[str, ...]:
        """The steps `carbonate-sensitivity-from` names that write no sensitivities."""
        config = self._directive(CarbonateSensitivityDirective.key())
        if config is None:
            return ()
        return tuple(
            token
            for token in CarbonateSensitivityDirective.referenced_steps(config)
            if not self._runs.get(token).writes_sensitivities
        )

    @property
    def has_sensitivity_directive(self) -> bool:
        """Whether the step has a `carbonate-sensitivity-from` directive."""
        return self._directive(CarbonateSensitivityDirective.key()) is not None

    @property
    def lists_forcing(self) -> bool:
        """Whether the blueprint names forcing files, of any kind."""
        return any(self._listed(kind) for kind in FORCING_KINDS)

    @cached_property
    def sensitivity_output(self) -> tuple[FileTimes, ...]:
        """The ``_cdrgas`` files the run writes, by their records.

        ROMS writes one extra record at the start and one at the end of the run,
        which do not count toward ``nrpf_cdr_gas``, so together the files span
        the whole run.
        """
        gas = self.group("cdr_gas_exch_output_settings")
        what = f"the CDR gas-exchange output of step {self.name!r}"
        per_file = int(_positive(gas, "nrpf_cdr_gas", what))
        times = self._gas_record_times
        files = [times[i : i + per_file] for i in range(0, len(times), per_file)] or [
            []
        ]
        files[0] = [self.start, *files[0]]
        files[-1] = [*files[-1], self.end]
        return tuple(_file_times(_SENSITIVITY, file[0], file[-1]) for file in files)

    @cached_property
    def sensitivity_records(self) -> SourceRecords:
        """The carbonate sensitivity records the run writes, in days after `EPOCH`:
        one each at the start and the end, and one every period or month, at the
        middle of what it averages when the output is averaged.
        """
        times = [self.start, *self._gas_record_times, self.end]
        return SourceRecords(
            f"step {self.name!r}", [(time - EPOCH) / _DAY for time in times]
        )

    @cached_property
    def _gas_record_times(self) -> list[datetime]:
        """The times of the periodic records of the run's ``_cdrgas`` files."""
        gas = self.group("cdr_gas_exch_output_settings")
        if gas.get("cdr_gas_monthly_averages"):
            # UCLA ROMS closes an average at each month start, whatever the period
            closes = [
                end for _, end in _months(self.start, self.end) if end <= self.end
            ]
            opens = [self.start, *closes]
            return [a + (b - a) / 2 for a, b in zip(opens, closes, strict=False)]
        what = f"the CDR gas-exchange output of step {self.name!r}"
        period = _positive(gas, "output_period_cdr_gas", what)
        lag = 0.5 if gas.get("wrt_cdr_gas_avg") else 0.0
        return [
            self.start + timedelta(seconds=(record - lag) * period)
            for record in range(1, self._periods(period) + 1)
        ]

    @cached_property
    def sensitivity_sources(self) -> tuple[SourceRecords, ...] | None:
        """The carbonate sensitivities the run is given, in the order ROMS reads
        them; empty when it is given none, and `None` for a climatology, which
        spans any run.
        """
        config = self._directive(CarbonateSensitivityDirective.key())
        if config is None:
            paths = self._listed(_SENSITIVITY)
        elif CarbonateSensitivityDirective.KEY_PATH in config:
            paths = self._source_files(CarbonateSensitivityFile, config)
        else:
            return tuple(
                self._runs.get(token).sensitivity_records
                for token in CarbonateSensitivityDirective.referenced_steps(config)
            )
        records = []
        for path in paths:
            axis = self._runs.files.sensitivity_times(path)
            assert axis.reference is not None
            if axis.reference.cyclic:
                return None
            records.append(
                SourceRecords.placed(str(path), axis, axis.reference.date, EPOCH)
            )
        return tuple(records)

    def _listed(self, kind: str) -> list[Path]:
        """The files the blueprint lists for a forcing kind."""
        forcing = _mapping(self.blueprint.get("forcing") or {}, "its forcing")
        dataset = _mapping(forcing.get(kind) or {}, f"its {kind} forcing")
        try:
            return [Path(str(r["location"])) for r in dataset.get("data") or ()]
        except (KeyError, TypeError) as err:
            msg = f"its {kind} forcing does not list files"
            raise PlanUnknownError(msg) from err

    def _source_files(
        self, file_cls: type[TimestampedOutputFile], config: Mapping[str, t.Any]
    ) -> list[Path]:
        """The files under a directive's `path` sources, which must be on this machine."""
        sources = split_sources(config[SOURCE_KEY_PATH], SOURCE_DELIMITER)
        found = [
            path
            for source in sources
            for path in self._runs.files.found(file_cls, source)
        ]
        return list(dict.fromkeys(found))

    def forcing_counts(self, *, read_files: bool) -> tuple[ForcingCount, ...]:
        """Count the forcing files the run reads, by kind.

        C-Star gives ROMS only the files that hold records the run's window
        needs (:func:`~cstar.roms.forcing_window.files_in_window`), so files are
        counted against the step's own window, not the producer's.

        Parameters
        ----------
        read_files : bool
            Open the files that exist to see which the window needs. Without it,
            every listed file counts as one the run may read.

        Returns
        -------
        tuple[ForcingCount, ...]
            One entry per kind with files.
        """
        counts = []
        for kind in FORCING_KINDS:
            least, most = self._count(kind, read_files=read_files)
            if most:
                counts.append(ForcingCount(kind, least, most))
        return tuple(counts)

    def _count(self, kind: str, *, read_files: bool) -> tuple[int, int]:
        """Count the files of one forcing kind: the fewest and the most."""
        directives: dict[
            str, type[NestingDirective] | type[CarbonateSensitivityDirective]
        ] = {
            _BOUNDARY: NestingDirective,
            _SENSITIVITY: CarbonateSensitivityDirective,
        }
        directive = directives.get(kind)
        config = self._directive(directive.key()) if directive else None
        if directive is None or config is None:
            if paths := self._listed(kind):
                return self._count_files(paths, read_files=read_files)
            return self._count_generated(kind)

        planned: list[FileTimes] = []
        if directive.KEY_PATH in config:
            file_cls = BoundaryFile if kind == _BOUNDARY else CarbonateSensitivityFile
            paths = self._source_files(file_cls, config)
            if child := config.get(NestingDirective.KEY_CHILD_NAME):
                # as `NestingDirective` picks them
                prefix = f"{child}{BoundaryFile.SUFFIX}."
                paths = [path for path in paths if path.name.startswith(prefix)]
            return self._count_files(paths, read_files=read_files)
        for token in dict.fromkeys(directive.referenced_steps(config)):
            source = self._runs.get(token)
            planned += (
                source.boundary_output
                if kind == _BOUNDARY
                else source.sensitivity_output
            )
        needed = sum(files_in_window(planned, self.start, self.end))
        return needed, needed

    def _count_files(
        self, paths: Sequence[Path], *, read_files: bool
    ) -> tuple[int, int]:
        """Count the listed files the window needs; a file that is not here may be."""
        if not read_files:
            return 0, len(paths)
        here = [path for path in paths if self._runs.files.present(path)]
        times = [self._runs.files.span(path) for path in here]
        needed = sum(files_in_window(times, self.start, self.end))
        return needed, needed + len(paths) - len(here)

    def _count_generated(self, kind: str) -> tuple[int, int]:
        """Count the files the producer of a deferred step will write for a kind."""
        if self.emitted is None:
            return 0, 0
        return generated_files(self.emitted, kind, self.start, self.end)


def generated_files(
    emitted: EmittedRun, kind: str, start: datetime, end: datetime
) -> tuple[int, int]:
    """Count the files a producer writes for a forcing kind that a window needs.

    Parameters
    ----------
    emitted : EmittedRun
        The run the producer emits; its dates are the window the files cover.
    kind : str
        The forcing kind, one of `FORCING_KINDS`.
    start : datetime
        The start of the window.
    end : datetime
        The end of the window.

    Returns
    -------
    tuple[int, int]
        The fewest and the most files. They differ for a source that is grouped
        into files only once its data is read.
    """
    produced = emitted.blueprint["runtime_params"]
    first, last = (planned_date(produced[key]) for key in ("start_date", "end_date"))
    # a source has a record on either side of the window where it can
    months = _months(first, last)
    around = _months(first - _DAY, last + _DAY)
    by_month = [
        _file_times(kind, month, after - timedelta(hours=1)) for month, after in around
    ]
    needed = max(1, sum(files_in_window(by_month, start, end)))
    within = max(1, sum(month < end and start < after for month, after in months))
    least = most = 0
    for source in emitted.forcing:
        if source.kind != kind:
            continue
        least += within if source.monthly else 1
        most += 1 if source.monthly is False else needed
    return least, most
