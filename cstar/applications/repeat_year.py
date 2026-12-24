"""Copy one year of carbonate sensitivities to later years.

A CDR-LiTE run reads ``ddic_dco2`` and ``ddic_dalk`` from the ``_cdrgas`` files
of an earlier run with MARBL, by date. A run longer than that one needs its last
year again. ucla-roms repeats a series only with one fixed length, which drifts
by a day at a leap year, so this application writes dated copies.
"""

import calendar
import contextlib
import os
import statistics
import typing as t
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from itertools import pairwise
from pathlib import Path

import netCDF4
import numpy as np
from pydantic import Field, model_validator

import cstar
from cstar.applications.core import (
    ApplicationDefinition,
    ArtifactKind,
    ArtifactSpec,
    RunnerResult,
    register_application,
)
from cstar.base.exceptions import CstarError
from cstar.base.log import get_logger
from cstar.entrypoint.runner import BlueprintRunner
from cstar.execution.file_system import JobFileSystemManager
from cstar.execution.handler import ExecutionStatus
from cstar.orchestration.models import Blueprint
from cstar.roms.input_dataset import (
    CARBONATE_SENSITIVITY_VARIABLES,
    read_model_reference_date,
)
from cstar.roms.outputs import TIMESTAMP_GLOB, CarbonateSensitivityFile

APP_NAME: t.Final[str] = "repeat_year"
"""The unique identifier for the repeat_year application type."""
_APP_NAME_LONG: t.Final[str] = "Carbonate Sensitivity Year Repeater"
"""The long-form application name."""

log = get_logger(__name__)

PARTIAL_SUFFIX: t.Final[str] = ".partial"
"""Appended to the name of a copy until it is complete and checked, so that no
search for `_cdrgas` files finds it."""

_FIELDS: t.Final[tuple[str, ...]] = ("ddic_dco2", "ddic_dalk")
"""The sensitivities ROMS reads."""
_TIME: t.Final[str] = CarbonateSensitivityFile.TIME_VARIABLE
"""The time of a record, which decides the year it belongs to."""
_ALK_TIME: t.Final[str] = "ddic_dalk_time"
"""The time ROMS reads `ddic_dalk` by; it must equal `_TIME`."""
_TIME_VARIABLES: t.Final[frozenset[str]] = frozenset(
    {_TIME, _ALK_TIME, "ocean_time", "avg_begin_time", "avg_end_time"}
)
"""The time variables a `_cdrgas` file holds, all of which move with a record."""
_UNITS_PER_DAY: t.Final[dict[str, int]] = {"days": 1, "second": 86400, "seconds": 86400}
"""How much a time variable of the given `units` advances in a day."""
_SPACING_LIMIT: t.Final[float] = 1.5
"""A year is whole only if no distance between its records, or to its ends,
reaches this many times the usual one. A day missing beside the instantaneous
record that opens or closes a segment leaves exactly 1.5."""
_DAY: t.Final[timedelta] = timedelta(days=1)


class RepeatYearBlueprint(Blueprint):
    """A blueprint that copies one year of carbonate sensitivity files to later
    years.
    """

    application: str = APP_NAME
    """The application identifier."""
    sources: list[Path] = Field(min_length=1)
    """Folders or `_cdrgas` files that hold the source year, in time order, such
    as the outputs of the segments of a run."""
    source_year: int = Field(ge=1, le=9998)
    """The year to copy."""
    years: list[int] = Field(min_length=1)
    """The later years to write a copy for."""
    schema_version: str = "1.0.0"
    """The current schema version for this blueprint."""

    @model_validator(mode="after")
    def _years_are_later(self) -> "RepeatYearBlueprint":
        """Refuse doubled years and years that are not after the source year."""
        if doubled := sorted({y for y in self.years if self.years.count(y) > 1}):
            msg = f"years lists {doubled} more than once"
            raise ValueError(msg)
        if bad := [y for y in self.years if not self.source_year < y <= 9998]:
            msg = (
                f"years must be later than source_year {self.source_year} "
                f"(and at most 9998): {bad}"
            )
            raise ValueError(msg)
        return self


@dataclass(frozen=True)
class _Record:
    """One record of a source file."""

    path: Path
    """The file that holds it."""
    index: int
    """Its position on the file's `time` dimension."""
    when: datetime
    """Its `ddic_dco2_time` as a date, to the whole second."""


@dataclass(frozen=True)
class _Layout:
    """What the files of a source must share to be written into one file."""

    reference: datetime
    """The model reference date."""
    sizes: dict[str, int]
    """The sizes of the dimensions other than `time`."""
    variables: dict[str, tuple[str, tuple[str, ...], str]]
    """The variables on `time`: their type, dimensions and `units`."""


@dataclass
class _SourceYear:
    """The records of the source year and what was left out of it."""

    records: list[_Record] = field(default_factory=list)
    """The records, in time order, one for each time."""
    left_out: int = 0
    """How many records repeated a time."""
    differing: int = 0
    """How many of those differ from the record kept."""


@contextlib.contextmanager
def _reading(path: Path, what: str = "") -> Iterator[None]:
    """Name the file when netCDF cannot read it."""
    try:
        yield
    except (OSError, RuntimeError) as err:
        msg = f"{path} cannot be read{what}: {err}"
        raise CstarError(msg) from err


def _open(path: Path) -> netCDF4.Dataset:
    """Open a file to read its values exactly as stored."""
    with _reading(path):
        ds = netCDF4.Dataset(path)
    ds.set_auto_maskandscale(False)
    ds.set_auto_chartostring(False)
    return ds


class _Sources:
    """Records of the source files, with one file open at a time."""

    def __init__(self) -> None:
        self._path: Path | None = None
        self._ds: netCDF4.Dataset | None = None

    def dataset(self, path: Path) -> netCDF4.Dataset:
        """Return `path`, open."""
        if path != self._path or self._ds is None:
            self.close()
            self._ds, self._path = _open(path), path
        return self._ds

    def value(self, record: _Record, name: str) -> np.ndarray:
        """Read one variable of one record."""
        with _reading(record.path, f" at {record.when} ({name})"):
            return np.asarray(self.dataset(record.path)[name][record.index])

    def close(self) -> None:
        """Close the open file, if any."""
        if self._ds is not None:
            self._ds.close()
        self._ds = self._path = None


def _find_files(sources: Sequence[Path]) -> list[CarbonateSensitivityFile]:
    """The `_cdrgas` files of the sources, in the order given."""
    # deferred: the resolver imports much of Forge
    from cstar.applications.forge.resolve import find_carbonate_sensitivity_files

    files: list[CarbonateSensitivityFile] = []
    for source in sources:
        try:
            if source.is_dir():
                files.extend(find_carbonate_sensitivity_files(source))
            elif source.is_file():
                files.append(CarbonateSensitivityFile(path=source))
            else:
                msg = f"no file or folder at source {source}"
                raise CstarError(msg)
        except FileNotFoundError as err:
            raise CstarError(str(err)) from err
        except ValueError as err:  # a file name the pattern or the date refuses
            msg = (
                f"{source} is not, or holds a file that is not, a whole "
                f"{CarbonateSensitivityFile.LABEL} file named "
                f"<base>{CarbonateSensitivityFile.SUFFIX}.<14-digit timestamp>.nc: {err}"
            )
            raise CstarError(msg) from err
    for file in files:
        if file.is_partitioned:
            msg = f"{file.path} is not a whole {CarbonateSensitivityFile.LABEL} file"
            raise CstarError(msg)
    return files


def _scan(path: Path) -> tuple[_Layout, list[_Record]]:
    """Read the layout of a file and the time of each of its records.

    Parameters
    ----------
    path : Path
        A `_cdrgas` file.

    Returns
    -------
    tuple[_Layout, list[_Record]]

    Raises
    ------
    CstarError
        If the file cannot be read, has no record, lacks a variable or a
        reference date, or its two forcing times differ.
    """
    ds = _open(path)
    with ds, _reading(path):
        if missing := [
            n for n in CARBONATE_SENSITIVITY_VARIABLES if n not in ds.variables
        ]:
            msg = f"{path} has no {', '.join(missing)}"
            raise CstarError(msg)
        if "time" not in ds.dimensions or len(ds.dimensions["time"]) == 0:
            msg = f"{path} has no records"
            raise CstarError(msg)
        try:
            recorded = read_model_reference_date(path)
        except ValueError as err:
            msg = f"{path} cannot be read: {err}"
            raise CstarError(msg) from err
        if recorded is None:
            msg = (
                f"{path} records no model reference date (an `ocean_time` long_name "
                "of the form 'Time since YYYY/MM/DD')"
            )
            raise CstarError(msg)

        variables: dict[str, tuple[str, tuple[str, ...], str]] = {}
        for name, var in ds.variables.items():
            on_time = "time" in var.dimensions
            if name in _TIME_VARIABLES and var.dimensions != ("time",):
                msg = f"{path}: {name} is not on `time` alone: {var.dimensions}"
                raise CstarError(msg)
            if name == "time" or (
                on_time and name.endswith("_time") and name not in _TIME_VARIABLES
            ):
                msg = f"{path}: {name} is a time variable this application cannot move"
                raise CstarError(msg)
            if on_time and var.dimensions[0] != "time":
                msg = f"{path}: {name} does not have `time` as its first dimension"
                raise CstarError(msg)
            if name in _FIELDS and not on_time:
                msg = f"{path}: {name} is not on `time`"
                raise CstarError(msg)
            if not on_time:
                continue
            units = str(getattr(var, "units", ""))
            if name in _TIME_VARIABLES and units not in _UNITS_PER_DAY:
                msg = f"{path}: {name} is not a time in seconds or days: {units!r}"
                raise CstarError(msg)
            variables[name] = (str(var.dtype), var.dimensions, units)

        times = np.asarray(ds[_TIME][:], dtype=float)
        alk_times = np.asarray(ds[_ALK_TIME][:], dtype=float)
        layout = _Layout(
            reference=recorded.date,
            sizes={n: len(d) for n, d in ds.dimensions.items() if n != "time"},
            variables=variables,
        )

    records = []
    for index, (days, alk_days) in enumerate(zip(times, alk_times, strict=True)):
        try:
            when = recorded.date + timedelta(seconds=round(float(days) * 86400))
        except (ValueError, OverflowError) as err:
            msg = f"{path}: record {index} has no usable {_TIME}: {days}"
            raise CstarError(msg) from err
        if alk_days != days:
            msg = (
                f"{path}: {_ALK_TIME} differs from {_TIME} at {when} "
                f"({alk_days} and {days})"
            )
            raise CstarError(msg)
        records.append(_Record(path, index, when))
    return layout, records


def _source_year(files: Sequence[Path], year: int) -> tuple[_Layout, _SourceYear]:
    """Choose the records of the source year from the files.

    These are the records later than the start of `year` and no later than its
    end, in the order of the files. Of records with one time the first is kept,
    as the model does.

    Parameters
    ----------
    files : Sequence[Path]
        The files, in time order.
    year : int
        The source year.

    Returns
    -------
    tuple[_Layout, _SourceYear]

    Raises
    ------
    CstarError
        If a file is refused (`_scan`), the files do not share a layout, or
        their times go back.
    """
    start, end = datetime(year, 1, 1), datetime(year + 1, 1, 1)
    layout: _Layout | None = None
    chosen = _SourceYear()
    last: _Record | None = None
    sources = _Sources()
    # apart from `sources`, so that comparing doubles does not reopen two files
    kept = _Sources()
    try:
        for path in files:
            found, records = _scan(path)
            if layout is None:
                layout = found
            elif found != layout:
                msg = (
                    f"{path} and {files[0]} differ in reference date, grid or "
                    f"variables: {found} and {layout}"
                )
                raise CstarError(msg)
            for record in records:
                if last is not None and record.when < last.when:
                    msg = (
                        f"times go back: {record.path} holds {record.when} after "
                        f"{last.when} in {last.path}; list the sources in time order"
                    )
                    raise CstarError(msg)
                last = record
                if not start < record.when <= end:
                    continue
                if chosen.records and chosen.records[-1].when == record.when:
                    chosen.left_out += 1
                    first = chosen.records[-1]
                    chosen.differing += any(
                        not np.array_equal(
                            kept.value(first, name),
                            sources.value(record, name),
                            equal_nan=True,
                        )
                        for name in _FIELDS
                    )
                    continue
                chosen.records.append(record)
    finally:
        sources.close()
        kept.close()
    assert layout is not None
    return layout, chosen


def _require_whole(records: Sequence[_Record], year: int) -> None:
    """Refuse a source year with a stretch that lacks records.

    Parameters
    ----------
    records : Sequence[_Record]
        The records of the year, in time order.
    year : int
        The source year.

    Raises
    ------
    CstarError
        If there are too few records to tell their spacing, or a distance
        between them, or to either end of the year, is too long.
    """
    if len(records) < 2:
        held = f"only {records[0].when} ({records[0].path})" if records else "none"
        msg = f"the source year {year} is not whole: of its records there is {held}"
        raise CstarError(msg)
    marks = [
        (datetime(year, 1, 1), "start of the year"),
        *((r.when, str(r.path)) for r in records),
        (datetime(year + 1, 1, 1), "end of the year"),
    ]
    usual = timedelta(
        seconds=statistics.median(
            (b.when - a.when).total_seconds() for a, b in pairwise(records)
        )
    )
    for (before, first), (after, second) in pairwise(marks):
        if after - before >= _SPACING_LIMIT * usual:
            msg = (
                f"the source year {year} is not whole: no record between {before} "
                f"({first}) and {after} ({second}), where records are {usual} apart"
            )
            raise CstarError(msg)


def _copy_dates(
    records: Sequence[_Record], source_year: int, year: int
) -> list[tuple[timedelta, _Record]]:
    """Say which records the copy for `year` holds, and how far each moves.

    A record keeps its month, day and time of day, and the one that ends the
    source year ends the new one. A 29 February that the source year lacks takes
    the records of 28 February; one the new year lacks is left out.

    Parameters
    ----------
    records : Sequence[_Record]
        The records of the source year.
    source_year : int
        The source year.
    year : int
        The year of the copy.

    Returns
    -------
    list[tuple[timedelta, _Record]]
        The whole number of days each record moves by, in the order of the copy.
    """
    leap = [calendar.isleap(y) for y in (source_year, year)]
    end = datetime(source_year + 1, 1, 1)
    moves: list[tuple[timedelta, _Record]] = []
    for record in records:
        when = record.when
        if when == end:
            moves.append((datetime(year + 1, 1, 1) - end, record))
            continue
        day = (when.month, when.day)
        if day != (2, 29) or leap[1]:
            moves.append((when.replace(year=year).date() - when.date(), record))
        if day == (2, 28) and leap[1] and not leap[0]:
            leap_day = datetime(year, 2, 29).date()
            moves.append((leap_day - when.date(), record))
    return sorted(moves, key=lambda move: move[1].when + move[0])


def _moved(value: np.ndarray, var: netCDF4.Variable, days: int) -> np.ndarray:
    """Add `days` to a time, leaving a missing value as it is."""
    fill = getattr(var, "_FillValue", netCDF4.default_fillvals.get(var.dtype.str[1:]))
    if not np.isfinite(value) or value == fill:
        return value
    return value + var.dtype.type(days * _UNITS_PER_DAY[var.units])


def _define(
    target: netCDF4.Dataset, source: netCDF4.Dataset, attrs: dict[str, t.Any]
) -> None:
    """Give `target` the dimensions, variables and attributes of `source`, and
    the values of its variables that are not on `time`.
    """
    target.set_auto_maskandscale(False)
    target.set_auto_chartostring(False)
    target.set_fill_off()
    target.setncatts({n: source.getncattr(n) for n in source.ncattrs()} | attrs)
    for name, dim in source.dimensions.items():
        target.createDimension(name, None if name == "time" else len(dim))
    for name, var in source.variables.items():
        atts = {n: var.getncattr(n) for n in var.ncattrs()}
        options: dict[str, t.Any] = {"fill_value": atts.pop("_FillValue", None)}
        if source.data_model.startswith("NETCDF4"):
            filters = var.filters() or {}
            options |= {
                key: filters[key]
                for key in ("zlib", "shuffle", "complevel", "fletcher32")
                if key in filters
            }
            if isinstance(chunks := var.chunking(), list):
                options["chunksizes"] = chunks
        new = target.createVariable(name, var.dtype, var.dimensions, **options)
        new.set_auto_maskandscale(False)
        new.set_auto_chartostring(False)
        new.setncatts(atts)
        if "time" not in var.dimensions:
            new[...] = var[...]


def _write_copy(
    path: Path,
    moves: Sequence[tuple[timedelta, _Record]],
    layout: _Layout,
    sources: _Sources,
    attrs: dict[str, t.Any],
) -> None:
    """Write the records of one year, one at a time.

    Parameters
    ----------
    path : Path
        The file to write.
    moves : Sequence[tuple[timedelta, _Record]]
        The records and the days each moves by (`_copy_dates`).
    layout : _Layout
        The layout of the source files.
    sources : _Sources
        The open source file.
    attrs : dict[str, Any]
        Global attributes to add to those of the first source file.
    """
    first = sources.dataset(moves[0][1].path)
    with netCDF4.Dataset(path, "w", format=first.data_model) as target:
        _define(target, first, attrs)
        for position, (shift, record) in enumerate(moves):
            for name in layout.variables:
                value = sources.value(record, name)
                if name in _TIME_VARIABLES:
                    var = sources.dataset(record.path)[name]
                    value = _moved(value, var, shift // _DAY)
                target[name][position] = value


def _check_copy(
    path: Path, moves: Sequence[tuple[timedelta, _Record]], sources: _Sources
) -> None:
    """Read a copy back and compare it with its source.

    Parameters
    ----------
    path : Path
        The written copy.
    moves : Sequence[tuple[timedelta, _Record]]
        The records it was written from.
    sources : _Sources
        The open source file.

    Raises
    ------
    CstarError
        If its times do not strictly increase, or a record differs from its
        source in a sensitivity, or in a time by other than its move.
    """
    with contextlib.closing(_open(path)) as copy, _reading(path):
        for name in (_TIME, _ALK_TIME):
            times = np.asarray(copy[name][:])
            if len(times) != len(moves) or not np.all(np.diff(times) > 0):
                msg = f"{path}: {name} does not hold {len(moves)} increasing times"
                raise CstarError(msg)
        for position, (shift, record) in enumerate(moves):
            for name in (_TIME, _ALK_TIME):
                source = sources.value(record, name)
                units = sources.dataset(record.path)[name].units
                moved = source + source.dtype.type(
                    (shift // _DAY) * _UNITS_PER_DAY[units]
                )
                if copy[name][position] != moved:
                    msg = (
                        f"{path}: {name} of record {position} is not {record.when} "
                        f"of {record.path} moved by {shift // _DAY} days"
                    )
                    raise CstarError(msg)
            for name in _FIELDS:
                written = np.asarray(copy[name][position])
                source = sources.value(record, name)
                if written.tobytes() != source.tobytes():
                    msg = (
                        f"{path}: {name} of record {position} differs from its source, "
                        f"{record.when} in {record.path}"
                    )
                    raise CstarError(msg)


class RepeatYearRunner(BlueprintRunner[RepeatYearBlueprint]):
    """Write copies of a year of carbonate sensitivities."""

    application: str = APP_NAME
    """The application identifier."""

    @t.override
    async def run(self) -> RunnerResult[RepeatYearBlueprint]:
        """Process the blueprint.

        Returns
        -------
        RunnerResult
            The result of the blueprint processing.
        """
        self.log.info(f"Running repeat year application for {self.blueprint}")

        self._repeat_year()
        self.add_state(ExecutionStatus.COMPLETED)
        return self.result

    def _repeat_year(self) -> list[Path]:
        """Write one file for each year of the blueprint.

        Returns
        -------
        list[Path]
            The files written.

        Raises
        ------
        CstarError
            If the source files are refused, or a copy differs from its source.
        """
        blueprint = self.blueprint
        source_year = blueprint.source_year
        files = _find_files(blueprint.sources)
        layout, chosen = _source_year([f.path for f in files], source_year)
        _require_whole(chosen.records, source_year)
        log.info(
            "Source year %d: %d records. Left out %d with the time of an earlier "
            "one, %d of which differ from it.",
            source_year,
            len(chosen.records),
            chosen.left_out,
            chosen.differing,
        )

        output_dir = JobFileSystemManager(blueprint.effective_working_dir).output_dir
        end = datetime(source_year + 1, 1, 1)
        if (final := chosen.records[-1].when) != end:
            log.warning(
                "The source year %d ends at %s, not at %s: the copy of each year ends "
                "that much early, and a run that ends on 1 January is refused at its "
                "start.",
                source_year,
                final,
                end,
            )
        used = dict.fromkeys(record.path for record in chosen.records)
        named = next(f for f in files if f.path in used)
        base = Path(named.base).name

        planned = []
        for year in blueprint.years:
            moves = _copy_dates(chosen.records, source_year, year)
            shift, first = moves[0]
            path = CarbonateSensitivityFile.from_parts(
                base, first.when + shift, directory=output_dir
            ).path
            planned.append((year, path, moves))
        _refuse_other_copies(output_dir, [path for _, path, _ in planned])
        output_dir.mkdir(parents=True, exist_ok=True)

        written = []
        sources = _Sources()
        try:
            for year, path, moves in planned:
                partial = path.with_name(path.name + PARTIAL_SUFFIX)
                attrs = {
                    "repeated_from_year": source_year,
                    "repeated_source_files": ", ".join(str(p) for p in used),
                    "repeated_by": f"cstar-ocean {cstar.__version__}",
                }
                try:
                    _write_copy(partial, moves, layout, sources, attrs)
                    _check_copy(partial, moves, sources)
                    os.replace(partial, path)
                except (OSError, RuntimeError) as err:
                    msg = f"{partial} cannot be written: {err}"
                    raise CstarError(msg) from err
                log.info("Wrote %s: %d records of %d.", path, len(moves), year)
                written.append(path)
        finally:
            sources.close()
        return written


def _refuse_other_copies(folder: Path, planned: Sequence[Path]) -> None:
    """Refuse a folder that holds `_cdrgas` files other than those to be written.

    A reader of the folder would take them for copies of this run.

    Raises
    ------
    CstarError
        If there are such files. None is removed.
    """
    pattern = f"*{CarbonateSensitivityFile.SUFFIX}.{TIMESTAMP_GLOB}*.nc"
    if others := sorted(set(folder.rglob(pattern)) - set(planned)):
        msg = (
            f"{folder} already holds {CarbonateSensitivityFile.LABEL} files that this "
            f"run does not write: {', '.join(map(str, others))}. Move them, or use "
            "another run."
        )
        raise CstarError(msg)


@register_application
class RepeatYearApplication(
    ApplicationDefinition[RepeatYearBlueprint, RepeatYearRunner],
):
    """Register the components used to repeat a year of carbonate sensitivities."""

    name = APP_NAME
    long_name = _APP_NAME_LONG
    runner = RepeatYearRunner
    blueprint = RepeatYearBlueprint

    @t.override
    def artifacts(self, blueprint: RepeatYearBlueprint) -> Sequence[ArtifactSpec]:
        """Declare the copies a run leaves, as `carbonate-sensitivity-from` reads
        them.

        Parameters
        ----------
        blueprint : RepeatYearBlueprint
            The blueprint of the step.

        Returns
        -------
        Sequence[ArtifactSpec]
            The `_cdrgas` pattern.
        """
        # a manager on a placeholder root only spells the layout; it touches no disk
        fs = JobFileSystemManager(Path("/"))
        output = fs.output_dir.relative_to(fs.root_dir)
        name = f"*{CarbonateSensitivityFile.SUFFIX}.{TIMESTAMP_GLOB}.nc"
        return [
            ArtifactSpec(
                kind=ArtifactKind.gas_exchange, pattern=(output / name).as_posix()
            )
        ]

    @t.override
    def protected_variables(self) -> Sequence[str]:
        """Name the variables compression must keep exact.

        Returns
        -------
        Sequence[str]
            The variables ROMS reads from the copies.
        """
        return CARBONATE_SENSITIVITY_VARIABLES
