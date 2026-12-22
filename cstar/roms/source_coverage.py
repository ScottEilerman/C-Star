"""Check that forcing files gathered from several sources cover a run without gaps.

ucla-roms reads a forcing file's time values as days since the namelist
reference date, takes the two records that bracket the model time, and
interpolates linearly between them however far apart they are. Forcing a
workplan directive gathers from several sources (`nest-from`,
`carbonate-sensitivity-from`) with one segment missing therefore gives the run
data interpolated across the hole with no message, and forcing that ends before
the run's end stops ROMS only when the model time passes its last record, after
the build and the queue. `check_source_coverage` refuses both before ROMS
starts, reading only each file's time variable.
"""

import math
import statistics
import typing as t
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import partial
from itertools import pairwise
from pathlib import Path

from cstar.base.exceptions import CstarError
from cstar.base.log import get_logger
from cstar.roms.input_dataset import (
    TimeAxis,
    first_piece_with_records,
    read_time_axis,
)

if t.TYPE_CHECKING:
    from cstar.roms.outputs import TimestampedOutputFile

log = get_logger(__name__)

SOURCE_GAP_FACTOR: t.Final[float] = 2.0
"""How many times the record spacing two consecutive records may lie apart
before the stretch between them counts as a gap.

The spacing is the median spacing of the whole source, or of either file's own
records where that is longer, so a source whose output period changes from one
segment to the next (an hourly spin-up followed by daily output) passes while a
missing segment does not. Monthly records (28 to 31 days apart) and the records
ucla-roms writes at the start and end of every `_cdrgas` run (half a period
from their neighbours) stay within it; one missing record at the source's own
period (spacing exactly twice) does too, so only longer gaps are refused.
Records at the same time (consecutive runs both write the time they share) are
never a gap."""

RECORD_TIME_TOLERANCE: t.Final[timedelta] = timedelta(seconds=1)
"""Slack when comparing record times: ROMS stores them in days, whose binary
rounding differs from the dates C-Star computes."""

_DAY: t.Final[timedelta] = timedelta(days=1)


@dataclass(frozen=True)
class _FileRecords:
    """The records read from one whole file of a source."""

    path: Path
    """The file the records were read from (one piece of a partitioned file)."""
    axis: TimeAxis
    """Its time variable and recorded reference date."""


def _whole_files(
    files: Sequence["TimestampedOutputFile"],
) -> list[list["TimestampedOutputFile"]]:
    """Group files into the whole files they make up, in the order given.

    The pieces of a partitioned file share one group, in partition order.

    Parameters
    ----------
    files : Sequence[TimestampedOutputFile]
        The files of a source.

    Returns
    -------
    list[list[TimestampedOutputFile]]
    """
    groups: dict[tuple[Path, str], list[TimestampedOutputFile]] = {}
    for file in files:
        # `<base><SUFFIX>.<ts>.<segment>.nc` -> `<base><SUFFIX>.<ts>`
        name = (
            file.path.name.rsplit(".", 2)[0] if file.is_partitioned else file.path.name
        )
        groups.setdefault((file.path.parent, name), []).append(file)
    return [sorted(group, key=lambda f: f.partition or 0) for group in groups.values()]


def _read(path: Path, variable: str) -> TimeAxis | None:
    """Read `variable` from `path`, naming the file if it cannot be read.

    Parameters
    ----------
    path : Path
        The netCDF file.
    variable : str
        The time variable.

    Returns
    -------
    TimeAxis | None
        None if the file has no such variable.

    Raises
    ------
    CstarError
        If the file cannot be read as netCDF.
    """
    try:
        return read_time_axis(path, variable)
    except Exception as err:
        msg = (
            f"Could not read {variable!r} from {path}: {err}. If the run that "
            "writes it has not finished, wait until it has."
        )
        raise CstarError(msg) from err


def _has_records(axis: TimeAxis | None) -> bool:
    """Whether a time axis was read and holds any record."""
    return axis is not None and bool(axis.values)


def _read_whole_file(
    pieces: Sequence["TimestampedOutputFile"],
    variable: str,
    preferred: int | None,
    missing_hint: str,
) -> tuple[_FileRecords | None, int | None]:
    """Read the time records of one whole file, opening one piece of a partitioned one.

    Every piece of a partitioned ROMS file carries the same records, except that
    a rank without points of a boundary extraction writes none; pieces are tried
    from the partition that held records last time, until one holds records.

    Parameters
    ----------
    pieces : Sequence[TimestampedOutputFile]
        The file, or the pieces of a partitioned file in partition order.
    variable : str
        The time variable.
    preferred : int | None
        The partition to try first.
    missing_hint : str
        Advice appended when a whole file lacks `variable`.

    Returns
    -------
    tuple[_FileRecords | None, int | None]
        The records (None if no piece holds any) and the partition to try first
        for the next file.

    Raises
    ------
    CstarError
        If a file, or every piece of a partitioned one, lacks `variable`, or a
        file cannot be read.
    """
    if not pieces[0].is_partitioned:
        path = pieces[0].path
        if (axis := _read(path, variable)) is None:
            msg = f"{path} has no {variable!r} variable. {missing_hint}".strip()
            raise CstarError(msg)
        return _FileRecords(path, axis), preferred

    paths = [piece.path for piece in pieces]
    preferred_index = next(
        (i for i, piece in enumerate(pieces) if piece.partition == preferred), None
    )

    def read(path: Path) -> TimeAxis | None:
        return _read(path, variable)

    axis, index, has_variable = first_piece_with_records(
        paths, read, _has_records, preferred_index
    )
    if axis is not None and index is not None:
        return _FileRecords(paths[index], axis), pieces[index].partition
    if not has_variable:
        msg = (
            f"No piece of {pieces[0].path.parent / pieces[0].path.name.rsplit('.', 2)[0]}"
            f".nc has a {variable!r} variable. {missing_hint}"
        ).strip()
        raise CstarError(msg)
    return None, preferred


def _median_spacing(values: Sequence[float], tolerance: float) -> float | None:
    """Return the median spacing of distinct sorted `values`, or None if fewer than two.

    Parameters
    ----------
    values : Sequence[float]
        Record times, in days.
    tolerance : float
        Spacings at or below this (in days) are repeats, not spacings.

    Returns
    -------
    float | None
    """
    spacings = [b - a for a, b in pairwise(sorted(values)) if b - a > tolerance]
    return statistics.median(spacings) if spacings else None


@dataclass(frozen=True)
class SourceRecords:
    """The records one file or run supplies."""

    label: str
    """What supplies them, for messages."""
    times: Sequence[float]
    """When they are, in days after an origin the sources share."""
    cut_from: Sequence[float] | None = None
    """The times of all its records, when `times` is only part of them. What counts
    as a gap follows from these."""

    @classmethod
    def placed(
        cls, label: str, axis: TimeAxis, reference: datetime, origin: datetime
    ) -> "SourceRecords":
        """The records of a file whose times count from `reference`."""
        shift = (reference - origin) / _DAY
        return cls(label, [shift + value for value in axis.values])

    def later_than(self, time: float) -> "SourceRecords":
        """The records later than `time`."""
        return SourceRecords(
            self.label,
            [t for t in self.times if t > time],
            cut_from=self.cut_from or self.times,
        )


def _duration(days: float) -> str:
    """Name a duration of `days`."""
    try:
        return str(timedelta(seconds=round(days * 86400)))
    except OverflowError:
        return f"{days:g} days"


def date_after(origin: datetime | None, days: float) -> str:
    """Name the time `days` after `origin`."""
    if origin is not None:
        try:
            return str(origin + timedelta(days=days))
        except OverflowError:
            pass
    return f"day {days:g} after the reference date"


@dataclass(frozen=True)
class _Gap:
    """A stretch without a record that a run reads across."""

    before: float
    """The last record before it, in days after the sources' origin."""
    after: float
    """The first record after it, likewise."""
    sources: tuple[int, int]
    """The positions of the sources those two records are from."""
    spacing: float
    """How far apart records are expected there, in days."""


def _gaps(sources: Sequence[SourceRecords], start: float, end: float) -> list[_Gap]:
    """Find the gaps between forcing records that a run reads across."""
    tolerance = RECORD_TIME_TOLERANCE / _DAY
    records = sorted((time, i) for i, r in enumerate(sources) for time in r.times)
    own_spacing = [_median_spacing(r.cut_from or r.times, tolerance) for r in sources]
    overall = _median_spacing([time for time, _ in records], tolerance)
    gaps = []
    for (before, i), (after, j) in pairwise(records):
        # a repeated time, or a gap the run never reads across
        if (
            overall is None
            or after - before <= tolerance
            or after <= start + tolerance
            or before >= end - tolerance
        ):
            continue
        local = max(
            s for s in (overall, own_spacing[i], own_spacing[j]) if s is not None
        )
        if after - before > SOURCE_GAP_FACTOR * local + tolerance:
            gaps.append(_Gap(before, after, (i, j), local))
    return gaps


def _name_gap(
    gap: _Gap, sources: Sequence[SourceRecords], when: t.Callable[[float], str]
) -> str:
    """Word the message for a gap."""
    i, j = gap.sources
    return (
        f"no record between {when(gap.before)} ({sources[i].label}) and "
        f"{when(gap.after)} ({sources[j].label}), {_duration(gap.after - gap.before)} "
        f"apart where records are {_duration(gap.spacing)} apart"
    )


def gap_problems(
    sources: Sequence[SourceRecords],
    start: float,
    end: float,
    *,
    when: t.Callable[[float], str],
) -> list[str]:
    """Name the gaps between forcing records that a run reads across; the parameters
    are those of `coverage_problems`.
    """
    return [_name_gap(gap, sources, when) for gap in _gaps(sources, start, end)]


def coverage_problems(
    sources: Sequence[SourceRecords],
    start: float,
    end: float,
    *,
    when: t.Callable[[float], str],
) -> list[str]:
    """Name what forcing records leave out of a run.

    The rule `check_source_coverage` applies to files, for records from anywhere.

    Parameters
    ----------
    sources : Sequence[SourceRecords]
        The records, in any order; at least one.
    start : float
        The start of the run, in days after the sources' origin; minus infinity
        when the run cannot be placed, which leaves its start unchecked.
    end : float
        The end of the run, likewise; infinity when it cannot be placed.
    when : Callable[[float], str]
        Names a time given in days after the origin.

    Returns
    -------
    list[str]
        One message per gap the run reads across (`gap_problems`), and for records
        that begin after the start or stop before the end (`span_problems`).
    """
    return [
        *gap_problems(sources, start, end, when=when),
        *span_problems(sources, start, end, when=when),
    ]


def span_problems(
    sources: Sequence[SourceRecords],
    start: float,
    end: float,
    *,
    when: t.Callable[[float], str],
) -> list[str]:
    """Say when forcing records begin after a run or stop before its end; the
    parameters are those of `coverage_problems`.
    """
    tolerance = RECORD_TIME_TOLERANCE / _DAY
    problems: list[str] = []
    records = sorted((time, i) for i, r in enumerate(sources) for time in r.times)
    (first, i), (last, j) = records[0], records[-1]
    if math.isfinite(start) and first > start + tolerance:
        problems.append(
            f"the first record is at {when(first)} ({sources[i].label}), after "
            f"start_date {when(start)}"
        )
    if math.isfinite(end) and last < end - tolerance:
        problems.append(
            f"the last record is at {when(last)} ({sources[j].label}), before "
            f"end_date {when(end)}"
        )
    return problems


READ_ORDER_REMEDY: t.Final = (
    "The sources hold the missing time, but not in the order listed, and the GPU model "
    "skips a record earlier than one it has read: list them in time order."
)


def order_problems(
    sources: Sequence[SourceRecords],
    start: float,
    end: float,
    *,
    when: t.Callable[[float], str],
) -> list[str]:
    """Name what carbonate sensitivities leave out of a GPU run by their order alone.

    The GPU model skips a record that is not later than the last one it kept, and
    goes on (``bind_series`` with ``cpu_order`` in ``src/host/frc_io.F90``), so an
    earlier period listed later is lost. An order that loses nothing the run needs
    has no problem.

    Parameters
    ----------
    sources, start, end, when
        As for `coverage_problems`, with the sources in the order the run lists
        them.

    Returns
    -------
    list[str]
        One message per gap in the records that are kept, and for a late first
        record, that the skipped ones would fill.
    """
    kept: list[SourceRecords] = []
    skipped: list[float] = []
    last = -math.inf
    for source in sources:
        skipped += [time for time in source.times if time <= last]
        later = source.later_than(last)
        if later.times:
            kept.append(later)
            last = max(later.times)
    tolerance = RECORD_TIME_TOLERANCE / _DAY
    problems = [
        _name_gap(gap, kept, when)
        for gap in _gaps(kept, start, end)
        if any(gap.before + tolerance < t < gap.after - tolerance for t in skipped)
    ]
    if skipped and min(skipped) < min(kept[0].times) - tolerance:
        problems += span_problems(kept, start, math.inf, when=when)
    return problems


def check_source_coverage(
    files: Sequence["TimestampedOutputFile"],
    variable: str,
    start_date: datetime,
    end_date: datetime,
    *,
    source: str,
    remedy: str = "",
    missing_hint: str = "",
) -> None:
    """Refuse forcing files whose records leave a gap or do not span a run.

    The records of every file are read from `variable` (the header and that
    variable only; one open per whole file, one piece per partitioned file) and
    sorted by time, whatever order the files were given in. They are placed in
    time with the reference date the files record; a file that records none is
    taken to share the others'. The check refuses when

    - two consecutive records lie more than `SOURCE_GAP_FACTOR` times the
      record spacing apart and the run reads across them (records at the same
      time are allowed, and gaps wholly before or after the run are not its
      concern), or
    - the first record is after `start_date` or the last before `end_date`
      (ROMS needs a record at or before the model time when it starts and one
      at or after it at every later step).

    When no file records a reference date (extractions from ucla-roms releases
    that label `bry_time` only "Time since 2000"), the run cannot be placed
    among the records, so every gap is checked and the span is not, with a
    warning: refusing would stop runs the check cannot judge.
    Cyclic (climatological) files are not checked: ROMS wraps their records.

    Parameters
    ----------
    files : Sequence[TimestampedOutputFile]
        The files of the source, in the order the run will list them.
    variable : str
        The time variable ROMS reads the files' records by, e.g. `bry_time`.
    start_date : datetime
        The start of the run the files force.
    end_date : datetime
        The end of the run the files force.
    source : str
        What supplied the files, for messages, e.g. "the `nest-from` boundary files".
    remedy : str
        How to supply files that cover the run, appended to the refusal.
    missing_hint : str
        Advice appended when a file lacks `variable`.

    Raises
    ------
    CstarError
        If the files leave a gap, do not span `start_date` to `end_date`, hold
        no records, or cannot be read.
    """
    subject = source[:1].upper() + source[1:]
    read: list[_FileRecords] = []
    preferred: int | None = None
    for pieces in _whole_files(files):
        found, preferred = _read_whole_file(pieces, variable, preferred, missing_hint)
        if found is not None and found.axis.values:
            read.append(found)

    if not read:
        msg = f"{subject} hold no {variable!r} records. {remedy}".strip()
        raise CstarError(msg)

    if any(r.axis.reference is not None and r.axis.reference.cyclic for r in read):
        log.debug("%s are cyclic; their coverage is not checked", subject)
        return

    origin = next((r.axis.reference.date for r in read if r.axis.reference), None)

    def shift(r: _FileRecords) -> float:
        """Days from `origin` to the reference date of `r`'s file."""
        if origin is None or r.axis.reference is None:
            return 0.0
        return (r.axis.reference.date - origin) / _DAY

    # the run window in days after `origin`; unbounded when it cannot be placed
    if origin is None:
        log.warning(
            "%s record no reference date, so whether they span %s to %s was not checked",
            subject,
            start_date,
            end_date,
        )
        start, end = -math.inf, math.inf
    else:
        start, end = (start_date - origin) / _DAY, (end_date - origin) / _DAY
    problems = coverage_problems(
        [
            SourceRecords(str(r.path), [value + shift(r) for value in r.axis.values])
            for r in read
        ],
        start,
        end,
        when=partial(date_after, origin),
    )

    if problems:
        msg = (
            f"{subject} do not cover the run from {start_date} to "
            f"{end_date} without gaps: {'; '.join(problems)}. ROMS interpolates "
            "linearly across a gap and stops when the model time passes the last "
            f"record. {remedy}"
        ).strip()
        raise CstarError(msg)
