"""Tests for the `repeat_year` application, on small made-up `_cdrgas` files laid
out as ucla-roms writes them.
"""

import logging
from collections.abc import Sequence
from datetime import datetime, timedelta
from itertools import pairwise
from pathlib import Path
from typing import Any
from unittest import mock

import netCDF4
import numpy as np
import pytest
import yaml
from pydantic import ValidationError
from typer.testing import CliRunner

from cstar.applications import repeat_year
from cstar.applications.core import ArtifactKind, RunnerRequest, get_application
from cstar.applications.repeat_year import RepeatYearBlueprint, RepeatYearRunner
from cstar.base.exceptions import CstarError
from cstar.cli.blueprint.run import app as run_app
from cstar.entrypoint.config import ServiceConfiguration
from cstar.orchestration.orchestration import LiveStep
from cstar.roms.input_dataset import read_time_axis
from cstar.roms.outputs import CarbonateSensitivityFile
from cstar.roms.source_coverage import (
    SourceRecords,
    coverage_problems,
    date_after,
    order_problems,
)
from cstar.tests.unit_tests.applications.test_planned_run import (
    DAY,
    T0,
    hand_planned,
)

REFERENCE = datetime(2000, 1, 1)
LAND = (0, 0)


def _days(when: datetime) -> float:
    """Days since the reference date, computed as the model does (`sec2day`)."""
    return (when - REFERENCE).total_seconds() * (1.0 / 86400.0)


def _date(days: float) -> datetime:
    return REFERENCE + timedelta(seconds=round(days * 86400))


def _field(when: datetime, offset: float) -> np.ndarray:
    """Values that tell the records apart, with a NaN on land."""
    values = np.arange(12.0).reshape(3, 4) / 7.0 + _days(when) + offset
    values[LAND] = np.nan
    return values


def _segment_times(start: datetime, end: datetime) -> list[tuple[datetime, datetime]]:
    """The (record time, ocean time) of a segment with daily means: an instant at
    each end, and a mean stamped at noon whose `ocean_time` ends the day.
    """
    days = (end - start).days
    means = [
        (start + timedelta(days=d, hours=12), start + timedelta(days=d + 1))
        for d in range(days)
    ]
    return [(start, start), *means, (end, end)]


def _write(
    path: Path,
    times: Sequence[tuple[datetime, datetime]],
    *,
    offset: float = 0.0,
    fmt: str = "NETCDF4",
    drop: Sequence[str] = (),
    reference: str | None = "Time since 2000/01/01",
    edit: Any = None,
    nx: int = 4,
    storage: dict[str, Any] | None = None,
) -> Path:
    """Write a `_cdrgas` file of records at `times`."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with netCDF4.Dataset(path, "w", format=fmt) as ds:
        ds.title = "made up"
        ds.createDimension("time", None)
        ds.createDimension("eta_rho", 3)
        ds.createDimension("xi_rho", nx)
        columns: dict[str, list[Any]] = {
            "ocean_time": [(o - REFERENCE).total_seconds() for _, o in times],
            "avg_begin_time": [
                None if o == t else (o - REFERENCE).total_seconds() - 86400
                for t, o in times
            ],
            "avg_end_time": [
                None if o == t else (o - REFERENCE).total_seconds() for t, o in times
            ],
            "ddic_dco2_time": [_days(t) for t, _ in times],
            "ddic_dalk_time": [_days(t) for t, _ in times],
        }
        units = {
            "ocean_time": "second",
            "avg_begin_time": "seconds",
            "avg_end_time": "seconds",
            "ddic_dco2_time": "days",
            "ddic_dalk_time": "days",
        }
        for name, values in columns.items():
            if name in drop:
                continue
            var = ds.createVariable(name, "f8", ("time",))
            var.units = units[name]
            if name == "ocean_time" and reference:
                var.long_name = reference
            filled = netCDF4.default_fillvals["f8"]
            var.set_auto_mask(False)
            var[:] = np.array([filled if v is None else v for v in values])
        for name, shift in (("ddic_dco2", 0.0), ("ddic_dalk", 0.5)):
            if name in drop:
                continue
            var = ds.createVariable(
                name, "f8", ("time", "eta_rho", "xi_rho"), **(storage or {})
            )
            var.long_name = f"made-up {name}"
            var[:] = np.stack(
                [_field(t, offset + shift)[:, :nx] for t, _ in times]
                or [np.empty((0, 3, nx))]
            )[: len(times)]
        mask = ds.createVariable("station", "i4", ("eta_rho",))
        mask[:] = [1, 2, 3]
        if edit:
            edit(ds)
    return path


def _name(folder: Path, start: datetime) -> Path:
    return folder / f"toy_cdrgas.{start:%Y%m%d%H%M%S}.nc"


def _control(
    root: Path,
    year: int = 2014,
    *,
    fmt: str = "NETCDF4",
    omit: Sequence[datetime] = (),
    second_offset: float = 0.0,
) -> list[Path]:
    """Two segments of a run that cover `year`, each in its own folder."""
    cuts = [datetime(year, 1, 1), datetime(year, 7, 1), datetime(year + 1, 1, 1)]
    folders = []
    for i, (start, end) in enumerate(pairwise(cuts)):
        folder = root / f"seg{i}" / "output"
        times = [r for r in _segment_times(start, end) if r[0] not in omit]
        _write(_name(folder, start), times, fmt=fmt, offset=second_offset * i)
        folders.append(folder)
    return folders


def _records(paths: Sequence[Path]) -> list[dict[str, Any]]:
    """Every record of the files, with values as stored."""
    records = []
    for path in paths:
        with netCDF4.Dataset(path) as ds:
            ds.set_auto_maskandscale(False)
            names = [n for n, v in ds.variables.items() if "time" in v.dimensions]
            data = {n: ds[n][:] for n in names}
            records += [
                {n: data[n][i] for n in names} for i in range(len(data[names[0]]))
            ]
    return records


def _by_date(paths: Sequence[Path]) -> dict[datetime, dict[str, Any]]:
    """The records by date, keeping the first of those that share one."""
    found: dict[datetime, dict[str, Any]] = {}
    for record in _records(paths):
        found.setdefault(_date(record["ddic_dco2_time"]), record)
    return found


def _blueprint(tmp_path: Path, **kwargs: Any) -> RepeatYearBlueprint:
    values: dict[str, Any] = {
        "name": "test-repeat-year",
        "description": "A test repeat_year blueprint.",
        "working_dir": tmp_path / "work",
        "source_year": 2014,
        "years": [2015, 2016],
    }
    return RepeatYearBlueprint(**(values | kwargs))


def _run(blueprint: RepeatYearBlueprint) -> list[Path]:
    """Run the application's work, without the service around it."""
    request: RunnerRequest[RepeatYearBlueprint] = RunnerRequest(
        "unused://blueprint", RepeatYearBlueprint
    )
    request._bp = blueprint
    config = ServiceConfiguration(
        as_service=False,
        loop_delay=0,
        health_check_frequency=None,
        log_level=logging.DEBUG,
        health_check_log_threshold=10,
        name="test_repeat_year_runner",
    )
    return RepeatYearRunner(request, config)._repeat_year()


def _outputs(tmp_path: Path) -> list[Path]:
    return sorted((tmp_path / "work" / "output").glob("*"))


@pytest.mark.parametrize("fmt", ["NETCDF4", "NETCDF3_64BIT_DATA"])
def test_copies_hold_the_source_records_by_date(tmp_path: Path, fmt: str) -> None:
    """Every record of 2015 and 2016 equals the 2014 record of its date, and
    29 February 2016 equals 28 February 2014.
    """
    folders = _control(tmp_path, fmt=fmt)

    written = _run(_blueprint(tmp_path, sources=folders))

    assert [p.name for p in written] == [
        "toy_cdrgas.20150101120000.nc",
        "toy_cdrgas.20160101120000.nc",
    ]
    assert _outputs(tmp_path) == written
    source = _by_date([p for f in folders for p in sorted(f.glob("*.nc"))])
    del source[datetime(2014, 1, 1)]  # the opening instant is not part of the year
    for year, path in zip((2015, 2016), written, strict=True):
        records = _records([path])
        dates = [_date(r["ddic_dco2_time"]) for r in records]
        assert len(records) == len(source) + (year == 2016)
        assert all(a < b for a, b in pairwise(dates))
        assert dates[-1] == datetime(year + 1, 1, 1)
        for date, record in zip(dates, records, strict=True):
            if date == datetime(year + 1, 1, 1):
                then = datetime(2015, 1, 1)
            elif (date.month, date.day) == (2, 29):
                then = date.replace(year=2014, day=28)
            else:
                then = date.replace(year=2014)
            expected = source[then]
            for name in ("ddic_dco2", "ddic_dalk"):
                assert record[name].tobytes() == expected[name].tobytes(), (date, name)
            moved = (date - then).days
            assert record["ddic_dalk_time"] == record["ddic_dco2_time"]
            assert record["ddic_dco2_time"] == expected["ddic_dco2_time"] + moved
            for name in ("ocean_time", "avg_begin_time", "avg_end_time"):
                if expected[name] == netCDF4.default_fillvals["f8"]:
                    assert record[name] == expected[name]
                else:
                    assert record[name] == expected[name] + moved * 86400
    leap = _by_date([written[1]])
    for name in ("ddic_dco2", "ddic_dalk"):
        assert np.array_equal(
            leap[datetime(2016, 2, 29, 12)][name],
            source[datetime(2014, 2, 28, 12)][name],
            equal_nan=True,
        )


@pytest.mark.parametrize("fmt", ["NETCDF4", "NETCDF3_64BIT_DATA"])
def test_copy_keeps_format_types_and_attributes(tmp_path: Path, fmt: str) -> None:
    """The copy is laid out as its source and says what it was copied from."""
    folders = _control(tmp_path, fmt=fmt)

    written = _run(_blueprint(tmp_path, sources=folders, years=[2015]))

    with netCDF4.Dataset(written[0]) as ds:
        assert ds.data_model == fmt
        assert ds.dimensions["time"].isunlimited()
        assert ds.title == "made up"
        assert ds.repeated_from_year == 2014
        assert ds.repeated_by.startswith("cstar-ocean ")
        for folder in folders:
            assert str(next(folder.glob("*.nc"))) in ds.repeated_source_files
        assert list(ds["station"][:]) == [1, 2, 3]
        assert ds["station"].dtype == np.int32
        assert ds["ddic_dco2"].dtype == np.float64
        assert ds["ddic_dco2"].long_name == "made-up ddic_dco2"
        assert ds["ocean_time"].long_name == "Time since 2000/01/01"


def test_leap_source_to_common_year(tmp_path: Path) -> None:
    """A 29 February of the source year is left out of a year that has none."""
    folders = _control(tmp_path, 2016)

    written = _run(
        _blueprint(tmp_path, sources=folders, source_year=2016, years=[2017])
    )

    records = _by_date(written)
    assert len(records) == 367  # 365 means, the July instant and the closing one
    assert datetime(2017, 2, 28, 12) in records
    assert datetime(2017, 3, 1, 12) in records
    source = _by_date([p for f in folders for p in f.glob("*.nc")])
    assert np.array_equal(
        records[datetime(2017, 2, 28, 12)]["ddic_dco2"],
        source[datetime(2016, 2, 28, 12)]["ddic_dco2"],
        equal_nan=True,
    )


@pytest.mark.parametrize(("second_offset", "differing"), [(100.0, 1), (0.0, 0)])
def test_first_of_doubled_records_is_kept_and_counted(
    tmp_path: Path, second_offset: float, differing: int
) -> None:
    """Two segments hold the instant at which one ends and the next starts."""
    folders = _control(tmp_path, second_offset=second_offset)

    with mock.patch.object(repeat_year.log, "info") as info:
        written = _run(_blueprint(tmp_path, sources=folders, years=[2015]))

    assert np.array_equal(
        _by_date(written)[datetime(2015, 7, 1)]["ddic_dco2"],
        _field(datetime(2014, 7, 1), 0.0),
        equal_nan=True,
    )
    expected = (
        f"Left out 1 with the time of an earlier one, {differing} of which differ "
        "from it."
    )
    logged = [c.args[0] % c.args[1:] for c in info.call_args_list]
    assert any(line.endswith(expected) for line in logged), logged


def test_times_off_by_a_rounding_fall_on_their_date(tmp_path: Path) -> None:
    """A midnight a rounding error late at the start of the year stays out of it,
    and one a rounding error late at its end stays in.
    """
    start, end = datetime(2014, 1, 1), datetime(2015, 1, 1)

    def nudge(ds: netCDF4.Dataset) -> None:
        for name in ("ddic_dco2_time", "ddic_dalk_time"):
            for i in (0, -1):
                n = len(ds.dimensions["time"])
                ds[name][i % n] += 1e-8  # days: about a millisecond

    path = _write(_name(tmp_path / "in", start), _segment_times(start, end), edit=nudge)

    written = _run(_blueprint(tmp_path, sources=[path], years=[2015]))

    records = _records(written)
    assert len(records) == 366
    assert _date(records[0]["ddic_dco2_time"]) == datetime(2015, 1, 1, 12)
    assert _date(records[-1]["ddic_dco2_time"]) == datetime(2016, 1, 1)


def _placed(paths: Sequence[Path]) -> list[SourceRecords]:
    sources = []
    for path in paths:
        axis = read_time_axis(path, CarbonateSensitivityFile.TIME_VARIABLE)
        assert axis is not None
        sources.append(SourceRecords.placed(path.name, axis, REFERENCE, REFERENCE))
    return sources


def test_source_and_copies_cover_a_longer_run(tmp_path: Path) -> None:
    """C-Star's coverage check accepts the source year with both copies, and
    refuses them with one file missing.
    """
    folders = _control(tmp_path)
    written = _run(_blueprint(tmp_path, sources=folders))
    source = [p for f in folders for p in sorted(f.glob("*.nc"))]
    start, end = _days(datetime(2014, 1, 1)), _days(datetime(2017, 1, 1))
    when = lambda days: date_after(REFERENCE, days)  # noqa: E731

    def problems(paths: list[Path]) -> list[str]:
        records = _placed(paths)
        return coverage_problems(records, start, end, when=when) + order_problems(
            records, start, end, when=when
        )

    complete = [*source, *written]
    assert problems(complete) == []
    for missing in complete:
        assert problems([p for p in complete if p != missing]), missing.name


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"years": []}, "at least 1 item"),
        ({"years": [2015, 2015]}, "more than once"),
        ({"years": [2014]}, "later than source_year"),
        ({"years": [2013]}, "later than source_year"),
        ({"sources": []}, "at least 1 item"),
    ],
)
def test_blueprint_refuses_years_without_reading_files(
    tmp_path: Path, kwargs: dict[str, Any], match: str
) -> None:
    with pytest.raises(ValidationError, match=match):
        _blueprint(tmp_path, **({"sources": [tmp_path / "later"]} | kwargs))


def test_blueprint_accepts_sources_that_do_not_exist_yet(tmp_path: Path) -> None:
    assert _blueprint(tmp_path, sources=[tmp_path / "later"])


def _refused(tmp_path: Path, sources: Sequence[Path], *parts: str) -> None:
    """The run stops with a message holding every part, and writes nothing."""
    with pytest.raises(CstarError) as caught:
        _run(_blueprint(tmp_path, sources=list(sources)))

    for part in parts:
        assert part in str(caught.value)
    assert _outputs(tmp_path) == []


def test_refuses_a_missing_source(tmp_path: Path) -> None:
    _refused(tmp_path, [tmp_path / "gone"], "no file or folder", "gone")


def test_refuses_a_folder_without_files(tmp_path: Path) -> None:
    (tmp_path / "empty").mkdir()

    _refused(tmp_path, [tmp_path / "empty"], "no joined", "empty")


@pytest.mark.parametrize("content", [b"", b"not a netCDF file at all"])
def test_refuses_an_empty_or_damaged_file(tmp_path: Path, content: bytes) -> None:
    path = _name(tmp_path, datetime(2014, 1, 1))
    path.write_bytes(content)

    _refused(tmp_path, [path], str(path), "cannot be read")


def test_refuses_a_damaged_record(tmp_path: Path) -> None:
    """A record that cannot be read is named with its file and date."""
    start, end = datetime(2014, 1, 1), datetime(2015, 1, 1)

    def checksummed(ds: netCDF4.Dataset) -> None:
        var = ds.createVariable(
            "extra", "f8", ("time",), fletcher32=True, chunksizes=(1,)
        )
        var[:] = np.arange(len(ds.dimensions["time"])) + 0.123

    path = _write(
        _name(tmp_path / "in", start), _segment_times(start, end), edit=checksummed
    )
    content = bytearray(path.read_bytes())
    content[content.index(np.float64(40.123).tobytes())] ^= 0xFF
    path.write_bytes(bytes(content))

    with pytest.raises(CstarError, match=r"\.nc cannot be read at 2014-.*\(extra\)"):
        _run(_blueprint(tmp_path, sources=[path]))

    assert not list((tmp_path / "work" / "output").glob("*.nc"))


def test_refuses_a_file_without_records(tmp_path: Path) -> None:
    path = _write(_name(tmp_path, datetime(2014, 1, 1)), [])

    _refused(tmp_path, [path], str(path), "no records")


@pytest.mark.parametrize(
    "missing", ["ddic_dco2", "ddic_dalk", "ddic_dco2_time", "ddic_dalk_time"]
)
def test_refuses_a_missing_variable(tmp_path: Path, missing: str) -> None:
    start = datetime(2014, 1, 1)
    path = _write(
        _name(tmp_path, start),
        _segment_times(start, datetime(2014, 1, 3)),
        drop=[missing],
    )

    _refused(tmp_path, [path], str(path), "has no", missing)


def test_refuses_times_that_differ(tmp_path: Path) -> None:
    start = datetime(2014, 1, 1)

    def shift(ds: netCDF4.Dataset) -> None:
        ds["ddic_dalk_time"][2] += 0.25

    path = _write(
        _name(tmp_path, start),
        _segment_times(start, datetime(2014, 1, 5)),
        edit=shift,
    )

    _refused(tmp_path, [path], str(path), "differs", "2014-01-02 12:00:00")


def test_refuses_a_file_without_reference_date(tmp_path: Path) -> None:
    start = datetime(2014, 1, 1)
    path = _write(
        _name(tmp_path, start),
        _segment_times(start, datetime(2014, 1, 3)),
        reference=None,
    )

    _refused(tmp_path, [path], str(path), "no model reference date")


@pytest.mark.parametrize(
    "missing",
    [
        datetime(2014, 1, 1, 12),  # beside the opening instant
        datetime(2014, 3, 10, 12),
        datetime(2014, 7, 1, 12),  # after the instant where the segments meet
        datetime(2014, 6, 30, 12),  # before it
    ],
)
def test_refuses_a_year_with_a_day_missing(tmp_path: Path, missing: datetime) -> None:
    folders = _control(tmp_path, omit=[missing])

    _refused(tmp_path, folders, "not whole", "toy_cdrgas", "2014-")


def test_refuses_a_year_that_stops_short(tmp_path: Path) -> None:
    """Without its last mean and closing instant the year does not reach its end."""
    folders = _control(
        tmp_path, omit=[datetime(2014, 12, 31, 12), datetime(2015, 1, 1)]
    )

    _refused(tmp_path, folders, "not whole", "end of the year", "2014-12-30 12:00:00")


def test_refuses_a_year_that_starts_late(tmp_path: Path) -> None:
    folders = _control(tmp_path)

    _refused(tmp_path, folders[1:], "not whole", "start of the year", "2014-07-01")


def test_accepts_a_year_without_its_closing_instant(tmp_path: Path) -> None:
    """A last mean half a day before the end of the year leaves the year whole."""
    folders = _control(tmp_path, omit=[datetime(2015, 1, 1)])

    assert _run(_blueprint(tmp_path, sources=folders, years=[2015]))


@pytest.mark.parametrize("year", [2010, 2014])
def test_refuses_fewer_than_two_records(tmp_path: Path, year: int) -> None:
    """A source that does not reach the year, or holds one record of it."""
    start = datetime(2014, 6, 1)
    path = _write(_name(tmp_path, start), [(start, start)])

    with pytest.raises(CstarError, match="not whole"):
        _run(_blueprint(tmp_path, sources=[path], source_year=year, years=[2020]))


def test_refuses_times_that_go_back(tmp_path: Path) -> None:
    folders = _control(tmp_path)

    _refused(tmp_path, folders[::-1], "times go back", "2014-01-01 00:00:00", "seg0")


def test_refuses_files_on_another_grid(tmp_path: Path) -> None:
    folders = _control(tmp_path)
    start, end = datetime(2014, 7, 1), datetime(2015, 1, 1)
    other = _write(_name(tmp_path / "other", start), _segment_times(start, end), nx=3)

    _refused(tmp_path, [folders[0], other], str(other), "differ in")


@pytest.mark.parametrize(
    ("edit", "match"),
    [
        (lambda ds: ds["ocean_time"].setncattr("units", "hours"), "not a time in"),
        (
            lambda ds: ds.createVariable("other_time", "f8", ("time",)),
            "cannot move",
        ),
    ],
)
def test_refuses_a_time_it_cannot_move(tmp_path: Path, edit: Any, match: str) -> None:
    start = datetime(2014, 1, 1)
    path = _write(
        _name(tmp_path, start),
        _segment_times(start, datetime(2014, 1, 3)),
        edit=edit,
    )

    _refused(tmp_path, [path], str(path), match)


def test_refuses_a_piece_of_a_partitioned_file(tmp_path: Path) -> None:
    path = tmp_path / "toy_cdrgas.20140101000000.0.nc"
    _write(path, _segment_times(datetime(2014, 1, 1), datetime(2014, 1, 3)))

    _refused(tmp_path, [path], str(path), "not a whole")


@pytest.mark.parametrize(
    ("name", "in_folder"),
    [
        ("toy_cdrgas.20149999000000.nc", False),
        ("toy_cdrgas.20149999000000.nc", True),
        ("toy_cdrgas.2014.nc", False),
        ("toy_cdrgas.2014.nc", True),
        ("toy_cdrgas.20140101000000.nc4", False),
    ],
)
def test_a_refused_file_name_is_told_with_its_path(
    tmp_path: Path, name: str, in_folder: bool
) -> None:
    folder = tmp_path / "source"
    folder.mkdir()
    (folder / name).write_bytes(b"")
    source = folder if in_folder else folder / name

    _refused(tmp_path, [source], f"{source} is not", "14-digit timestamp")


def test_a_run_stopped_while_writing_leaves_no_copy(tmp_path: Path) -> None:
    folders = _control(tmp_path)
    real = repeat_year._Sources.value
    calls = []

    def stop(sources: Any, record: Any, name: str) -> Any:
        calls.append(name)
        if len(calls) > 100:
            raise KeyboardInterrupt
        return real(sources, record, name)

    with (
        mock.patch.object(repeat_year._Sources, "value", stop),
        pytest.raises(KeyboardInterrupt),
    ):
        _run(_blueprint(tmp_path, sources=folders))

    output = tmp_path / "work" / "output"
    assert [p.name for p in output.iterdir()] == [
        "toy_cdrgas.20150101120000.nc.partial"
    ]
    assert CarbonateSensitivityFile.find(output) is None


@pytest.mark.parametrize(
    ("name", "change", "match"),
    [
        ("ddic_dalk", 7.0, "ddic_dalk of record 3 differs"),
        ("ddic_dco2_time", -5000.0, "increasing times"),
        ("ddic_dco2_time", 0.01, "ddic_dco2_time of record 3 is not"),
        ("ddic_dalk_time", 0.01, "ddic_dalk_time of record 3 is not"),
    ],
)
def test_a_wrong_copy_never_gets_its_name(
    tmp_path: Path, name: str, change: float, match: str
) -> None:
    folders = _control(tmp_path)
    real = repeat_year._write_copy

    def spoil(path: Path, *args: Any) -> None:
        real(path, *args)
        with netCDF4.Dataset(path, "a") as ds:
            ds[name][3] += change

    with (
        mock.patch.object(repeat_year, "_write_copy", spoil),
        pytest.raises(CstarError, match=match),
    ):
        _run(_blueprint(tmp_path, sources=folders))

    assert not list((tmp_path / "work" / "output").glob("*.nc"))


def test_a_missing_time_stays_missing(tmp_path: Path) -> None:
    """A fill value small enough that adding to it would change it."""
    start, end = datetime(2014, 1, 1), datetime(2015, 1, 1)

    def small_fill(ds: netCDF4.Dataset) -> None:
        ds.renameVariable("avg_begin_time", "unused")
        var = ds.createVariable("avg_begin_time", "f8", ("time",), fill_value=-999.0)
        var.units = "seconds"
        var[:] = np.full(len(ds.dimensions["time"]), -999.0)

    path = _write(
        _name(tmp_path / "in", start), _segment_times(start, end), edit=small_fill
    )

    written = _run(_blueprint(tmp_path, sources=[path], years=[2015]))

    assert {r["avg_begin_time"] for r in _records(written)} == {-999.0}


def test_segments_that_meet_on_28_february_copied_to_a_leap_year(
    tmp_path: Path,
) -> None:
    """The 28th has an instant at 00:00, held twice, and a mean at noon."""
    cuts = [datetime(2014, 1, 1), datetime(2014, 2, 28), datetime(2015, 1, 1)]
    paths = [
        _write(
            _name(tmp_path / f"seg{i}", start),
            _segment_times(start, end),
            offset=100.0 * i,
        )
        for i, (start, end) in enumerate(pairwise(cuts))
    ]

    written = _run(_blueprint(tmp_path, sources=paths, years=[2016]))

    records = _records(written)
    dates = [_date(r["ddic_dco2_time"]) for r in records]
    assert dates == sorted(set(dates))
    assert [d for d in dates if (d.month, d.day) == (2, 29)] == [
        datetime(2016, 2, 29),
        datetime(2016, 2, 29, 12),
    ]
    found = _by_date(written)
    for hour, offset in ((0, 0.0), (12, 100.0)):
        for day in (28, 29):
            assert np.array_equal(
                found[datetime(2016, 2, day, hour)]["ddic_dco2"],
                _field(datetime(2014, 2, 28, hour), offset),
                equal_nan=True,
            )


def test_refuses_files_with_other_reference_dates(tmp_path: Path) -> None:
    first, second = _control(tmp_path)
    start = datetime(2014, 7, 1)
    _write(
        _name(second, start),
        _segment_times(start, datetime(2015, 1, 1)),
        reference="Time since 2001/01/01",
    )

    with pytest.raises(CstarError, match="differ in reference date"):
        _run(_blueprint(tmp_path, sources=[first, second]))


def test_copy_keeps_chunks_and_compression(tmp_path: Path) -> None:
    start, end = datetime(2014, 1, 1), datetime(2015, 1, 1)
    storage = {"zlib": True, "complevel": 7, "chunksizes": (2, 3, 2)}
    path = _write(
        _name(tmp_path / "in", start), _segment_times(start, end), storage=storage
    )

    (written,) = _run(_blueprint(tmp_path, sources=[path], years=[2015]))

    with netCDF4.Dataset(written) as ds:
        var = ds["ddic_dco2"]
        assert var.chunking() == [2, 3, 2]
        assert var.filters()["zlib"]
        assert var.filters()["complevel"] == 7


def test_refuses_a_folder_with_copies_of_other_years(tmp_path: Path) -> None:
    folders = _control(tmp_path)
    _run(_blueprint(tmp_path, sources=folders, years=[2015, 2016]))
    before = {p.name: p.stat().st_mtime_ns for p in _outputs(tmp_path)}

    with pytest.raises(CstarError, match=r"20160101120000\.nc") as error:
        _run(_blueprint(tmp_path, sources=folders, years=[2015]))

    assert "20150101120000" not in str(error.value)
    assert {p.name: p.stat().st_mtime_ns for p in _outputs(tmp_path)} == before

    # the same years again replace their own files
    assert len(_run(_blueprint(tmp_path, sources=folders, years=[2015, 2016]))) == 2


@pytest.mark.parametrize(("omit", "warned"), [((), 0), ((datetime(2015, 1, 1),), 1)])
def test_warns_of_a_year_that_ends_before_1_january(
    tmp_path: Path, omit: Sequence[datetime], warned: int
) -> None:
    folders = _control(tmp_path, omit=omit)

    with mock.patch.object(repeat_year.log, "warning") as warning:
        _run(_blueprint(tmp_path, sources=folders, years=[2015]))

    assert warning.call_count == warned
    for call in warning.call_args_list:
        assert "not at 2015-01-01 00:00:00" in call.args[0] % call.args[1:]


def test_an_error_while_writing_names_the_file(tmp_path: Path) -> None:
    folders = _control(tmp_path)

    with (
        mock.patch.object(
            repeat_year, "_define", side_effect=RuntimeError("NetCDF: HDF error")
        ),
        pytest.raises(CstarError, match=r"20150101120000\.nc\.partial cannot be"),
    ):
        _run(_blueprint(tmp_path, sources=folders, years=[2015]))


def _move_off_time(name: str, dims: tuple[str, ...]) -> Any:
    """Replace a variable by one of the same name on other dimensions."""

    def edit(ds: netCDF4.Dataset) -> None:
        ds.createDimension("other", len(ds.dimensions["time"]))
        ds.renameVariable(name, "unused")
        ds.createVariable(name, "f8", dims).units = "days"

    return edit


@pytest.mark.parametrize(
    ("edit", "match"),
    [
        (_move_off_time("ddic_dco2_time", ("other",)), "not on `time` alone"),
        (_move_off_time("ocean_time", ("other",)), "not on `time` alone"),
        (_move_off_time("ddic_dco2", ("eta_rho", "xi_rho")), "is not on `time`"),
        (
            lambda ds: ds.createVariable("time", "f8", ("time",)),
            "time is a time variable",
        ),
        (
            lambda ds: ds.createVariable("odd", "f8", ("eta_rho", "time")),
            "as its first dimension",
        ),
    ],
)
def test_refuses_variables_it_cannot_copy(
    tmp_path: Path, edit: Any, match: str
) -> None:
    start, end = datetime(2014, 1, 1), datetime(2015, 1, 1)
    path = _write(_name(tmp_path / "in", start), _segment_times(start, end), edit=edit)
    # the reference date is read from `ocean_time`, so give it back one
    with netCDF4.Dataset(path, "a") as ds:
        ds["ocean_time"].long_name = "Time since 2000/01/01"

    with pytest.raises(CstarError, match=match):
        _run(_blueprint(tmp_path, sources=[path]))


def test_compression_keeps_the_sensitivities_exact() -> None:
    protected = get_application("repeat_year").protected_variables()

    assert {"ddic_dco2", "ddic_dalk"} <= set(protected)


def test_blueprint_run(tmp_path: Path) -> None:
    """`cstar blueprint run` writes the copies and records them as the files
    `carbonate-sensitivity-from` reads.
    """
    folders = _control(tmp_path)
    work = tmp_path / "work"
    blueprint = tmp_path / "repeat.yaml"
    blueprint.write_text(
        yaml.safe_dump(
            {
                "name": "repeat-2014",
                "description": "2014 again",
                "application": "repeat_year",
                "working_dir": str(work),
                "sources": [str(f) for f in folders],
                "source_year": 2014,
                "years": [2015],
            }
        )
    )

    result = CliRunner().invoke(run_app, [str(blueprint)])

    assert result.exit_code == 0, result.output
    record = yaml.safe_load((work / "cstar-step.yaml").read_text())
    products = [
        p["path"] for p in record["products"] if p["kind"] == ArtifactKind.gas_exchange
    ]
    assert products == ["output/toy_cdrgas.20150101120000.nc"]


def test_workplan_check_does_not_refuse_a_run_that_reads_the_copies(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What the copies will hold cannot be told before they are written: a GPU
    step that reads them is warned about, not refused.
    """
    plan = hand_planned(tmp_path, monkeypatch)
    gas = {
        "do_cdr_gas_exch_output": True,
        "output_period_cdr_gas": 86400,
        "nrpf_cdr_gas": 1,
    }
    plan.step("control", T0, T0 + 2 * DAY, {"cdr_gas_exch_output_settings": gas})
    tracers: dict[str, dict[str, Any]] = {
        "param_settings": {"nt_passive": 1, "nt_cdr_oae": 1, "nt_cdr_dor": 0},
        "cdr_lite_settings": {"cdr_online_carbonate_sensitivity": False},
    }
    plan.step(
        "release",
        T0,
        T0 + 4 * DAY,
        tracers,
        directives={"carbonate-sensitivity-from": {"step": "control;repeat"}},
    )
    plan.steps.append(
        LiveStep(
            name="repeat",
            application="repeat_year",
            blueprint="repeat.yaml",
            depends_on=["control"],
            working_dir=tmp_path / "repeat",
        )
    )

    findings = get_application("ucla_roms_gpu").workplan_findings(plan.build())

    (release,) = [f for f in findings if f.step == "release"]
    assert release.problems == ()
    assert any("repeat" in warning for warning in release.warnings), release
