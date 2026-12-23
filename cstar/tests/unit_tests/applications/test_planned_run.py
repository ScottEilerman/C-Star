"""Working out what a ROMS step of a workplan will run with, before anything runs."""

import typing as t
from collections.abc import Mapping
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest
import xarray as xr
import yaml

from cstar.applications.core import EmittedRun, GeneratedForcing
from cstar.applications.ucla_roms import planned_run
from cstar.applications.ucla_roms.planned_run import (
    ForcingCount,
    PlannedRun,
    PlannedRuns,
    PlanUnknownError,
)
from cstar.applications.ucla_roms_gpu.models import APP_NAME
from cstar.base.utils import deep_merge
from cstar.orchestration.orchestration import LiveStep, LiveWorkplan
from cstar.orchestration.transforms import ExternalRuns
from cstar.roms.namelist import gpu_namelist_schema_for_ref
from cstar.roms.outputs import BoundaryFile

DAY = timedelta(days=1)
T0 = datetime(2012, 1, 1)
GRID = {
    "param_settings": {"llm": 20, "mmm": 20, "nz": 10},
    "time_stepping": {"dt": 600.0},
}
"""A small grid and a time step, which every producer fixes in advance."""
TILING = {"n_procs_x": 2, "n_procs_y": 2, "nodes": 1, "writers_per_node": 1}
_NAMELIST = Path(__file__).parents[1] / "roms/fixtures/gpu_namelist_template_0_3_1.nml"

Settings = dict[str, dict[str, t.Any]]


class Plan:
    """A workplan of deferred GPU steps, each with a hand-built emitted run."""

    def __init__(self, root: Path, produced: dict[str, EmittedRun]) -> None:
        self.root = root
        self.produced = produced
        self.steps: list[LiveStep] = []

    def step(
        self,
        name: str,
        start: datetime,
        end: datetime,
        settings: Settings | None = None,
        *,
        overrides: Mapping[str, t.Any] | None = None,
        directives: Mapping[str, t.Any] | None = None,
        forcing: tuple[GeneratedForcing, ...] = (),
        uncounted: str = "",
        producer: str = "",
        tiling: Mapping[str, int] | None = TILING,
    ) -> "Plan":
        producer = producer or f"make-{name}"
        blueprint: dict[str, t.Any] = {
            "runtime_params": {"start_date": start, "end_date": end}
        }
        if tiling:
            blueprint["tiling"] = dict(tiling)
        self.produced[producer] = EmittedRun(
            blueprint=blueprint,
            settings=deep_merge(GRID, settings or {}),
            namelist_schema=gpu_namelist_schema_for_ref("0.3.1"),
            forcing=forcing,
            uncounted_tracers=uncounted,
        )
        configured = dict(directives or {})
        if overrides:
            configured["apply-overrides"] = {"overrides": dict(overrides)}
        sources = [
            token.strip()
            for config in (directives or {}).values()
            for token in config.get("step", "").split(";")
            if token.strip()
        ]
        self.steps += [
            LiveStep(
                name=producer,
                application="forge",
                blueprint="forge.yaml",
                working_dir=self.root / producer,
            ),
            LiveStep(
                name=name,
                application=APP_NAME,
                blueprint={"from_step": producer},
                depends_on=[producer, *sources],
                directives=configured,
                working_dir=self.root / name,
            ),
        ]
        return self

    def build(self, **runs: str) -> LiveWorkplan:
        return LiveWorkplan(name="toy", description="toy", steps=self.steps, runs=runs)

    def run(self, name: str) -> PlannedRun:
        return PlannedRuns(self.build()).get(name)


def hand_planned(root: Path, monkeypatch: pytest.MonkeyPatch) -> Plan:
    """An empty `Plan` whose emitted runs replace the producers' own."""
    table: dict[str, EmittedRun] = {}
    monkeypatch.setattr(PlannedRuns, "emitted", lambda self, token: table[token])
    return Plan(root, table)


@pytest.fixture
def plan(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Plan:
    return hand_planned(tmp_path, monkeypatch)


def gpu_blueprint(folder: Path, **overrides: t.Any) -> dict[str, t.Any]:
    """A GPU blueprint pinning 0.3.1 whose namelist is a file in `folder`."""
    (folder / "toy.nml").write_text(_NAMELIST.read_text())
    template = (
        Path(__file__).parents[3]
        / "additional_files/templates/bp/ucla_roms_gpu/blueprint.2.0.0.yaml"
    )
    data = yaml.safe_load(template.read_text())
    data["code"]["roms"]["commit"] = "0.3.1"
    data["code"]["run_time"] = {
        "location": str(folder),
        "branch": "main",
        "filter": {"files": ["toy.nml"]},
    }
    data["namelist_overrides"] = overrides
    return data


def restarts(**extra: t.Any) -> Settings:
    """Settings that write a restart every day."""
    output = {"wrt_file_rst": True, "output_period_rst": 86400, **extra}
    return {"basic_output_settings": output}


def extraction(per_file: int) -> Settings:
    """Settings that extract child boundaries every half hour."""
    return {
        "extract_data_settings": {
            "do_extract": True,
            "output_period_extract": 1800,
            "nrpf_extract": per_file,
        }
    }


def test_start_is_the_blueprint_date(plan: Plan) -> None:
    """A step without `continue-from` starts on its blueprint's start date."""
    plan.step("parent", T0, T0 + 3 * DAY)

    assert plan.run("parent").start == T0


@pytest.mark.parametrize(
    ("length", "expected"),
    [(3 * DAY, T0 + 3 * DAY), (2.75 * DAY, T0 + 2 * DAY)],
    ids=["whole-periods", "part-period-left-over"],
)
def test_continue_from_step_starts_at_the_last_restart(
    plan: Plan, length: timedelta, expected: datetime
) -> None:
    """The start is the upstream start plus the whole restart periods it holds."""
    plan.step("parent", T0, T0 + length, restarts())
    plan.step(
        "next", T0, T0 + 9 * DAY, directives={"continue-from": {"step": "parent"}}
    )

    assert plan.run("next").start == expected


def test_long_chain_is_followed_without_recursion(plan: Plan) -> None:
    """The last of 400 daily segments starts 399 days in, asked for first."""
    plan.step("s0", T0, T0 + DAY, restarts())
    for i in range(1, 400):
        config = {"continue-from": {"step": f"s{i - 1}"}}
        plan.step(f"s{i}", T0, T0 + (i + 1) * DAY, restarts(), directives=config)

    assert plan.run("s399").start == T0 + 399 * DAY


def test_start_after_nest_ic_is_the_parent_restart(plan: Plan) -> None:
    """A child of a `nest_ic` step starts at the parent restart it interpolates."""
    grids = {"parent_grid": "p.nc", "child_grid": "c.nc"}
    restart = "{{output_dir: parent}}/output_rst.20120102060000.nc"
    plan.steps.append(
        LiveStep(
            name="interpolate",
            application="nest_ic",
            blueprint="inline",
            directives={
                "apply-overrides": {"overrides": {**grids, "parent_rst": restart}}
            },
            working_dir=plan.root,
        )
    )
    config = {"continue-from": {"step": "interpolate"}}
    plan.step("child", T0, T0 + 9 * DAY, directives=config)

    assert plan.run("child").start == datetime(2012, 1, 2, 6)


def test_step_that_runs_no_model_is_unknown(plan: Plan, tmp_path: Path) -> None:
    """A step of another application has no namelist to tell from."""
    step = LiveStep(
        name="other",
        application="hello_world",
        blueprint="inline",
        directives={"apply-overrides": {"overrides": {"target": "toy"}}},
        working_dir=tmp_path,
    )
    plan.steps.append(step)

    with pytest.raises(PlanUnknownError, match="is not a ROMS run"):
        _ = plan.run("other").settings


@pytest.mark.parametrize(("child", "expected"), [("east", 2), ("west", 3)])
def test_nest_from_path_counts_one_child(
    plan: Plan, tmp_path: Path, child: str, expected: int
) -> None:
    """`child_name` picks that child's files, each once however often it is found."""
    for name, count in (("east", 2), ("west", 3)):
        for day in range(1, count + 1):
            (tmp_path / f"{name}_bry.2012010{day}000000.nc").touch()
    config = {"nest-from": {"path": f"{tmp_path};{tmp_path}", "child_name": child}}
    plan.step("child", T0, T0 + DAY, directives=config)

    counts = plan.run("child").forcing_counts(read_files=False)

    assert counts == (ForcingCount("boundary", 0, expected),)


def test_averaged_sensitivities_are_stamped_mid_period(plan: Plan) -> None:
    """Averages are stamped at the middle of their period, between end records."""
    gas = {
        "do_cdr_gas_exch_output": True,
        "output_period_cdr_gas": 86400,
        "wrt_cdr_gas_avg": True,
    }
    plan.step("source-1", T0, T0 + 2 * DAY, {"cdr_gas_exch_output_settings": gas})

    first = plan.run("source-1").sensitivity_records.times[0]

    offsets = [t - first for t in plan.run("source-1").sensitivity_records.times]
    assert offsets == [0, 0.5, 1.5, 2]


def test_monthly_sensitivities_have_one_record_a_month(plan: Plan) -> None:
    """UCLA ROMS closes a monthly average at each month start, whatever the period."""
    gas = {
        "do_cdr_gas_exch_output": True,
        "wrt_cdr_gas_avg": True,
        "cdr_gas_monthly_averages": True,
        "output_period_cdr_gas": 3600,
        "nrpf_cdr_gas": 2,
    }
    settings = {"cdr_gas_exch_output_settings": gas}
    plan.step("control", datetime(2012, 1, 11), datetime(2012, 4, 1), settings)

    run = plan.run("control")

    first = run.sensitivity_records.times[0]
    days = [t - first for t in run.sensitivity_records.times]
    # 21 days of January, February (29), March (31)
    assert days == [0, 10.5, 35.5, 65.5, 81]
    assert len(run.sensitivity_output) == 2


@pytest.mark.parametrize("value", [date(2012, 1, 4), "2012-01-04"])
def test_an_unquoted_date_is_read(plan: Plan, value: t.Any) -> None:
    """YAML reads an unquoted date as a date, not as text."""
    change = {"runtime_params": {"end_date": value}}
    plan.step("parent", T0, T0 + DAY, overrides=change)

    assert plan.run("parent").end == datetime(2012, 1, 4)


@pytest.mark.parametrize(
    ("value", "why"),
    [("2012-01-04T00:00:00Z", "names a time zone"), ("9" * 20, "no usable end_date")],
)
def test_a_date_that_is_no_model_time_is_unknown(
    plan: Plan, value: str, why: str
) -> None:
    """A run whose dates cannot be placed is said to be unchecked."""
    change = {"runtime_params": {"end_date": value}}
    plan.step("parent", T0, T0 + DAY, overrides=change)

    with pytest.raises(PlanUnknownError, match=why):
        _ = plan.run("parent").end


def test_overridden_step_count_leaves_the_end_unknown(plan: Plan) -> None:
    """`ntimes` in the overrides, not `end_date`, then says when the run ends."""
    change = {"namelist_overrides": {"time_stepping": {"ntimes": 10}}}
    plan.step("parent", T0, T0 + DAY, overrides=change)

    with pytest.raises(PlanUnknownError, match="overrides ntimes"):
        _ = plan.run("parent").end


def test_continue_from_timestamp(plan: Plan) -> None:
    """A `timestamp` names the start outright."""
    config = {"continue-from": {"timestamp": "2012-01-02 06:00:00"}}
    plan.step("next", T0, T0 + 9 * DAY, directives=config)

    assert plan.run("next").start == datetime(2012, 1, 2, 6)


def test_continue_from_absent_path_is_unknown(plan: Plan, tmp_path: Path) -> None:
    """A restart path that is not here leaves the start unknown."""
    config = {"continue-from": {"path": str(tmp_path / "absent")}}
    plan.step("next", T0, T0 + DAY, directives=config)

    with pytest.raises(PlanUnknownError, match="not on this machine"):
        _ = plan.run("next").start


def test_continue_from_monthly_restarts_is_unknown(plan: Plan) -> None:
    """Monthly restarts leave the last restart's time unknown."""
    plan.step("parent", T0, T0 + 40 * DAY, restarts(monthly_restarts=True))
    plan.step("next", T0, T0 + DAY, directives={"continue-from": {"step": "parent"}})

    with pytest.raises(PlanUnknownError, match="once a month"):
        _ = plan.run("next").start


@pytest.mark.parametrize(
    ("parent", "per_file", "expected"),
    [
        # 31 days of half-hour records is 1488; 24 to a file makes 62 files
        ((T0, T0 + 31 * DAY), 24, 62),
        # a parent reaching one day past each end of the child: the 62 files of the
        # window, the one ending at its start (the last record before it, 23:30),
        # and the one holding the first record after its end: 1 + 62 + 1
        ((T0 - DAY, T0 + 32 * DAY), 24, 64),
        # 32 days from the same start, 720 to a file: 720 + 720 + 96 records, all
        # three needed because the third holds the first record after the end
        ((T0, T0 + 32 * DAY), 720, 3),
    ],
    ids=["same-window", "longer-parent", "longer-parent-big-files"],
)
def test_nest_from_counts_the_parent_files_of_the_child_window(
    plan: Plan, parent: tuple[datetime, datetime], per_file: int, expected: int
) -> None:
    """A child reads the parent's extraction files that its own window needs."""
    plan.step("parent", *parent, extraction(per_file))
    plan.step("child", T0, T0 + 31 * DAY, directives={"nest-from": {"step": "parent"}})

    counts = plan.run("child").forcing_counts(read_files=False)

    assert counts == (ForcingCount("boundary", expected, expected),)


def test_sensitivity_files_span_the_whole_run(plan: Plan) -> None:
    """The first `_cdrgas` file starts at the run start; the last ends at its end."""
    gas = {
        "do_cdr_gas_exch_output": True,
        "output_period_cdr_gas": 3600,
        "nrpf_cdr_gas": 24,
    }
    end = T0 + timedelta(hours=53)
    plan.step("source-1", T0, end, {"cdr_gas_exch_output_settings": gas})

    files = plan.run("source-1").sensitivity_output

    # 53 hourly records, 24 to a file
    assert len(files) == 3
    assert files[0].spans["time"][0] == T0
    assert files[-1].spans["time"][1] == end


def test_late_segment_counts_only_its_own_window(plan: Plan) -> None:
    """A later segment of a year-long blueprint reads only its own month's file."""
    start = datetime(2012, 6, 10)
    plan.step(
        "segment",
        T0,
        datetime(2013, 1, 1),
        overrides={"runtime_params": {"end_date": start + 10 * DAY}},
        directives={"continue-from": {"timestamp": start}},
        forcing=(GeneratedForcing("boundary", True),),
    )

    counts = plan.run("segment").forcing_counts(read_files=False)

    assert counts == (ForcingCount("boundary", 1, 1),)


@pytest.mark.parametrize(
    ("first", "last", "most"),
    [(T0, datetime(2012, 1, 31, 23, 30), 3), (T0 + 9 * DAY, T0 + 10 * DAY, 1)],
    ids=["month-edges", "mid-month"],
)
def test_generated_monthly_files_include_the_records_around_the_window(
    plan: Plan, first: datetime, last: datetime, most: int
) -> None:
    """A run up to a month's edge may read the file of the month beyond it."""
    forcing = (GeneratedForcing("surface", True),)
    plan.step("segment", first, last, forcing=forcing)

    counts = plan.run("segment").forcing_counts(read_files=False)

    assert counts == (ForcingCount("surface", 1, most),)


def test_step_named_twice_gives_its_files_once(plan: Plan) -> None:
    """`nest-from` takes a step's files once however often it is listed."""
    extract = {
        "do_extract": True,
        "output_period_extract": 86400,
        "nrpf_extract": 1,
    }
    plan.step("parent", T0, T0 + 3 * DAY, {"extract_data_settings": extract})
    config = {"nest-from": {"step": "parent;parent"}}
    plan.step("child", T0, T0 + 3 * DAY, directives=config)

    counts = plan.run("child").forcing_counts(read_files=False)

    assert counts == (ForcingCount("boundary", 3, 3),)


def test_external_source_resolves_in_its_own_workplan(
    tmp_path: Path, plan: Plan, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`step@alias` is looked up in the run the alias names, not in this one."""
    other = Plan(tmp_path, plan.produced)
    # the same step name in both workplans, with different dates
    other.step("source-1", T0, T0 + 5 * DAY, restarts(), producer="make-there")
    there = other.build()
    monkeypatch.setattr(ExternalRuns, "workplan", lambda self, alias: there)
    plan.step("source-1", T0, T0 + 2 * DAY, restarts())
    config = {"continue-from": {"step": "source-1@ext"}}
    plan.step("next", T0, T0 + 9 * DAY, directives=config)

    run = PlannedRuns(plan.build(ext="earlier-run")).get("next")

    assert run.start == T0 + 5 * DAY


def _listing(paths: list[Path]) -> dict[str, t.Any]:
    """Overrides that list `paths` as the boundary forcing."""
    data = [{"location": str(path)} for path in paths]
    return {"forcing": {"boundary": {"data": data}}}


def test_listed_files_are_counted_by_window(plan: Plan, tmp_path: Path) -> None:
    """Files here are counted by their records; a missing one only may be read."""
    reference = {"model_reference_date": "2012-01-01"}
    paths = [tmp_path / f"bry{i}.nc" for i in range(4)]
    for i, path in enumerate(paths):
        times = ("bry_time", [10.0 * i, 10.0 * i + 9])
        data = {"bry_time": times, "zeta_west": ("bry_time", [0.0, 0.0])}
        xr.Dataset(data, attrs=reference).to_netcdf(path)
    start, end = T0 + 12 * DAY, T0 + 14 * DAY
    plan.step("child", start, end, overrides=_listing([*paths, tmp_path / "no.nc"]))
    run = plan.run("child")

    assert run.forcing_counts(read_files=True) == (ForcingCount("boundary", 1, 2),)
    assert run.forcing_counts(read_files=False) == (ForcingCount("boundary", 0, 5),)


def test_overrides_are_merged_over_the_emitted_settings(plan: Plan) -> None:
    """A deferred step's overrides change their own keys and keep the rest."""
    change = {"namelist_overrides": {"basic_output_settings": {"wrt_file_rst": False}}}
    plan.step("parent", T0, T0 + DAY, restarts(), overrides=change)

    assert plan.run("parent").group("basic_output_settings") == {
        "wrt_file_rst": False,
        "output_period_rst": 86400,
    }


def test_text_override_is_read_as_a_number(plan: Plan) -> None:
    """YAML gives `8.64e4` as text; the namelist, and the plan, take the number."""
    change = {"basic_output_settings": {"output_period_rst": "8.64e4"}}
    plan.step(
        "parent", T0, T0 + DAY, restarts(), overrides={"namelist_overrides": change}
    )

    assert plan.run("parent").last_restart == T0 + DAY


def test_one_value_is_read_as_a_list(plan: Plan) -> None:
    """A field that wraps one value in a list does so in an override as well."""
    change = {"zslice_settings": {"vecdep": 100.0}}
    plan.step("parent", T0, T0 + DAY, overrides={"namelist_overrides": change})

    assert plan.run("parent").group("zslice_settings")["vecdep"] == [100.0]


@pytest.mark.parametrize(
    "overrides",
    [
        {"namelist_overrides": {"basic_output_settings": None}},
        {"namelist_overrides": {"basic_output_settings": "off"}},
        {"namelist_overrides": {"basic_output_settings": {"wrt_file_rst": "maybe"}}},
        {"namelist_overrides": "off"},
        {"runtime_params": {"end_date": "soon"}},
        {"runtime_params": "never"},
    ],
    ids=["null-group", "text-group", "value", "text", "date", "text-dates"],
)
def test_malformed_overrides_leave_the_plan_unknown(
    plan: Plan, overrides: dict[str, t.Any]
) -> None:
    """A malformed override never stops the check with an error of its own."""
    plan.step("parent", T0, T0 + DAY, restarts(), overrides=overrides)

    with pytest.raises(PlanUnknownError):
        _ = plan.run("parent").last_restart


def test_a_directory_is_listed_once(
    plan: Plan, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Steps that take files from the same directory share its listing."""
    (tmp_path / "east_bry.20120101000000.nc").touch()
    listed: list[Path] = []
    find = BoundaryFile.find

    def spy(path: Path) -> t.Any:
        listed.append(path)
        return find(path)

    monkeypatch.setattr(BoundaryFile, "find", spy)
    config = {"nest-from": {"path": str(tmp_path)}}
    for name in ("one", "two"):
        plan.step(name, T0, T0 + DAY, directives=config)
    runs = PlannedRuns(plan.build())

    for name in ("one", "two"):
        runs.get(name).forcing_counts(read_files=False)

    assert listed == [tmp_path]


def test_a_listed_file_is_opened_once(
    plan: Plan, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Steps that list the same file share what was read of it."""
    path = tmp_path / "bry.nc"
    path.touch()
    opened: list[Path] = []
    monkeypatch.setattr(planned_run, "read_file_times", opened.append)
    for name in ("one", "two"):
        plan.step(name, T0, T0 + DAY, overrides=_listing([path]))
    runs = PlannedRuns(plan.build())

    counts = [runs.get(name).forcing_counts(read_files=True) for name in ("one", "two")]

    assert counts == [(ForcingCount("boundary", 1, 1),)] * 2
    assert opened == [path]


def _own_blueprint_step(tmp_path: Path, data: dict[str, t.Any]) -> PlannedRun:
    """The planned run of a step that lists its own blueprint."""
    path = tmp_path / "toy.yaml"
    path.write_text(yaml.safe_dump(data))
    step = LiveStep(
        name="own", application=APP_NAME, blueprint=str(path), working_dir=tmp_path
    )
    workplan = LiveWorkplan(name="toy", description="toy", steps=[step])
    return PlannedRuns(workplan).get("own")


def test_own_blueprint_namelist_is_read_with_overrides(tmp_path: Path) -> None:
    """A local `.nml` is read and `namelist_overrides` applied over it."""
    data = gpu_blueprint(tmp_path, param_settings={"nt_cdr_dor": 3})

    param = _own_blueprint_step(tmp_path, data).group("param_settings")

    # llm is the file's value
    assert (param["nt_cdr_dor"], param["llm"]) == (3, 199)


def test_own_overrides_are_validated_as_the_launch_does(tmp_path: Path) -> None:
    """One value for a list is taken, and a value the launch refuses is unknown."""
    data = gpu_blueprint(tmp_path, zslice_settings={"vecdep": 100.0})
    run = _own_blueprint_step(tmp_path, data)
    assert run.group("zslice_settings")["vecdep"] == [100.0]

    data["namelist_overrides"] = {"zslice_settings": {"do_zslice": "maybe"}}
    with pytest.raises(PlanUnknownError, match="namelist_overrides are not valid"):
        _ = _own_blueprint_step(tmp_path, data).settings


def test_remote_namelist_is_unknown(tmp_path: Path) -> None:
    """A namelist that is not on this machine cannot be told."""
    data = gpu_blueprint(tmp_path)
    data["code"]["run_time"]["location"] = "https://example.com/repo.git"

    with pytest.raises(PlanUnknownError, match="not a file on this machine"):
        _ = _own_blueprint_step(tmp_path, data).settings


def test_producer_that_cannot_tell_is_unknown(tmp_path: Path) -> None:
    """A producer whose application describes no run leaves the step unknown."""
    content = {
        "name": "toy",
        "description": "toy",
        "application": "hello_world",
        "state": "draft",
        "target": "toy",
        "schema_version": "1.0.0",
    }
    path = tmp_path / "hello.yaml"
    path.write_text(yaml.safe_dump(content))
    producer = LiveStep(
        name="make",
        application="hello_world",
        blueprint=str(path),
        working_dir=tmp_path,
    )
    consumer = LiveStep(
        name="child",
        application=APP_NAME,
        blueprint={"from_step": "make"},
        depends_on=["make"],
        working_dir=tmp_path,
    )
    workplan = LiveWorkplan(name="toy", description="toy", steps=[producer, consumer])

    with pytest.raises(PlanUnknownError, match="only known once it has run"):
        _ = PlannedRuns(workplan).get("child").blueprint
