"""Tests for the ``idealized_box`` application.

Most replace roms-tools with a stand-in, so they run with any release. Those
marked `needs_idealized_box` use the real `roms_tools.IdealizedBox` and are
skipped where the installed roms-tools does not have it.
"""

import asyncio
import importlib.util
import logging
from pathlib import Path
from typing import Any
from unittest import mock

import numpy as np
import pytest
import xarray as xr
import yaml
from typer.testing import CliRunner

from cstar.applications.core import RunnerRequest, get_application
from cstar.applications.idealized_box import (
    IdealizedBoxBlueprint,
    IdealizedBoxRunner,
)
from cstar.cli.workplan.check import app as workplan_check
from cstar.entrypoint.config import ServiceConfiguration
from cstar.execution.handler import ExecutionStatus
from cstar.orchestration.check import deep_check
from cstar.orchestration.models import Workplan
from cstar.orchestration.orchestration import LiveStep
from cstar.orchestration.transforms import preflight_overrides
from cstar.roms import precheck
from cstar.roms.gpu_simulation import ROMSGpuSimulation

FILES = ["box_grid.nc", "box_initial_conditions.nc", "box_surface_forcing.nc"]


def _has_idealized_box() -> bool:
    if importlib.util.find_spec("roms_tools") is None:
        return False
    import roms_tools

    return hasattr(roms_tools, "IdealizedBox")


needs_idealized_box = pytest.mark.skipif(
    not _has_idealized_box(), reason="the installed roms-tools has no IdealizedBox"
)

# as a workplan file gives them: YAML reads the dates as a date and a datetime
BOX: dict[str, Any] = yaml.safe_load(
    """
    nx: 6
    ny: 6
    dx: 9000.0
    depth: 4000.0
    latitude: 43.3
    N: 20
    theta_s: 5.0
    theta_b: 2.0
    hc: 300.0
    start_time: 2012-01-01
    end_time: 2012-01-03T00:00:00
    surface_temperature: 20.0
    temperature_gradient: 0.01
    constant_below: 500.0
    salinity: 35.0
    heat_flux: -75.0
    """
)


def _blueprint(tmp_path: Path, box: dict[str, Any]) -> IdealizedBoxBlueprint:
    return IdealizedBoxBlueprint(
        name="box", description="A box.", working_dir=tmp_path, box=box
    )


def _run(blueprint: IdealizedBoxBlueprint) -> ExecutionStatus:
    request: RunnerRequest[IdealizedBoxBlueprint] = RunnerRequest(
        "unused://blueprint", IdealizedBoxBlueprint
    )
    request._bp = blueprint
    runner = IdealizedBoxRunner(
        request,
        ServiceConfiguration(
            as_service=False, loop_delay=0, health_check_frequency=None
        ),
    )
    return asyncio.run(runner.run()).state.status


def _preflight(tmp_path: Path, box: dict[str, Any]) -> None:
    """Check an inline `box` step as scheduling a workplan does."""
    preflight_overrides(
        LiveStep(
            name="box",
            application="idealized_box",
            blueprint="inline",
            blueprint_overrides={"box": box},
            working_dir=tmp_path / "box",
        )
    )


def _problems(tmp_path: Path, box: dict[str, Any]) -> list[str]:
    app = get_application("idealized_box")
    return list(app.blueprint_problems(_blueprint(tmp_path, box)))


@pytest.fixture
def stand_in(monkeypatch: pytest.MonkeyPatch) -> mock.Mock:
    """A roms-tools whose `IdealizedBox` writes empty files."""

    def save(directory: Path, **names: str) -> list[Path]:
        directory.mkdir(parents=True, exist_ok=True)
        paths = [directory / name for name in names.values()]
        for path in paths:
            path.touch()
        return paths

    fake = mock.Mock()
    fake.IdealizedBox.return_value.save.side_effect = save
    monkeypatch.setattr("cstar.applications.idealized_box.roms_tools", fake)
    return fake


def test_the_run_hands_over_the_box_and_writes_the_files(
    tmp_path: Path, stand_in: mock.Mock
) -> None:
    assert _run(_blueprint(tmp_path, {"nx": 6, "dx": 2.0})) is (
        ExecutionStatus.COMPLETED
    )

    stand_in.IdealizedBox.assert_called_once_with(nx=6, dx=2.0)
    assert sorted(p.name for p in (tmp_path / "output").iterdir()) == FILES


@pytest.mark.parametrize(
    "error",
    [
        TypeError("got an unexpected keyword argument 'dxx'"),
        ValueError("`dx` must be above 0, got -1.0."),
        OverflowError("int too large to convert to float"),
    ],
)
def test_the_check_reports_what_roms_tools_refuses(
    tmp_path: Path, stand_in: mock.Mock, error: Exception
) -> None:
    stand_in.IdealizedBox.side_effect = error

    assert _problems(tmp_path, {"dxx": 1}) == [f"box: {error}"]
    with pytest.raises(ValueError, match="box: "):
        _preflight(tmp_path, {"dxx": 1})


def test_the_check_says_that_roms_tools_is_too_old(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "cstar.applications.idealized_box.roms_tools",
        mock.Mock(spec=["__version__"], __version__="5.6.0"),
    )

    [problem] = _problems(tmp_path, {})

    assert "needs roms_tools.IdealizedBox" in problem
    assert "5.6.0" in problem


def test_artifacts(tmp_path: Path) -> None:
    app = get_application("idealized_box")

    specs = app.artifacts(_blueprint(tmp_path, {}))

    assert [(str(s.kind), s.pattern) for s in specs] == [
        ("grid", "output/box_grid.nc"),
        ("initial_conditions", "output/box_initial_conditions.nc"),
        ("surface_forcing", "output/box_surface_forcing.nc"),
    ]


@needs_idealized_box
def test_the_real_box_is_checked_and_written(tmp_path: Path) -> None:
    _preflight(tmp_path, BOX)  # dates as YAML reads them
    _preflight(tmp_path, {**BOX, "start_time": "2012-01-01T00:00:00"})

    assert _run(_blueprint(tmp_path, BOX)) is ExecutionStatus.COMPLETED

    with xr.open_dataset(tmp_path / "output" / FILES[2], decode_times=False) as ds:
        np.testing.assert_array_equal(ds["shflux"], -75.0)
    assert all((tmp_path / "output" / name).is_file() for name in FILES)


@needs_idealized_box
@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"salinty": 35.0}, "salinty"),
        ({"depth": -1.0}, "`depth` must be above 0"),
    ],
)
def test_the_real_box_refuses_at_the_check(
    tmp_path: Path, changes: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        _preflight(tmp_path, {**BOX, **changes})


@needs_idealized_box
def test_an_empty_box_is_refused_at_the_check(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="missing .* required"):
        _preflight(tmp_path, {})


def _model_simulation(
    tmp_path: Path, end_date: str, box: dict[str, Any] = BOX
) -> ROMSGpuSimulation:
    """A `ucla_roms_gpu` simulation of the files an `idealized_box` step wrote."""
    assert _run(_blueprint(tmp_path / "box", box)) is ExecutionStatus.COMPLETED
    folder = str(tmp_path / "box" / "output")
    path = _model_blueprint(tmp_path, folder, end_date)
    return ROMSGpuSimulation.from_blueprint(str(path))


def _model_blueprint(tmp_path: Path, folder: str, end_date: str) -> Path:
    """Write a `ucla_roms_gpu` blueprint that reads the box's files in `folder`."""
    grid, initial, surface = (f"{folder}/{name}" for name in FILES)

    runtime = tmp_path / "runtime"
    runtime.mkdir()
    fixtures = Path(__file__).parents[1] / "roms" / "fixtures"
    (runtime / "namelist.nml").write_text(
        (fixtures / "example_namelist_v0_17_0.nml").read_text()
    )
    blueprint = {
        "name": "box-model",
        "description": "A box.",
        "application": "ucla_roms_gpu",
        "schema_version": "2.1.0",
        "valid_start_date": "2012-01-01T00:00:00",
        "valid_end_date": "2012-02-01T00:00:00",
        "working_dir": str(tmp_path / "model"),
        "code": {
            "roms": {
                "location": "https://github.com/CWorthy-ocean/roms-marbl-gpu.git",
                "commit": "0.2.0",
            },
            "run_time": {
                "location": str(runtime),
                "branch": "na",
                "filter": {"files": ["namelist.nml"]},
            },
        },
        "grid": {"data": [{"location": grid}]},
        "initial_conditions": {"data": [{"location": initial}]},
        "forcing": {
            "boundary": {"data": []},
            "surface": {"data": [{"location": surface}]},
        },
        "tiling": {"n_procs_x": 1, "n_procs_y": 1, "nodes": 1, "writers_per_node": 1},
        "runtime_params": {
            "start_date": "2012-01-01T00:00:00",
            "end_date": end_date,
        },
        "namelist_overrides": {
            "param_settings": {"llm": 6, "mmm": 6, "np_xi": 1, "np_eta": 1},
            "boundary_settings": {
                "ew_periodic": True,
                "ns_periodic": True,
                "obc_west": False,
                "obc_east": False,
                "obc_south": False,
                "obc_north": False,
                "use_m3_boundary_data": False,
                "use_t_boundary_data": False,
            },
            "surf_frc_settings": {"surf_frc_type": "flux", "interp_flux_frc": False},
            "tidal_frc_settings": {"bry_tides": False, "pot_tides": False},
            "river_frc_settings": {"river_source": False},
            "basic_output_settings": {
                "wrt_file_rst": True,  # so that the restart's size is judged
                "output_period_rst": 86400.0,
                "output_period_his": 86400.0,
                "nrpf_his": 1,
                "wrt_file_his": False,
                "wrt_file_avg": False,
            },
        },
    }
    path = tmp_path / "model.yaml"
    path.write_text(yaml.safe_dump(blueprint, sort_keys=False))
    return path


@pytest.mark.parametrize(("producer", "passes"), [("box", True), ("nope", False)])
def test_workplan_check_of_a_box_and_a_model_step_on_its_files(
    tmp_path: Path, stand_in: mock.Mock, producer: str, passes: bool
) -> None:
    # placeholders are filled in the workplan only, so the overrides carry them
    model = _model_blueprint(tmp_path, "replaced", "2012-01-03T00:00:00")
    grid, initial, surface = (
        {"data": [{"location": f"{{{{output_dir: {producer}}}}}/{name}"}]}
        for name in FILES
    )
    overrides = {
        "grid": grid,
        "initial_conditions": initial,
        "forcing": {"surface": surface},
    }
    workplan = {
        "schema_version": "1.3.0",
        "name": "box",
        "description": "A box and a model run of it.",
        "state": "draft",
        "steps": [
            {
                "name": "box",
                "application": "idealized_box",
                "blueprint": "inline",
                "blueprint_overrides": {"box": {"nx": 6}},
            },
            {
                "name": "model",
                "application": "ucla_roms_gpu",
                "blueprint": str(model),
                "depends_on": ["box"],
                "blueprint_overrides": overrides,
            },
        ],
    }
    path = tmp_path / "workplan.yaml"
    path.write_text(yaml.safe_dump(workplan, sort_keys=False))

    result = CliRunner().invoke(workplan_check, [str(path)])

    assert (result.exit_code == 0) is passes, result.output
    if not passes:
        return
    stand_in.IdealizedBox.assert_called_with(nx=6)
    resolved, problems = asyncio.run(
        deep_check(
            Workplan.model_validate(workplan), None, launcher_factory=mock.Mock()
        )
    )
    assert problems == []
    assert resolved is not None
    directive = resolved.steps[1].model_dump(mode="json")["directives"]
    filled = directive["apply-overrides"]["overrides"]
    location = filled["grid"]["data"][0]["location"]
    assert location.endswith(f"/tasks/box/output/{FILES[0]}")


def _stage(sim: ROMSGpuSimulation) -> None:
    """`setup()` without the parts that need the GPU system and the model code."""
    with (
        mock.patch.object(ROMSGpuSimulation, "_gpu_environment"),
        mock.patch.object(ROMSGpuSimulation, "_setup_code"),
    ):
        sim.setup()


@needs_idealized_box
def test_a_gpu_step_stages_the_files_and_an_empty_boundary_list(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sim = _model_simulation(tmp_path, "2012-01-03T00:00:00")

    judged: list[tuple[str, Any]] = []
    judge = precheck.judge_restart

    def spy(layout: Any, **kwargs: Any) -> Any:
        verdict = judge(layout, **kwargs)
        judged.append((Path(kwargs["grid"]).name, verdict.problem))
        return verdict

    monkeypatch.setattr(precheck, "judge_restart", spy)
    with caplog.at_level(logging.WARNING):
        _stage(sim)
        sim.pre_run()
        namelist = sim.roms_runtime_settings

    assert sim.boundary_forcing == []
    staged = {p.name for p in sim.fs_manager.input_datasets_dir.iterdir()}
    assert staged == set(FILES)
    assert [Path(p).name for p in namelist.forcing_files.frcfiles] == [FILES[2]]
    assert Path(namelist.grid_settings.grdname).name == FILES[0]
    assert Path(namelist.initial_conditions.inifile).name == FILES[1]
    assert namelist.surf_frc_settings.surf_frc_type == "flux"
    assert namelist.boundary_settings.ew_periodic
    assert namelist.boundary_settings.ns_periodic
    # the restart's size was judged on the staged grid, and nothing left unjudged
    assert judged == [(FILES[0], "")]
    assert "not checked" not in caplog.text.lower()


@needs_idealized_box
def test_staging_reads_the_time_axes_of_the_surface_file(tmp_path: Path) -> None:
    sim = _model_simulation(tmp_path, "2012-01-20T00:00:00")

    with pytest.raises(ValueError, match="shflux") as raised:
        _stage(sim)

    # all five fluxes, each against its own time axis, from one day either side
    assert "shflux, sustr, svstr, swflux and 1 more" in str(raised.value)
    assert "from 2011-12-31 00:00 to 2012-01-04 00:00" in str(raised.value)


@needs_idealized_box
def test_the_model_step_refuses_another_reference_date(tmp_path: Path) -> None:
    box = {**BOX, "model_reference_date": "2001-01-01"}
    sim = _model_simulation(tmp_path, "2012-01-03T00:00:00", box)
    _stage(sim)

    with pytest.raises(ValueError, match="(?i)reference date"):
        sim.pre_run()
