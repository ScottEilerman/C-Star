"""Describing the run a Forge blueprint will emit, before Forge generates it."""

import copy
import typing as t
from datetime import datetime

import pytest
from roms_tools import CDRForcing, TracerPerturbation

from cstar.applications.core import get_application
from cstar.applications.forge.blueprint import (
    CarbonateSensitivitySpec,
    ForgeBlueprint,
    UserProvidedFile,
)
from cstar.applications.forge.emitted_run import emitted_run
from cstar.applications.forge.namelist_model import cdr_tracer_counts
from cstar.applications.ucla_roms_gpu import workplan_check
from cstar.tests.unit_tests.applications.forge.test_resolve_gpu import (
    _CHILD_KWARGS,
    _CPU_MODEL,
    _resolve,
)


@pytest.fixture(scope="module")
def cfg() -> ForgeBlueprint:
    return _resolve()


def _with_cdr(
    cfg: ForgeBlueprint,
    mode: str,
    releases: list[dict[str, t.Any]],
    *,
    lite: bool = True,
) -> ForgeBlueprint:
    """`cfg` with the given CDR mode and releases, by default a CDR-LiTE build."""
    settings = {
        **cfg.model_settings,
        "cppdefs": {**cfg.model_settings["cppdefs"], "cdr_lite": lite},
    }
    cdr = cfg.cdr.model_copy(
        update={"mode": mode, "cdr_forcing": {"releases": releases}}
    )
    return cfg.model_copy(update={"cdr": cdr, "model_settings": settings})


def _release(*tracers: str, tracer_set: str = "cdr_lite") -> dict[str, t.Any]:
    return {"tracer_set": tracer_set, "tracer_fluxes": {n: [1.0] for n in tracers}}


@pytest.mark.parametrize(
    ("releases", "expected"),
    [
        ([_release("ALK")], (1, 0)),
        ([_release("DIC")], (0, 1)),
        ([_release("ALK", "DIC"), _release("ALK"), _release("DIC")], (2, 1)),
        ([_release("ALK", tracer_set="marbl")], (0, 0)),
    ],
    ids=["alkalinity", "dic-only", "several", "marbl-release"],
)
def test_tracer_counts_follow_the_releases(
    cfg: ForgeBlueprint,
    releases: list[dict[str, t.Any]],
    expected: tuple[int, int],
) -> None:
    """Each CDR-LiTE release is one OAE pair, or one DOR tracer without ALK."""
    emitted = emitted_run(_with_cdr(cfg, "simple", releases))

    param = emitted.settings["param_settings"]
    assert (param["nt_cdr_oae"], param["nt_cdr_dor"]) == expected
    assert emitted.uncounted_tracers == ""
    # with MARBL the make leaves the stream as stored
    assert cfg.model_settings["cppdefs"]["marbl"]
    assert not emitted.settings["cdr_lite_output_settings"]["do_cdr_lite_output"]


def test_the_make_switches_the_cdr_lite_stream_on_without_marbl(
    cfg: ForgeBlueprint,
) -> None:
    lite = _with_cdr(cfg, "simple", [_release("ALK")])
    settings = copy.deepcopy(lite.model_settings)
    settings["cppdefs"]["marbl"] = False

    emitted = emitted_run(lite.model_copy(update={"model_settings": settings}))

    assert emitted.settings["cdr_lite_output_settings"]["do_cdr_lite_output"]


def test_tracer_counts_match_the_generated_forcing(cfg: ForgeBlueprint) -> None:
    """The predicted counts are those Forge reads off the forcing roms-tools makes."""
    dates = [datetime(2012, 1, 1), datetime(2012, 1, 3)]
    releases: list[dict[str, t.Any]] = [
        {
            "name": f"release-{i}",
            "lat": 0.0,
            "lon": 0.0,
            "depth": 0.0,
            "times": dates,
            "tracer_set": "cdr_lite",
            "tracer_fluxes": {tracer: [1.0, 1.0] for tracer in tracers},
        }
        for i, tracers in enumerate((["ALK"], ["DIC"], ["ALK", "DIC"], ["DIC"]))
    ]
    made = CDRForcing(
        start_time=dates[0],
        end_time=dates[1],
        releases=[TracerPerturbation(**release) for release in releases],
    )
    counted = cdr_tracer_counts([str(name) for name in made.ds["tracer_name"].values])

    param = emitted_run(_with_cdr(cfg, "simple", releases)).settings["param_settings"]

    assert (counted.n_oae_pairs, counted.n_dor) == (2, 2)
    assert (param["nt_cdr_oae"], param["nt_cdr_dor"]) == (2, 2)


@pytest.mark.parametrize("lite", [True, False], ids=["cdr-lite", "not-lite"])
def test_netcdf_cdr_leaves_the_tracers_uncounted(
    cfg: ForgeBlueprint, lite: bool
) -> None:
    """Only a CDR-LiTE build has tracers to read off its CDR forcing file."""
    emitted = emitted_run(_with_cdr(cfg, "netcdf", [], lite=lite))

    assert ("CDR forcing file" in emitted.uncounted_tracers) is lite
    assert bool(emitted.uncounted_tracers) is lite


def test_unmodelled_keys_take_the_schema_default(cfg: ForgeBlueprint) -> None:
    """A key Forge leaves alone reaches the model at the schema's default."""
    assert "wrt_passive" not in cfg.model_settings["ts_output"]

    emitted = emitted_run(cfg)

    assert emitted.settings["ts_output_settings"]["wrt_passive"] is True
    assert emitted.uncounted_tracers == ""


def test_window_and_tiling_come_from_the_blueprint(cfg: ForgeBlueprint) -> None:
    """The emitted run keeps the Forge run's dates and tiling."""
    blueprint = emitted_run(cfg).blueprint

    assert blueprint["runtime_params"] == {
        "start_date": cfg.run.start_date,
        "end_date": cfg.run.end_date,
    }
    assert blueprint["tiling"]["n_procs_x"] == 2
    assert "forcing" not in blueprint


def test_the_size_of_a_restart_is_fixed_in_advance(cfg: ForgeBlueprint) -> None:
    """The grid's size, the time step, and the restart period are in the emitted
    settings, as the check of the GPU model's tiles needs them; no grid file is.
    """
    emitted = emitted_run(cfg)

    param = emitted.settings["param_settings"]
    grid = cfg.domain.grid_kwargs
    assert [param[key] for key in ("llm", "mmm", "nz")] == [
        grid[key] for key in ("nx", "ny", "N")
    ]
    assert emitted.settings["time_stepping"]["dt"] == cfg.domain.dt
    assert emitted.settings["basic_output_settings"]["output_period_rst"] > 0
    assert "grid" not in emitted.blueprint


def test_a_given_grid_file_is_named(cfg: ForgeBlueprint) -> None:
    """A user's grid file is the run's, land mask included."""
    grid = UserProvidedFile(location="/toy/grid.nc", content_hash="abc")
    domain = cfg.domain.model_copy(update={"grid_file": grid})

    emitted = emitted_run(cfg.model_copy(update={"domain": domain}))

    assert emitted.blueprint["grid"] == {"data": [{"location": "/toy/grid.nc"}]}


def test_listed_sensitivities_are_carried_over(cfg: ForgeBlueprint) -> None:
    """Sensitivity files the Forge blueprint lists are in the emitted one."""
    path = "/toy/a_cdrgas.20120101000000.nc"
    spec = CarbonateSensitivitySpec(
        files=[UserProvidedFile(location=path, content_hash="abc")]
    )

    emitted = emitted_run(cfg.model_copy(update={"carbonate_sensitivity": spec}))

    assert emitted.blueprint["forcing"]["carbonate_sensitivity"]["data"] == [
        {"location": path}
    ]


@pytest.mark.parametrize("stored", [True, False])
def test_parent_extracts_boundaries(stored: bool) -> None:
    """The stored switch wins over the one generation sets, as at the end of the
    make.
    """
    parent = _resolve(
        children={"child": {"grid_kwargs": _CHILD_KWARGS}}, nest_period=1800.0
    )

    section = {**parent.model_settings["extract_data"], "do_extract": stored}
    settings = {**parent.model_settings, "extract_data": section}
    parent = parent.model_copy(update={"model_settings": settings})

    extract = emitted_run(parent).settings["extract_data_settings"]

    assert extract["do_extract"] is stored


def test_forcing_sources_and_their_grouping(cfg: ForgeBlueprint) -> None:
    """Each source is one entry: monthly, one file, or decided by its data."""
    forcing = [(f.kind, f.monthly) for f in emitted_run(cfg).forcing]

    assert forcing == [
        ("surface", True),  # ERA5
        ("surface", False),  # UNIFIED climatology
        ("surface", None),  # MBL_co2
        ("surface", False),  # WOA climatology
        ("boundary", True),  # GLORYS
        ("boundary", False),  # UNIFIED climatology
        ("tidal", False),
        ("river", None),
    ]


@pytest.mark.parametrize("on", [True, False])
def test_boundary_export_is_described(cfg: ForgeBlueprint, on: bool) -> None:
    """The boundary export's switch and periods reach the emitted settings."""
    export = {**cfg.model_settings["upscale_output"], "do_upscale": on}
    settings = {**cfg.model_settings, "upscale_output": export}

    emitted = emitted_run(cfg.model_copy(update={"model_settings": settings}))

    written = emitted.settings["upscale_settings"]
    assert written["do_upscale"] is on
    assert written["output_period_upscale"] == export["output_period_uscl"]
    assert written["nrpf_upscale"] == export["nrpf_uscl"]


def test_cpu_blueprint_is_described_too() -> None:
    """A `ucla_roms` blueprint gets the CPU namelist schema."""
    emitted = emitted_run(_resolve(model=_CPU_MODEL))

    assert "Gpu" not in emitted.namelist_schema.__name__
    assert emitted.settings["basic_output_settings"]


def test_application_describes_its_emitted_run(cfg: ForgeBlueprint) -> None:
    """The `forge` application's hook returns the description."""
    emitted = get_application("forge").emitted_run(cfg)

    assert emitted is not None
    assert "Gpu" in emitted.namelist_schema.__name__


@pytest.mark.parametrize(
    ("model", "warned"), [({}, True), ({"model": _CPU_MODEL}, False)]
)
def test_application_warns_of_gpu_limits(
    monkeypatch: pytest.MonkeyPatch, model: dict[str, str], warned: bool
) -> None:
    """Only a GPU blueprint is warned of what the GPU model would refuse."""
    monkeypatch.setattr(workplan_check, "emitted_run_warnings", lambda _: ["limit"])

    warnings = get_application("forge").blueprint_warnings(_resolve(**model))

    assert ("limit" in warnings) is warned
