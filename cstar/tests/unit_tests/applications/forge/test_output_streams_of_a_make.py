"""An output stream whose files do not divide the restart period is refused before
a make starts, not when its inputs have all been made.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pytest
import yaml
from typer.testing import CliRunner

from cstar.applications.forge.blueprint import CdrSpec, NestedChild
from cstar.applications.forge.engine import (
    blueprint_problems,
    process_forge_blueprint,
    split_model_settings,
)
from cstar.applications.forge.executor import ForgeExecutor
from cstar.applications.forge.host import HostPaths
from cstar.applications.forge.input_generator import extract_data_settings
from cstar.applications.forge.namelist_model import (
    canonical_output_sections_for_precheck,
    run_time_settings_for_ref,
    settings_as_made,
)
from cstar.base.exceptions import InvalidForgeBlueprintError
from cstar.cli.workplan.check import app as workplan_check
from cstar.roms.precheck import _STREAM_CHECKS
from cstar.tests.unit_tests.applications.forge.test_early_refusals import (
    _merge,
    _resolve,
)
from cstar.tests.unit_tests.applications.forge.test_forge_blueprint import (
    _PHYSICS_ONLY_FORCING,
    _build_cdr_lite,
    _cdr_lite_forcing,
    _cdr_lite_release,
)

if TYPE_CHECKING:
    from pathlib import Path

    from cstar.applications.forge.blueprint import ForgeBlueprint

_DAY = 86400.0
_CHILD = {"nx": 8, "ny": 8, "N": 3, "theta_s": 5.0, "theta_b": 2.0, "hc": 250.0}
_HALF_YEAR = {"wrt_file_rst": True, "output_period_rst": 181 * _DAY}


def _edit(bp: ForgeBlueprint, **sections: dict[str, Any]) -> ForgeBlueprint:
    """`bp` edited by hand: the resolver never saw these values."""
    settings = _merge(bp.model_settings, sections)
    return bp.model_copy(update={"model_settings": settings})


def _history(
    records: int, model: str = "roms-marbl-0.18-default", **restarts: Any
) -> ForgeBlueprint:
    """A blueprint with `records` daily history records a file and, unless said
    otherwise, restarts after 181 days.
    """
    ocean_vars = {
        "wrt_file_his": True,
        "output_period_his": _DAY,
        "nrpf_his": records,
        "wrt_file_avg": False,
        "monthly_restarts": False,
        **_HALF_YEAR,
        **restarts,
    }
    return _edit(_resolve(model), ocean_vars=ocean_vars)


def test_refused_with_the_rule_of_the_end_of_the_make() -> None:
    (problem,) = blueprint_problems(_history(31))

    assert problem.startswith(
        "basic_output_settings.nrpf_his (31) * "
        "basic_output_settings.output_period_his (86400.0 s) = 2678400.0 s"
    )
    assert "stream 'his'" in problem


@pytest.mark.parametrize(
    "bp",
    [
        lambda: _history(1),
        lambda: _history(31, monthly_restarts=True),
        lambda: _history(31, wrt_file_rst=False),
        lambda: _history(31, wrt_file_his=False),
    ],
    ids=["one-record", "monthly-restarts", "restarts-off", "stream-off"],
)
def test_passes(bp: Any) -> None:
    assert blueprint_problems(bp()) == []


def test_an_older_release_checks_with_monthly_restarts_too() -> None:
    bp = _history(31, "roms-marbl-0.15-default", monthly_restarts=True)

    (problem,) = blueprint_problems(bp)

    assert "nrpf_his (31)" in problem


def test_refused_before_anything_is_made() -> None:
    def no_executor(*_: Any, **__: Any) -> Any:
        pytest.fail("the make started")

    with pytest.raises(InvalidForgeBlueprintError, match="nrpf_his"):
        process_forge_blueprint(_history(31), executor_factory=no_executor)


@pytest.mark.parametrize("records", [31, 1])
def test_workplan_check(tmp_path: Path, records: int) -> None:
    blueprint = tmp_path / "forge.yaml"
    _history(records).to_yaml(blueprint)
    step = {"name": "make", "application": "forge", "blueprint": str(blueprint)}
    workplan = tmp_path / "workplan.yaml"
    text = {"name": "toy", "description": "toy", "steps": [step]}
    workplan.write_text(yaml.safe_dump(text))

    result = CliRunner().invoke(workplan_check, [str(workplan)])

    assert bool(result.exit_code) == (records == 31), result.output
    assert ("nrpf_his (31)" in result.output) == (records == 31)


def test_the_cdr_lite_stream_the_make_turns_on() -> None:
    bp = _build_cdr_lite()
    edited = _edit(
        bp,
        ocean_vars={**_HALF_YEAR, "wrt_file_his": False, "wrt_file_avg": False},
        cdr_lite_output={"output_period": _DAY, "nrpf": 31},
    )
    assert edited.model_settings["cdr_lite_output"]["do_cdr_lite_output"] is False

    (problem,) = blueprint_problems(edited)

    assert "cdr_lite_output_settings.nrpf_cdr_lite (31)" in problem


def _release() -> dict[str, Any]:
    """A release for a build with MARBL, or without any BGC."""
    release = _cdr_lite_release()
    release.pop("tracer_set", None)
    return release


def _with_forcing(model: str = "roms-marbl-0.18-default") -> ForgeBlueprint:
    """A MARBL blueprint with an active CDR forcing."""
    cdr = {"mode": "simple", "cdr_forcing": _cdr_lite_forcing()}
    for release in cdr["cdr_forcing"]["releases"]:
        release["lat"], release["lon"] = 55.0, 0.0
    return _resolve(model, cdr=cdr)


@pytest.mark.parametrize("forced", [True, False], ids=["forcing", "no-forcing"])
def test_the_cdr_stream_an_active_forcing_turns_on(forced: bool) -> None:
    bp = _edit(
        _with_forcing() if forced else _resolve(),
        ocean_vars={**_HALF_YEAR, "wrt_file_his": False, "wrt_file_avg": False},
        cdr_output={"do_cdr_output": False, "output_period": _DAY, "nrpf": 31},
    )

    problems = blueprint_problems(bp)

    if not forced:
        assert problems == []
    else:
        (problem,) = problems
        assert "cdr_output_settings.nrpf_cdr (31)" in problem


@pytest.mark.parametrize(("nest_period", "stops"), [(_DAY, True), (1800.0, False)])
def test_the_extraction_period_is_the_domain_one(
    nest_period: float, stops: bool
) -> None:
    """Generation writes ``extract_period`` from the domain, whatever the settings
    hold: 24 records a file.
    """
    child = {"grid_kwargs": {"nx": 8, "ny": 8, "N": 3}}
    bp = _edit(
        _resolve(),
        ocean_vars={**_HALF_YEAR, "wrt_file_his": False, "wrt_file_avg": False},
        extract_data={"do_extract": True, "extract_period": 7.0, "nrpf": 24},
    )
    domain = bp.domain.model_copy(
        update={
            "children": {"child": NestedChild.model_validate(child)},
            "nest_period": nest_period,
        }
    )

    problems = blueprint_problems(bp.model_copy(update={"domain": domain}))

    assert any("nrpf_extract (24)" in p for p in problems) == stops
    assert all("domain.nest_period" in p for p in problems)


@pytest.mark.parametrize("built", [True, False])
def test_a_stream_the_cppdefs_switch_off_is_not_counted(built: bool) -> None:
    bp = _edit(
        _resolve("roms-marbl-0.18-default"),
        ocean_vars={**_HALF_YEAR, "wrt_file_his": False, "wrt_file_avg": False},
        diagnostics={"diag_uv": True, "output_period": _DAY, "nrpf": 31},
        cppdefs={"diagnostics": built},
    )

    problems = [p for p in blueprint_problems(bp) if "nrpf_diag" in p]

    assert bool(problems) == built


def test_an_active_forcing_compiles_the_cdr_stream_of_an_older_release() -> None:
    """Before ucla-roms 0.17.0 the stream also needs cppdefs.cdr_forcing, which
    the make switches on.
    """
    bp = _edit(
        _with_forcing("roms-marbl-0.15-default"),
        ocean_vars={**_HALF_YEAR, "wrt_file_his": False, "wrt_file_avg": False},
        cdr_output={"do_cdr_output": True, "output_period": _DAY, "nrpf": 31},
        cppdefs={"cdr_forcing": False},
    )
    (problem,) = blueprint_problems(bp)

    assert "cdr_output_settings.nrpf_cdr (31)" in problem


def _parent(bp: ForgeBlueprint, nest_period: float = 3600.0) -> ForgeBlueprint:
    child = {"grid_kwargs": _CHILD}
    domain = bp.domain.model_copy(
        update={
            "children": {"child": NestedChild.model_validate(child)},
            "nest_period": nest_period,
        }
    )
    return bp.model_copy(update={"domain": domain})


@pytest.mark.parametrize("stored", [False, True])
def test_a_parent_extracts_unless_its_settings_say_not(stored: bool) -> None:
    """The stored switch wins over the one generation sets."""
    bp = _resolve()
    settings = _merge(
        bp.model_settings,
        {"ocean_vars": {**_HALF_YEAR, "wrt_file_his": False, "wrt_file_avg": False}},
    )
    settings["extract_data"] = {**settings["extract_data"], "do_extract": stored}
    bp = _parent(bp.model_copy(update={"model_settings": settings}), 7000.0)

    problems = blueprint_problems(bp)

    assert any("nrpf_extract" in p for p in problems) == stored


@pytest.mark.parametrize(
    ("stream", "section", "extra"),
    [
        (
            "nrpf_cdr_gas",
            "cdr_gas_exch_output",
            {"do_cdr_gas_exch_output": True},
        ),
        ("nrpf_cdr", "cdr_output", {"do_cdr_output": True}),
    ],
    ids=["gas-exchange", "cdr"],
)
def test_a_cdr_stream_switches_on_the_cppdef_an_older_release_needs(
    stream: str, section: str, extra: dict[str, bool]
) -> None:
    """No CDR forcing: the stream alone makes the make set ``cdr_forcing``."""
    bp = _edit(
        _resolve("roms-marbl-0.15-default"),
        ocean_vars={**_HALF_YEAR, "wrt_file_his": False, "wrt_file_avg": False},
        cppdefs={"cdr_forcing": False},
        **{section: {**extra, "output_period": _DAY, "nrpf": 31}},
    )

    (problem,) = blueprint_problems(bp)

    assert f"{stream} (31)" in problem


@pytest.mark.parametrize(
    "options",
    [{"only_inputs": ["grid"]}, {"configure": False}],
    ids=["only-inputs", "no-configure"],
)
def test_a_run_that_never_configures_the_build_warns(
    options: dict[str, Any], caplog: pytest.LogCaptureFixture
) -> None:
    class Stop(Exception):
        pass

    def factory(*_: Any, **__: Any) -> Any:
        raise Stop

    with pytest.raises(Stop):
        process_forge_blueprint(_history(31), executor_factory=factory, **options)

    assert "nrpf_his (31)" in caplog.text


def test_a_clearer_problem_is_listed_first() -> None:
    """``cppdefs.marbl`` on in a blueprint that builds no MARBL."""
    bp = _history(31)
    bp = bp.model_copy(update={"code": bp.code.model_copy(update={"marbl": None})})

    first, second = blueprint_problems(bp)

    assert "cppdefs.marbl is on" in first
    assert "nrpf_his (31)" in second


def _configured(cfg: ForgeBlueprint, tmp_path: Path) -> dict[str, Any]:
    """The settings `configure_build` leaves, on stand-ins for what generation
    writes.
    """
    host = HostPaths(working_dir=tmp_path, source_data_cache=tmp_path, system="test")
    executor = "cstar.applications.forge.executor"
    with patch(f"{executor}.rt.Grid"), patch(f"{executor}.rt.align_grids"):
        builder = ForgeExecutor.from_forge_blueprint(cfg, host=host)
    builder._settings_run_time.update(
        grid={"grid_file": "grid.nc"},
        s_coord={"theta_s": 5.0, "theta_b": 2.0, "tcline": 250.0},
        initial={"initial_file": "ic.nc"},
        forcing={"surface_forcing_path": "frc.nc"},
    )
    if cfg.domain.is_parent:
        child = {"N": 3, "theta_s": 5.0, "theta_b": 2.0, "hc": 250.0}
        builder._settings_run_time.setdefault("extract_data", {}).update(
            extract_data_settings("d", {"child": child}, cfg.domain.nest_period)
        )
    if cfg.model_settings["cppdefs"].get("cdr_lite"):
        builder._settings_run_time["param"]["nt_cdr_oae"] = 1
    run, compiled = split_model_settings(cfg)
    with (
        patch(f"{executor}.render_roms_settings") as render,
        patch(f"{executor}.write_roms_namelist"),
    ):
        render.return_value = {"location": str(tmp_path), "filter": {"files": ["a"]}}
        builder.configure_build(compile_time_settings=compiled, run_time_settings=run)
    return builder._settings_run_time | {
        "cppdefs": builder._settings_compile_time["cppdefs"]
    }


def test_a_missing_cdr_output_section_is_named() -> None:
    """The make turns its output on, and it needs the other values."""
    bp = _with_forcing()
    settings = {k: v for k, v in bp.model_settings.items() if k != "cdr_output"}

    (problem,) = blueprint_problems(bp.model_copy(update={"model_settings": settings}))

    assert problem.startswith("The make turns the cdr_output stream on")


def test_marbl_switched_on_where_none_is_built_is_named_first() -> None:
    """The switch also turns on the CDR output, whose files do not divide here."""
    with pytest.raises(ValueError, match="cppdefs.marbl is on"):
        _resolve(
            "roms-marbl-0.18-default",
            bgc_mode="none",
            forcing_inputs=_PHYSICS_ONLY_FORCING,
            compile_time_overrides={"cppdefs": {"marbl": True}},
            cdr={"mode": "simple", "cdr_forcing": _cdr_lite_forcing(_release())},
            run_time_overrides={
                "ocean_vars": _HALF_YEAR,
                "cdr_output": {"output_period": _DAY, "nrpf": 31},
            },
        )


def _cdr_case(bgc_mode: str, mode: str) -> ForgeBlueprint:
    over: dict[str, Any] = {"bgc_mode": bgc_mode}
    if bgc_mode != "marbl":
        over["forcing_inputs"] = _PHYSICS_ONLY_FORCING
    if mode == "upscaled":
        over["cdr"] = {"mode": "upscaled"}
        over["run_time_overrides"] = {"param": {"nt_cdr_oae": 1}}
    elif mode != "none":
        release = _cdr_lite_release if bgc_mode == "cdr_lite" else _release
        over["cdr"] = {"mode": "simple", "cdr_forcing": _cdr_lite_forcing(release())}
    cfg = _resolve("roms-marbl-0.18-default", **over)
    if mode == "yaml":
        cdr = cfg.cdr.model_copy(update={"mode": "yaml"})
        cfg = cfg.model_copy(update={"cdr": cdr})
    elif mode == "netcdf":
        spec = {
            "mode": "netcdf",
            "cdr_forcing_file": {"location": "cdr.nc", "content_hash": "0" * 64},
        }
        cfg = cfg.model_copy(update={"cdr": CdrSpec.model_validate(spec)})
    return cfg


@pytest.mark.parametrize(
    ("parent", "extracts"),
    [(False, False), (True, False), (True, True)],
    ids=["alone", "parent-extract-off", "parent"],
)
@pytest.mark.parametrize(
    ("bgc_mode", "mode"),
    [
        ("marbl", "none"),
        ("marbl", "simple"),
        ("marbl", "yaml"),
        ("marbl", "netcdf"),
        ("cdr_lite", "simple"),
        ("cdr_lite", "yaml"),
        ("cdr_lite", "netcdf"),
        ("cdr_lite", "upscaled"),
        ("none", "none"),
        ("none", "simple"),
        ("none", "yaml"),
        ("none", "netcdf"),
    ],
)
def test_settings_as_made_are_what_configure_build_leaves(
    tmp_path: Path, bgc_mode: str, mode: str, parent: bool, extracts: bool
) -> None:
    """The switches, periods and counts of every output stream."""
    cfg = _cdr_case(bgc_mode, mode)
    if parent:
        cfg = _parent(cfg, 1800.0)
        extract = cfg.model_settings["extract_data"]
        extract.update(do_extract=extracts, nrpf=24)
        assert extract["extract_period"] != 1800.0
    # hand edits the make puts right
    cfg.model_settings["cppdefs"]["cdr_forcing"] = False
    cfg.model_settings["cdr_output"]["do_cdr_output"] = False
    tier = run_time_settings_for_ref(cfg.code.roms.branch or cfg.code.roms.commit)

    made = settings_as_made(
        cfg.model_settings,
        cdr_mode=cfg.cdr.mode,
        settings_cls=tier,
        nest_period=cfg.domain.nest_period if cfg.domain.is_parent else None,
    )
    left = _configured(cfg, tmp_path)

    def streams(settings: dict[str, Any]) -> dict[str, Any]:
        groups = canonical_output_sections_for_precheck(dict(settings), tier)
        return {
            f"{check.section}.{key}": (groups.get(check.section) or {}).get(key)
            for check in _STREAM_CHECKS
            if check.section in groups
            for key in (*check.gate_fields, check.period_field, check.nrpf_field)
        }

    assert streams(made) == streams(left)
    assert bool(made["cppdefs"].get("cdr_forcing")) == bool(
        left["cppdefs"].get("cdr_forcing")
    )
