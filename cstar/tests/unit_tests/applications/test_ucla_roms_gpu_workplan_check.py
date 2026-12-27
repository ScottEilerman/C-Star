"""Refusing, before anything runs, a plan the GPU model cannot run."""

import typing as t
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import numpy as np
import pytest
import typer
import xarray as xr
import yaml
from typer.testing import CliRunner

from cstar.applications.core import (
    EmittedRun,
    GeneratedForcing,
    StepFindings,
    get_application,
)
from cstar.applications.forge.blueprint import ForgeBlueprint, NestedChild
from cstar.applications.ucla_roms_gpu.models import APP_NAME, UclaRomsGpuBlueprint
from cstar.applications.ucla_roms_gpu.workplan_check import (
    _STREAM_GROUPS,
    emitted_run_warnings,
    output_stream_problems,
)
from cstar.base.utils import deep_merge
from cstar.cli.blueprint.check import check
from cstar.cli.workplan.check import app as workplan_check
from cstar.roms.namelist import (
    RomsGpuNamelistV0_3_1,
    gpu_namelist_schema_for_ref,
)
from cstar.roms.precheck import _GPU_STOP_SWITCHES_V0_2_0, _STREAM_CHECKS
from cstar.tests.unit_tests.applications.forge.test_resolve_gpu import (
    _resolve as _gpu_forge,
)
from cstar.tests.unit_tests.applications.test_planned_run import (
    DAY,
    T0,
    TILING,
    Plan,
    Settings,
    extraction,
    gpu_blueprint,
    hand_planned,
    restarts,
)


@pytest.fixture
def plan(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Plan:
    return hand_planned(tmp_path, monkeypatch)


def _tracers(oae: int = 1, dor: int = 0, *, online: bool = True) -> Settings:
    """Settings with CDR-LiTE tracers; `online` needs no sensitivity files."""
    return {
        "param_settings": {"nt_cdr_oae": oae, "nt_cdr_dor": dor},
        "cdr_lite_settings": {"cdr_online_carbonate_sensitivity": online},
    }


def _large_record() -> Settings:
    """A `_cdrtrc` record of 100 DOR integrals, 100 sources, and 100 gas exchange
    fields: 300 variables, 200 without the sources.
    """
    return {
        **_tracers(0, 100),
        "cdr_frc_settings": {"cdr_source": True, "cdr_forcing_type": "3d"},
        "cdr_lite_output_settings": {
            "do_cdr_lite_output": True,
            "wrt_vertical_integrals": True,
            "wrt_sources": True,
            "wrt_gas_exchange": True,
        },
    }


def _override(group: str, **values: t.Any) -> dict[str, t.Any]:
    return {"namelist_overrides": {group: values}}


def _found(plan: Plan, step: str) -> StepFindings:
    """What the check finds in `step`; empty findings when it reports nothing."""
    findings = get_application(APP_NAME).workplan_findings(plan.build())
    found = {f.step: f for f in findings}
    return found.get(step, StepFindings(step))


def test_oversized_record_is_refused(plan: Plan) -> None:
    """A deferred step whose output record exceeds 256 variables is refused."""
    plan.step("lite", T0, T0 + DAY, _large_record())

    (problem,) = _found(plan, "lite").problems

    assert "at most 256 variables" in problem
    assert "_cdrtrc: 300 variables" in problem


def test_record_fixed_by_the_step_overrides_passes(plan: Plan) -> None:
    """A step that overrides the producer's oversized record is not refused."""
    change = _override("cdr_lite_output_settings", wrt_sources=False)
    plan.step("lite", T0, T0 + DAY, _large_record(), overrides=change)

    assert _found(plan, "lite") == StepFindings("lite")


def _marbl(tracers: int = 32, *, on: bool = True) -> Settings:
    """MARBL switched on or off, with its tracer count."""
    return {
        "param_settings": {"nt_bgc": tracers},
        "marbl_biogeochemistry_settings": {"use_marbl": on},
    }


@pytest.mark.parametrize(
    ("oae", "dor", "marbl", "over"),
    [
        (64, 0, False, None),
        (0, 128, False, None),
        (48, 0, True, None),
        (64, 1, False, "129: 128 CDR_LITE OAE tracers (2 x nt_cdr_oae) + 1 CDR_LITE"),
        (50, 0, True, "132: 32 MARBL tracers (nt_bgc) + 100 CDR_LITE OAE tracers"),
    ],
)
def test_tracer_count_is_limited_to_128(
    plan: Plan, oae: int, dor: int, marbl: bool, over: str | None
) -> None:
    """A deferred step may have 128 tracers besides temperature and salinity."""
    settings = deep_merge(_tracers(oae, dor), _marbl(32 if marbl else 0, on=marbl))
    plan.step("lite", T0, T0 + DAY, settings)

    found = _found(plan, "lite")

    if over is None:
        assert found == StepFindings("lite")
    else:
        (problem,) = found.problems
        assert "at most 128 passive tracers" in problem
        assert f"This run has {over}" in problem


def test_tracer_count_is_that_of_the_step_overrides(plan: Plan) -> None:
    """A step that turns off its producer's MARBL has only the CDR-LiTE tracers."""
    settings = deep_merge(_tracers(50), _marbl())
    change = {"namelist_overrides": _marbl(0, on=False)}
    plan.step("lite", T0, T0 + DAY, settings, overrides=change)

    assert _found(plan, "lite") == StepFindings("lite")


@pytest.mark.parametrize(("known", "refused"), [(96, False), (97, True)])
def test_uncounted_tracers_are_said_to_be_unchecked(
    plan: Plan, known: int, refused: bool
) -> None:
    """Tracers yet to be counted pass with a warning, unless the others are too many."""
    settings = deep_merge(_marbl(), {"param_settings": {"nt_passive": known}})
    settings |= {"cdr_lite_settings": {"cdr_online_carbonate_sensitivity": True}}
    plan.step("lite", T0, T0 + DAY, settings, uncounted="the tracers are in a file")

    found = _found(plan, "lite")

    assert ["This run has 129: " in p for p in found.problems] == [True] * refused
    (warning,) = found.warnings
    assert ("number of its passive tracers" in warning) is not refused
    assert "size of its output records (the tracers are in a file)" in warning


def _export(**values: t.Any) -> Settings:
    """Daily boundary export files that divide a daily restart."""
    return {
        **restarts(),
        "upscale_settings": {
            "do_upscale": True,
            "output_period_upscale": 86400.0,
            "nrpf_upscale": 1,
            **values,
        },
    }


@pytest.mark.parametrize(
    ("settings", "expected"),
    [
        # 516 variables in one file: 129 on each of four sides
        (_tracers(64), None),
        ({**_tracers(), **_export(nrpf_upscale=2)}, "nrpf_upscale (2)"),
        (
            deep_merge(_tracers(0), _marbl(0, on=False)),
            "do_upscale = .true. needs MARBL tracers",
        ),
        (
            {
                **_tracers(),
                "tracer_advection_settings": {"passive_horizontal": "hsimt"},
            },
            "do not work with upscale_settings.do_upscale",
        ),
        (
            {
                **_marbl(),
                "tracer_advection_settings": {"passive_posdef_limit": True},
            },
            "do not work with upscale_settings.do_upscale",
        ),
    ],
    ids=["64-pairs", "rollover", "no-tracers", "advection", "limiter"],
)
def test_boundary_export(plan: Plan, settings: Settings, expected: str | None) -> None:
    """The boundary export is refused for what stops it, not for its size."""
    plan.step("lite", T0, T0 + DAY, {**_export(), **settings})

    found = _found(plan, "lite")

    assert found.warnings == ()
    if expected is None:
        assert found.problems == ()
    else:
        (problem,) = found.problems
        assert expected in problem


def test_boundary_export_of_uncounted_tracers_passes(plan: Plan) -> None:
    """A run whose tracers cannot be counted has some to export."""
    settings = {**deep_merge(_tracers(0), _marbl(0, on=False)), **_export()}
    plan.step("lite", T0, T0 + DAY, settings, uncounted="the tracers are in a file")

    assert _found(plan, "lite").problems == ()


def test_advection_that_cdr_lite_tracers_cannot_use_is_refused(plan: Plan) -> None:
    """The limiter stops a run with CDR-LiTE tracers, counted or not."""
    settings = {
        **_tracers(0),
        "tracer_advection_settings": {"passive_posdef_limit": True},
    }
    plan.step("lite", T0, T0 + DAY, settings, uncounted="the tracers are in a file")

    (problem,) = _found(plan, "lite").problems

    assert "need non-negative tracers" in problem


def _nested(plan: Plan, per_file: int) -> Plan:
    """A child of 31 days inside a 32-day parent, with 7 more forcing files."""
    others = (
        *[GeneratedForcing("surface", False)] * 5,
        GeneratedForcing("tidal", False),
        GeneratedForcing("river", False),
    )
    plan.step("parent", T0, T0 + 32 * DAY, extraction(per_file))
    config = {"nest-from": {"step": "parent"}}
    return plan.step("child", T0, T0 + 31 * DAY, directives=config, forcing=others)


def test_too_many_forcing_files_are_refused(plan: Plan) -> None:
    """A step whose window needs more than 64 forcing files is refused."""
    # 31 days at 12 hours a file is 62, plus the one holding the first record
    # after the end: 63 boundary files, and 7 others
    (problem,) = _found(_nested(plan, 24), "child").problems

    assert "at most 64 forcing files" in problem
    assert "needs 70: " in problem
    assert "63 boundary" in problem


def test_bigger_parent_files_keep_under_the_limit(plan: Plan) -> None:
    """The same child passes when the parent puts more records in each file."""
    # 720 half-hours a file is 15 days: 3 boundary files, and 7 others
    assert _found(_nested(plan, 720), "child") == StepFindings("child")


def test_files_that_may_not_be_read_only_warn(plan: Plan, tmp_path: Path) -> None:
    """65 listed files that are not here warn: the run may read any or none."""
    data = [{"location": str(tmp_path / f"{i}.nc")} for i in range(65)]
    overrides = {"forcing": {"surface": {"data": data}}}
    plan.step("child", T0, T0 + DAY, overrides=overrides)

    found = _found(plan, "child")

    assert found.problems == ()
    (warning,) = found.warnings
    assert "may need up to 65 forcing files" in warning


@pytest.mark.parametrize(
    ("group", "gate", "key"),
    [
        ("cdr_output_settings", "do_cdr_output", "cdr_monthly_averages"),
        (
            "cdr_gas_exch_output_settings",
            "do_cdr_gas_exch_output",
            "cdr_gas_monthly_averages",
        ),
        (
            "cdr_lite_output_settings",
            "do_cdr_lite_output",
            "cdr_lite_monthly_averages",
        ),
        ("basic_output_settings", "wrt_file_rst", "monthly_restarts"),
    ],
)
@pytest.mark.parametrize("monthly", [True, False], ids=["on", "off"])
def test_monthly_switches(
    plan: Plan, group: str, gate: str, key: str, monthly: bool
) -> None:
    """A monthly switch set by the step's overrides is refused, its `do_*` gate
    coming from the producer's settings; off, it passes.
    """
    change = _override(group, **{key: monthly})
    plan.step("step", T0, T0 + DAY, {group: {gate: True}}, overrides=change)

    problems = _found(plan, "step").problems

    assert len(problems) == int(monthly)
    assert all(f"&{group} {key}" in problem for problem in problems)


def _lite(
    plan: Plan,
    sources: str | None,
    *,
    online: bool = False,
    writes: bool = True,
    end: int = 4,
) -> Plan:
    """A CDR-LiTE step over days 0 to `end`, and three sources of daily
    sensitivities: days 0-2, 2-4, and 7-9.
    """
    gas = {
        "do_cdr_gas_exch_output": writes,
        "output_period_cdr_gas": 86400,
        "nrpf_cdr_gas": 1,
    }
    for name, first in (("source-1", 0), ("source-2", 2), ("source-3", 7)):
        plan.step(
            name,
            T0 + first * DAY,
            T0 + (first + 2) * DAY,
            {"cdr_gas_exch_output_settings": gas},
        )
    directives = {"carbonate-sensitivity-from": {"step": sources}} if sources else None
    return plan.step(
        "lite",
        T0,
        T0 + end * DAY,
        _tracers(online=online),
        directives=directives,
    )


def test_covering_sensitivities_pass(plan: Plan) -> None:
    """Sources listed in time order that span the run are accepted."""
    assert _found(_lite(plan, "source-1;source-2"), "lite") == StepFindings("lite")


def test_source_inside_an_earlier_one_adds_nothing(plan: Plan) -> None:
    """A source whose records all lie within the one listed before it is skipped,
    as the model skips them, and the run stays covered.
    """
    _lite(plan, "source-1;source-2;source-1")

    assert _found(plan, "lite") == StepFindings("lite")


def test_coarse_source_after_a_fine_one_is_no_gap(plan: Plan) -> None:
    """A source of one long period keeps its own spacing, though the model skips the
    record it shares with the hourly source before it.
    """
    for name, first, period in (("fine", 0, 3600), ("coarse", 2, 2 * 86400)):
        gas = {"do_cdr_gas_exch_output": True, "output_period_cdr_gas": period}
        plan.step(
            name,
            T0 + first * DAY,
            T0 + (first + 2) * DAY,
            {"cdr_gas_exch_output_settings": {**gas, "nrpf_cdr_gas": 100}},
        )
    config = {"carbonate-sensitivity-from": {"step": "fine;coarse"}}
    plan.step("lite", T0, T0 + 4 * DAY, _tracers(online=False), directives=config)

    assert _found(plan, "lite") == StepFindings("lite")


@pytest.mark.parametrize("missing", [None, 2], ids=["complete", "one-lost"])
def test_listed_files_of_one_record_each(
    plan: Plan, tmp_path: Path, missing: int | None
) -> None:
    """Hourly files of one record cover the run; without three of them they leave a
    gap, which the model runs across.
    """
    data = []
    for hour in range(25):
        if missing is not None and missing <= hour < missing + 3:
            continue
        path = tmp_path / f"{hour:02d}.nc"
        times = ("ddic_dco2_time", [hour / 24])
        attrs = {"model_reference_date": "2012-01-01"}
        xr.Dataset({"ddic_dco2_time": times}, attrs=attrs).to_netcdf(path)
        data.append({"location": str(path)})
    overrides = {"forcing": {"carbonate_sensitivity": {"data": data}}}
    plan.step("lite", T0, T0 + DAY, _tracers(online=False), overrides=overrides)

    found = _found(plan, "lite")

    assert found.problems == ()
    assert ["no record between" in w for w in found.warnings] == [True] * bool(missing)


@pytest.mark.parametrize("directive", [False, True], ids=["listed", "directive"])
def test_uneven_records_inside_one_file(
    plan: Plan, tmp_path: Path, directive: bool
) -> None:
    """Hourly, then 6-hourly records: a warning for a file the blueprint lists, and a
    refusal for one a directive gathers, as at launch.
    """
    path = tmp_path / "merged_cdrgas.20120101000000.nc"
    times = ("ddic_dco2_time", [*(h / 24 for h in range(13)), 0.75, 1.0])
    attrs = {"model_reference_date": "2012-01-01"}
    xr.Dataset({"ddic_dco2_time": times}, attrs=attrs).to_netcdf(path)
    given: dict[str, t.Any] = (
        {"directives": {"carbonate-sensitivity-from": {"path": str(path)}}}
        if directive
        else {
            "overrides": {
                "forcing": {
                    "carbonate_sensitivity": {"data": [{"location": str(path)}]}
                }
            }
        }
    )
    plan.step("lite", T0, T0 + DAY, _tracers(online=False), **given)

    found = _found(plan, "lite")

    (message,) = found.problems if directive else found.warnings
    assert "no record between 2012-01-01 12:00:00" in message
    assert "(and 1 more)" in message
    assert len(found.problems) == directive


def test_source_outside_the_window_may_come_first(plan: Plan) -> None:
    """A source the run needs nothing of is not given to it, so its place in the
    list does not matter.
    """
    _lite(plan, "source-3;source-1;source-2", end=3)

    assert _found(plan, "lite") == StepFindings("lite")


def test_climatology_of_sensitivities_covers_any_run(
    plan: Plan, tmp_path: Path
) -> None:
    """Records that repeat every year span a run at any date."""
    path = tmp_path / "climatology.nc"
    times = ("ddic_dco2_time", [15.0, 45.0], {"cycle_length": 365.25})
    attrs = {"model_reference_date": "2000-01-01"}
    xr.Dataset({"ddic_dco2_time": times}, attrs=attrs).to_netcdf(path)
    data = [{"location": str(path)}]
    overrides = {"forcing": {"carbonate_sensitivity": {"data": data}}}
    plan.step("lite", T0, T0 + DAY, _tracers(online=False), overrides=overrides)

    assert _found(plan, "lite") == StepFindings("lite")


def test_online_sensitivities_need_no_source(plan: Plan) -> None:
    """A run that computes its sensitivities needs none."""
    assert _found(_lite(plan, None, online=True), "lite") == StepFindings("lite")


@pytest.mark.parametrize(
    ("sources", "end", "expected"),
    [
        ("source-1", 4, "the last record is at 2012-01-03"),
        ("source-2", 4, "the first record is at 2012-01-03"),
        ("source-2;source-1", 4, "list them in time order"),
        ("source-1;source-2;source-3", 9, "no record between 2012-01-05"),
        (None, 4, "it is given none"),
    ],
    ids=["ends-early", "starts-late", "out-of-order", "gap", "no-source"],
)
def test_uncovered_run_is_refused(
    plan: Plan, sources: str | None, end: int, expected: str
) -> None:
    """A CDR-LiTE run whose sensitivities do not span it is refused."""
    (problem,) = _found(_lite(plan, sources, end=end), "lite").problems

    assert expected in problem


def test_source_that_writes_no_sensitivities_is_refused(plan: Plan) -> None:
    """A named source without gas-exchange output is refused by name."""
    (problem,) = _found(_lite(plan, "source-1", writes=False), "lite").problems

    assert "'source-1', which writes none" in problem


@pytest.mark.parametrize(
    ("history", "passive", "tracers", "warned"),
    [
        (True, True, (1, 1), True),
        (True, False, (1, 1), False),
        (False, True, (1, 1), False),
        (True, True, (0, 0), False),
    ],
    ids=["all-3d", "passive-off", "history-off", "no-tracers"],
)
def test_passive_tracers_in_history_warn(
    plan: Plan,
    history: bool,
    passive: bool,
    tracers: tuple[int, int],
    warned: bool,
) -> None:
    """CDR-LiTE tracers left in the 3-D history output warn, and only warn."""
    settings = {
        **_tracers(*tracers),
        "basic_output_settings": {"wrt_file_his": history},
        "ts_output_settings": {"wrt_passive": passive},
    }
    plan.step("lite", T0, T0 + DAY, settings)

    found = _found(plan, "lite")

    assert found.problems == ()
    assert [("all 3 CDR-LiTE tracers" in w) for w in found.warnings] == (
        [True] if warned else []
    )


def test_unknown_facts_give_one_warning(plan: Plan, tmp_path: Path) -> None:
    """Every check that cannot be made is named, with its reason, in one warning."""
    # this source writes sensitivities, so the step's start is what is missing
    gas = {"do_cdr_gas_exch_output": True, "output_period_cdr_gas": 3600}
    settings = {**restarts(), "cdr_gas_exch_output_settings": gas}
    plan.step("source-1", T0, T0 + DAY, settings)
    plan.step(
        "lite",
        T0,
        T0 + DAY,
        _tracers(online=False),
        directives={
            "carbonate-sensitivity-from": {"step": "source-1"},
            "continue-from": {"path": str(tmp_path / "absent")},
        },
        uncounted="the tracers are in a file",
    )
    found = _found(plan, "lite")

    assert found.problems == ()
    (warning,) = found.warnings
    assert "size of its output records (the tracers are in a file)" in warning
    assert "number of forcing files; the period of its" in warning
    assert warning.count("not on this machine") == 1


def test_uncounted_tracers_still_need_sensitivities(plan: Plan) -> None:
    """A run whose tracers cannot be counted has some, so it needs sensitivities."""
    settings = _tracers(0, online=False)
    plan.step("lite", T0, T0 + DAY, settings, uncounted="the tracers are in a file")

    (problem,) = _found(plan, "lite").problems

    assert "it is given none" in problem


@pytest.mark.parametrize(
    "unknown",
    [{"uncounted": "the tracers are in a file"}, {"tiling": None}],
    ids=["tracers", "tiling"],
)
def test_unknown_record_size_does_not_hide_a_monthly_switch(
    plan: Plan, unknown: dict[str, t.Any]
) -> None:
    """A monthly switch is refused though the record size cannot be told."""
    settings = {
        **_tracers(),
        "basic_output_settings": {"wrt_file_rst": True, "monthly_restarts": True},
    }
    plan.step("lite", T0, T0 + DAY, settings, **unknown)

    found = _found(plan, "lite")

    assert ["monthly_restarts" in problem for problem in found.problems] == [True]
    assert ["size of its output records" in w for w in found.warnings] == [True]


@pytest.mark.parametrize(
    "overrides",
    [
        {"tiling": {"n_procs_x": "a"}},
        {"tiling": "off"},
        {"forcing": "off"},
        {"forcing": {"boundary": {"data": [{"path": "bry.nc"}]}}},
    ],
    ids=["tiling-value", "tiling", "forcing", "no-location"],
)
def test_malformed_override_is_a_warning(
    plan: Plan, overrides: dict[str, t.Any]
) -> None:
    """An override that is no blueprint value is named, not a crash."""
    plan.step("lite", T0, T0 + DAY, _tracers(), overrides=overrides)

    found = _found(plan, "lite")

    assert found.problems == ()
    assert ["Not checked" in warning for warning in found.warnings] == [True]


def test_step_that_sets_both_counts_is_checked(plan: Plan) -> None:
    """Overriding both CDR tracer counts lifts the producer's unknown."""
    change = _override("param_settings", nt_cdr_oae=1, nt_cdr_dor=0)
    plan.step(
        "lite",
        T0,
        T0 + DAY,
        _tracers(),
        overrides=change,
        uncounted="the tracers are in a file",
    )

    assert _found(plan, "lite") == StepFindings("lite")


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({}, None),
        (_large_record(), "300 variables"),
        ({"param_settings": {"nt_cdr_oae": 64}}, None),
        ({"param_settings": {"nt_cdr_oae": 65}}, "This run has 130: "),
        (_tracers(64) | _export(), None),
        (_tracers() | _export(nrpf_upscale=2), "nrpf_upscale (2)"),
        (
            _tracers()
            | _export()
            | {"tracer_advection_settings": {"passive_horizontal": "hsimt"}},
            "do not work with upscale_settings.do_upscale",
        ),
    ],
    ids=[
        *("legal", "record-size", "128-tracers", "130-tracers"),
        *("export", "export-rollover", "export-advection"),
    ],
)
def test_blueprint_problems_of_a_local_namelist(
    tmp_path: Path, overrides: dict[str, t.Any], expected: str | None
) -> None:
    """A blueprint's own namelist, overrides applied, is checked without running."""
    blueprint = UclaRomsGpuBlueprint.model_validate(
        gpu_blueprint(tmp_path, **overrides)
    )
    app = get_application(APP_NAME)

    problems = app.blueprint_problems(blueprint)

    if expected is None:
        assert (problems, app.blueprint_warnings(blueprint)) == ([], [])
    else:
        assert len(problems) == 1
        assert expected in problems[0]


def test_switch_in_the_namelist_file_is_a_problem(tmp_path: Path) -> None:
    """A monthly switch in the namelist file, which no override shows, is refused."""
    blueprint = UclaRomsGpuBlueprint.model_validate(gpu_blueprint(tmp_path))
    nml = tmp_path / "toy.nml"
    text = nml.read_text()
    nml.write_text(
        text.replace("monthly_restarts = .false.", "monthly_restarts = .true.")
    )

    (problem,) = get_application(APP_NAME).blueprint_problems(blueprint)

    assert "monthly_restarts" in problem


def test_blueprint_warns_of_passive_tracers(tmp_path: Path) -> None:
    """A legal namelist keeping CDR-LiTE tracers in its history output warns."""
    data = gpu_blueprint(
        tmp_path,
        param_settings={"nt_cdr_oae": 1},
        basic_output_settings={"wrt_file_his": True},
    )
    blueprint = UclaRomsGpuBlueprint.model_validate(data)
    app = get_application(APP_NAME)

    assert app.blueprint_problems(blueprint) == []
    (warning,) = app.blueprint_warnings(blueprint)
    assert "wrt_passive" in warning


def test_the_uncounted_limits_of_the_old_release_are_said_to_be_unchecked(
    tmp_path: Path,
) -> None:
    """v0.1.3-beta has the tracer and record limits, and C-Star cannot count for it."""
    data = gpu_blueprint(tmp_path)
    data["code"]["roms"]["commit"] = "v0.1.3-beta"
    fixtures = Path(__file__).parents[1] / "roms/fixtures"
    old = (fixtures / "example_namelist_v0_11_0.nml").read_text()
    (tmp_path / "toy.nml").write_text(old)
    blueprint = UclaRomsGpuBlueprint.model_validate(data)

    warnings = get_application(APP_NAME).blueprint_warnings(blueprint)

    assert any(
        "the number of its passive tracers; the size of its output records" in warning
        and "v0.1.3-beta" in warning
        for warning in warnings
    )


def test_mpdata_over_the_limit_is_one_problem(plan: Plan) -> None:
    """The start-up guard and the tracer count name one limit once."""
    scheme = {"tracer_advection_settings": {"passive_horizontal": "mpdata"}}
    plan.step("lite", T0, T0 + DAY, {"param_settings": {"nt_passive": 129}} | scheme)

    (problem,) = _found(plan, "lite").problems

    assert "This run has 129: " in problem


def test_mpdata_over_the_limit_is_one_problem_of_a_blueprint(tmp_path: Path) -> None:
    """The same for a blueprint's own namelist."""
    data = gpu_blueprint(tmp_path)
    nml = RomsGpuNamelistV0_3_1.read(tmp_path / "toy.nml")
    nml.tracer_advection_settings.passive_horizontal = "mpdata"
    nml.param_settings.nt_passive = 129
    nml.write(tmp_path / "toy.nml")
    blueprint = UclaRomsGpuBlueprint.model_validate(data)

    (problem,) = get_application(APP_NAME).blueprint_problems(blueprint)

    assert "passive tracers" in problem


def test_blueprint_with_remote_namelist_warns(tmp_path: Path) -> None:
    """A namelist that cannot be read here is a warning, not a problem."""
    data = gpu_blueprint(tmp_path)
    data["code"]["run_time"]["location"] = "https://example.com/repo.git"
    blueprint = UclaRomsGpuBlueprint.model_validate(data)
    app = get_application(APP_NAME)

    assert app.blueprint_problems(blueprint) == []
    (warning,) = app.blueprint_warnings(blueprint)
    assert (
        "the features it switches on; the number of its passive tracers; the size of "
        "its output records" in warning
    )


def test_blueprint_check_applies_the_file_limit(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """`cstar blueprint check` counts a blueprint's forcing over its own dates."""
    data = gpu_blueprint(tmp_path)
    files = [tmp_path / f"{i}.nc" for i in range(65)]
    for i, path in enumerate(files):
        values = {"bry_time": ("bry_time", [i / 64]), "u_west": ("bry_time", [0.0])}
        xr.Dataset(values, attrs={"model_reference_date": "2012-01-01"}).to_netcdf(path)
    data["forcing"]["boundary"] = {"data": [{"location": str(f)} for f in files]}
    data["runtime_params"] = {"start_date": T0, "end_date": T0 + DAY}
    blueprint = tmp_path / "toy.yaml"
    blueprint.write_text(yaml.safe_dump(data))

    with pytest.raises(typer.Exit):
        check(str(blueprint))

    assert "at most 64 forcing files" in capsys.readouterr().err


def test_blueprint_check_prints_what_it_could_not_check(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A blueprint whose sensitivities are elsewhere passes with a warning."""
    lite = _tracers(online=False)
    data = gpu_blueprint(tmp_path, **lite)
    away = {"data": [{"location": str(tmp_path / "away.nc")}]}
    data["forcing"]["carbonate_sensitivity"] = away
    blueprint = tmp_path / "toy.yaml"
    blueprint.write_text(yaml.safe_dump(data))

    check(str(blueprint))

    assert "away.nc is not on this machine" in capsys.readouterr().err


def _emitted(
    settings: Settings | None = None,
    end: datetime = T0 + DAY,
    forcing: tuple[GeneratedForcing, ...] = (),
    uncounted: str = "",
) -> EmittedRun:
    start = datetime(2010, 1, 1)
    return EmittedRun(
        blueprint={
            "runtime_params": {"start_date": start, "end_date": end},
            "tiling": TILING,
        },
        settings=settings or {},
        namelist_schema=gpu_namelist_schema_for_ref("0.3.1"),
        forcing=forcing,
        uncounted_tracers=uncounted,
    )


@pytest.mark.parametrize(
    ("emitted", "expected"),
    [
        (_emitted(_large_record()), "300 variables"),
        (_emitted(_tracers(64)), None),
        (_emitted(_tracers(65)), "This run has 130: "),
        (
            _emitted(_large_record(), uncounted="in a file"),
            "number of its passive tracers; the size of its output records (in a file)",
        ),
        # monthly files: January 2010 to May 2015 is 5 * 12 + 4 = 64
        (
            _emitted(
                end=datetime(2015, 5, 1),
                forcing=(GeneratedForcing("boundary", True),),
            ),
            None,
        ),
        # to June 2015: 65
        (
            _emitted(
                end=datetime(2015, 5, 1) + timedelta(days=31),
                forcing=(GeneratedForcing("boundary", True),),
            ),
            "at least 65 forcing files",
        ),
        (
            _emitted(end=datetime(2010, 1, 2, tzinfo=UTC)),
            "the number of forcing files (the date 2010-01-02 00:00:00+00:00 names",
        ),
    ],
    ids=[
        *("record-size", "128-tracers", "130-tracers", "tracers-unknown"),
        *("64-files", "65-files", "zoned-date"),
    ],
)
def test_emitted_run_warnings(emitted: EmittedRun, expected: str | None) -> None:
    """A producer is warned of the limits its blueprint would break as it stands."""
    warnings = emitted_run_warnings(emitted)

    if expected is None:
        assert warnings == []
    else:
        (warning,) = warnings
        assert expected in warning


def _large_tiles(balance: str = "wet") -> Settings:
    """A daily restart of 120 x 46 cells, with 5,000 levels and 120 tracers: in two
    tiles by x, 60 columns a tile fit and 71 do not.
    """
    size = {"llm": 120, "mmm": 46, "nz": 5000, "nt_passive": 120}
    return {
        **restarts(),
        "param_settings": size,
        "tile_settings": {"tile_balance": balance},
    }


_TWO_TILES = TILING | {"n_procs_y": 1}


def _half_land(path: Path) -> str:
    """Write a grid file whose western half is land, which the model gives a tile of 87
    columns.
    """
    mask = np.ones((48, 122))
    mask[:, :61] = 0.0
    xr.Dataset({"mask_rho": (("eta_rho", "xi_rho"), mask)}).to_netcdf(path)
    return str(path)


def test_restart_of_tiles_that_follow_an_absent_grid_is_unchecked(plan: Plan) -> None:
    """The grid file of a deferred step does not exist yet, which is said once."""
    plan.step("model", T0, T0 + DAY, _large_tiles(), tiling=_TWO_TILES)

    found = _found(plan, "model")

    assert found.problems == ()
    assert found.warnings == (
        "Not checked against the GPU model's limits: the size of its restart (its "
        "tiles follow the land mask of a grid file that is yet to be made).",
    )


@pytest.mark.parametrize(
    ("tiles", "refused"),
    [
        ({"tile_balance": "uniform"}, False),
        ({"tile_balance": "explicit", "tile_xcut": [60]}, False),
        ({"tile_balance": "explicit", "tile_xcut": [71]}, True),
    ],
    ids=["uniform", "explicit", "explicit-too-large"],
)
def test_restart_of_tiles_a_deferred_step_sets_is_checked(
    plan: Plan, tiles: dict[str, t.Any], refused: bool
) -> None:
    """Cuts that follow no land mask need only the size of the grid."""
    change = _override("tile_settings", **tiles)
    settings = _large_tiles()
    plan.step("model", T0, T0 + DAY, settings, overrides=change, tiling=_TWO_TILES)

    found = _found(plan, "model")

    assert found.warnings == ()
    assert ["cells 1 to 71 along x" in p for p in found.problems] == [True] * refused


def test_restart_is_checked_on_the_grid_a_deferred_step_names(
    plan: Plan, tmp_path: Path
) -> None:
    """A step may override its producer's grid with a file that is here."""
    change = {"grid": {"data": [{"location": _half_land(tmp_path / "grid.nc")}]}}
    settings = _large_tiles()
    plan.step("model", T0, T0 + DAY, settings, overrides=change, tiling=_TWO_TILES)

    (problem,) = _found(plan, "model").problems

    assert "cells 1 to 87 along x" in problem


@pytest.mark.parametrize(
    ("change", "end"),
    [
        ({"basic_output_settings": {"wrt_file_rst": False}}, T0 + DAY),
        ({}, T0 + DAY / 2),
    ],
    ids=["no-restarts", "shorter-than-the-period"],
)
def test_a_deferred_step_without_a_restart_has_none_to_check(
    plan: Plan, change: Settings, end: datetime
) -> None:
    """A run that writes no restart is neither refused nor warned about."""
    settings = deep_merge(_large_tiles("uniform"), change)
    alone = TILING | {"n_procs_x": 1, "n_procs_y": 1}
    plan.step("model", T0, end, settings, tiling=alone)

    assert _found(plan, "model") == StepFindings("model")


@pytest.mark.parametrize(
    ("end", "ntimes", "refused"),
    [(T0 + DAY, 72, False), (T0 + DAY / 2, 144, True), (T0 + DAY / 2, 143, True)],
    ids=["half-a-day", "a-day", "a-step-before-the-day"],
)
def test_restart_of_a_deferred_step_that_sets_its_own_length(
    plan: Plan, end: datetime, ntimes: int, refused: bool
) -> None:
    """An overridden `ntimes`, in steps of ten minutes, replaces the dates."""
    alone = TILING | {"n_procs_x": 1, "n_procs_y": 1}
    change = _override("time_stepping", ntimes=ntimes)
    plan.step("model", T0, end, _large_tiles(), overrides=change, tiling=alone)

    found = _found(plan, "model")

    assert ["first restart" in p for p in found.problems] == [True] * refused
    assert not any("restart" in warning for warning in found.warnings)


@pytest.mark.parametrize("deferred", [True, False], ids=["deferred", "own"])
def test_restart_is_checked_on_the_grid_the_namelist_overrides_name(
    plan: Plan, tmp_path: Path, deferred: bool, capsys: pytest.CaptureFixture[str]
) -> None:
    """`grdname` wins over the blueprint's grid, as at launch."""
    grid: dict[str, t.Any] = {
        "grid_settings": {"grdname": _half_land(tmp_path / "grid.nc")}
    }
    if deferred:
        change = {"namelist_overrides": grid}
        settings = _large_tiles()
        plan.step("model", T0, T0 + DAY, settings, overrides=change, tiling=_TWO_TILES)
        (problem,) = _found(plan, "model").problems
    else:
        with pytest.raises(typer.Exit):
            check(str(_restart_blueprint(tmp_path, str(tmp_path / "away.nc"), **grid)))
        problem = capsys.readouterr().err

    assert "cells 1 to 87 along x" in problem


def test_restart_of_uncounted_tracers_is_unchecked(plan: Plan) -> None:
    """Named with what else needs the count."""
    settings = _large_tiles("uniform")
    settings["cdr_lite_settings"] = {"cdr_online_carbonate_sensitivity": True}
    more = "in a file"
    plan.step("model", T0, T0 + DAY, settings, uncounted=more, tiling=_TWO_TILES)

    found = _found(plan, "model")

    assert found.problems == ()
    assert "the size of its restart (in a file)" in found.warnings[0]


def test_restart_of_an_unknown_tiling_is_unchecked(plan: Plan) -> None:
    """Named with the output records, which need the tiling too."""
    plan.step("model", T0, T0 + DAY, _large_tiles(), tiling=None)

    (warning,) = _found(plan, "model").warnings

    assert (
        "the size of its output records; the size of its restart (the blueprint it "
        "will get does not fix the tiling)"
    ) in warning


@pytest.mark.parametrize(
    ("settings", "uncounted", "expected"),
    [
        (_large_tiles(), "", "the size of its restart (its tiles follow the land mask"),
        (
            _large_tiles(),
            "in a file",
            "size of its output records; the size of its restart (in a file)",
        ),
        (
            deep_merge(_large_tiles(), {"param_settings": {"llm": 200}}),
            "",
            "A step must override this to run the blueprint: The GPU model would stop",
        ),
    ],
    ids=["no-grid", "uncounted", "too-large-for-any-cuts"],
)
def test_emitted_run_warns_of_its_restart(
    settings: Settings, uncounted: str, expected: str
) -> None:
    """A producer is warned of a restart its run cannot write, or that is unknown."""
    end = datetime(2010, 1, 1) + DAY
    emitted = _emitted(settings, end=end, uncounted=uncounted)
    blueprint = {**emitted.blueprint, "tiling": _TWO_TILES}

    (warning,) = emitted_run_warnings(replace(emitted, blueprint=blueprint))

    assert expected in warning


def _restart_blueprint(
    folder: Path,
    grid: str,
    *,
    tiling: dict[str, t.Any] = _TWO_TILES,
    dates: tuple[datetime, datetime] = (T0, T0 + DAY),
    **overrides: t.Any,
) -> Path:
    """Write a GPU blueprint of the large tiles that runs on `grid`, for a day unless
    `dates` says otherwise.
    """
    data = gpu_blueprint(folder, **deep_merge(_large_tiles(), overrides))
    data["grid"] = {"data": [{"location": grid}]}
    data["tiling"] = tiling
    data["runtime_params"] = {"start_date": dates[0], "end_date": dates[1]}
    path = folder / "toy.yaml"
    path.write_text(yaml.safe_dump(data))
    return path


def _workplan(folder: Path, blueprint: Path, *others: dict[str, t.Any]) -> Path:
    """Write a workplan whose first step runs `blueprint`."""
    step = {"name": "model", "application": APP_NAME, "blueprint": str(blueprint)}
    path = folder / "workplan.yaml"
    text = {"name": "toy", "description": "toy", "steps": [step, *others]}
    path.write_text(yaml.safe_dump(text))
    return path


def test_blueprint_check_refuses_a_restart_too_large(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """`cstar blueprint check` reads the grid file and says what fits."""
    blueprint = _restart_blueprint(tmp_path, _half_land(tmp_path / "grid.nc"))

    with pytest.raises(typer.Exit):
        check(str(blueprint))

    printed = capsys.readouterr().err
    assert "2 x 1 tiles (cells 1 to 87 along x and 1 to 46 along y)" in printed
    assert "tile_xcut: [60]" in printed


def test_blueprint_check_passes_the_cuts_it_proposes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The layout in the message, pasted into the blueprint, is accepted."""
    cuts = {"tile_balance": "explicit", "tile_xcut": [60]}
    grid = _half_land(tmp_path / "grid.nc")

    check(str(_restart_blueprint(tmp_path, grid, tile_settings=cuts)))

    assert "restart" not in capsys.readouterr().err


def test_blueprint_check_prints_a_restart_it_could_not_check(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A grid file that is elsewhere is a warning."""
    away = str(tmp_path / "away.nc")

    check(str(_restart_blueprint(tmp_path, away)))

    printed = capsys.readouterr().err
    assert "Not checked against the GPU model's limits: the size of its restart" in (
        printed
    )
    assert "away.nc, which is not on this machine" in printed


def test_workplan_check_judges_the_restart_of_a_step(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """`cstar workplan check` refuses a step with its own blueprint, passes one whose
    cuts fit, and says when the grid file is not here.
    """
    grid = _half_land(tmp_path / "grid.nc")
    runs: dict[str, tuple[str, dict[str, t.Any]]] = {
        "refused": (grid, {}),
        "passed": (grid, {"tile_settings": {"tile_balance": "uniform"}}),
        "unchecked": (str(tmp_path / "away.nc"), {}),
    }
    found = {}
    for name, (location, overrides) in runs.items():
        caplog.clear()
        folder = tmp_path / name
        folder.mkdir()
        plan = _workplan(folder, _restart_blueprint(folder, location, **overrides))
        result = CliRunner().invoke(workplan_check, [str(plan)], color=False)
        found[name] = (result.exit_code, result.output, caplog.text)

    assert found["refused"][0] == 1
    assert "cells 1 to 87 along x" in found["refused"][1]
    assert found["passed"][0] == found["unchecked"][0] == 0
    assert "restart" not in found["passed"][2]
    assert "the size of its restart" in found["unchecked"][2]


_ONE_TILE = TILING | {"n_procs_x": 1, "n_procs_y": 1}


@pytest.mark.parametrize(("ntimes", "refused"), [(72, False), (144, True)])
def test_blueprint_check_takes_the_length_from_ntimes(
    tmp_path: Path, ntimes: int, refused: bool
) -> None:
    """In steps of ten minutes, half a day and a day; the dates say a day."""
    length: dict[str, t.Any] = {"time_stepping": {"ntimes": ntimes, "dt": 600.0}}
    path = _restart_blueprint(tmp_path, "/away.nc", tiling=_ONE_TILE, **length)

    if refused:
        with pytest.raises(typer.Exit):
            check(str(path))
    else:
        check(str(path))


@pytest.mark.parametrize(
    ("dates", "refused"),
    [
        # 36 hours by its blueprint, 12 from the restart
        ((T0, T0 + 1.5 * DAY), False),
        # 12 hours by its blueprint, two days from the restart
        ((T0 + 2.5 * DAY, T0 + 3 * DAY), True),
    ],
    ids=["shorter", "longer"],
)
def test_a_continued_run_is_judged_from_its_restart(
    tmp_path: Path, dates: tuple[datetime, datetime], refused: bool
) -> None:
    """A step that continues another starts at that one's last restart, after a day
    here, whatever start date its own blueprint has.
    """
    folders = [tmp_path / name for name in ("first", "second")]
    for folder in folders:
        folder.mkdir()
    even: dict[str, t.Any] = {"tile_settings": {"tile_balance": "uniform"}}
    first = _restart_blueprint(folders[0], "/away.nc", **even)
    second = _restart_blueprint(folders[1], "/away.nc", tiling=_ONE_TILE, dates=dates)
    later = {
        "name": "later",
        "application": APP_NAME,
        "blueprint": str(second),
        "depends_on": ["model"],
        "directives": {"continue-from": {"step": "model"}},
    }

    plan = _workplan(tmp_path, first, later)
    result = CliRunner().invoke(workplan_check, [str(plan)], color=False)

    assert result.exit_code == int(refused), result.output
    assert ("the largest of its 1 x 1 tiles" in result.output) is refused


def test_a_run_of_unknown_length_is_not_refused(tmp_path: Path, plan: Plan) -> None:
    """The restart it continues from is on another machine."""
    change = {"continue-from": {"path": str(tmp_path / "away")}}
    plan.step(
        "model", T0, T0 + DAY, _large_tiles(), directives=change, tiling=_ONE_TILE
    )

    found = _found(plan, "model")

    assert found.problems == ()
    (warning,) = found.warnings
    assert "its length is not known, and if it reaches a restart: The GPU" in warning


_TWO_DAY_FILES: dict[str, tuple[str, str, str]] = {
    # stream: (group, switch, the end of the period and record-count keys);
    # `workplan check` refused his, avg and upscale before it checked the rest
    "his": ("basic_output_settings", "wrt_file_his", "his"),
    "avg": ("basic_output_settings", "wrt_file_avg", "avg"),
    "bgc_his": ("bgc_settings", "wrt_bgc_his", "bgc_his"),
    "bgc_avg": ("bgc_settings", "wrt_bgc_avg", "bgc_avg"),
    "bgc_dia_his": ("bgc_settings", "wrt_bgc_dia_his", "bgc_dia_his"),
    "bgc_dia_avg": ("bgc_settings", "wrt_bgc_dia_avg", "bgc_dia_avg"),
    "cdr": ("cdr_output_settings", "do_cdr_output", "cdr"),
    "cdr_lite": ("cdr_lite_output_settings", "do_cdr_lite_output", "cdr_lite"),
    "cdr_gas": ("cdr_gas_exch_output_settings", "do_cdr_gas_exch_output", "cdr_gas"),
    "random": ("random_output_settings", "do_random", "random"),
    "upscale": ("upscale_settings", "do_upscale", "upscale"),
    "extract": ("extract_data_settings", "do_extract", "extract"),
    "sponge": ("sponge_tune_settings", "wrt_sponge", "sponge"),
}


def _two_day_files(stream: str, *, on: bool = True) -> Settings:
    """Daily restarts and a stream with two daily records a file, with what the
    model needs to have that stream at all.
    """
    group, switch, key = _TWO_DAY_FILES[stream]
    values = {switch: on, f"output_period_{key}": 86400.0, f"nrpf_{key}": 2}
    if stream == "sponge":
        values["apply_sponge_tune"] = True
    needs = _marbl() if group in ("bgc_settings", "cdr_output_settings") else _tracers()
    return deep_merge(deep_merge(needs, restarts()), {group: values})


@pytest.mark.parametrize("on", [True, False], ids=["on", "off"])
@pytest.mark.parametrize("stream", _TWO_DAY_FILES)
def test_output_stream(plan: Plan, stream: str, on: bool) -> None:
    group, _, key = _TWO_DAY_FILES[stream]
    plan.step("run", T0, T0 + DAY, _two_day_files(stream, on=on))

    problems = _found(plan, "run").problems

    if not on:
        assert problems == ()
    else:
        (problem,) = problems
        assert f"{group}.nrpf_{key} (2) * {group}.output_period_{key}" in problem
        assert "ucla-roms" not in problem
        assert "roms-marbl-gpu stops at start-up" in problem


def test_bgc_stream_without_marbl_passes(plan: Plan) -> None:
    settings = deep_merge(_two_day_files("bgc_his"), _marbl(0, on=False))
    plan.step("run", T0, T0 + DAY, settings)

    assert _found(plan, "run").problems == ()


@pytest.mark.parametrize(
    ("tuning", "words"),
    [(True, "roms-marbl-gpu stops at start-up"), (False, "C-Star's launch refuses")],
    ids=["model", "launch-only"],
)
def test_sponge_tune_output_is_named_by_who_stops(
    plan: Plan, tuning: bool, words: str
) -> None:
    """The model ignores ``wrt_sponge`` with ``apply_sponge_tune`` off; C-Star's
    launch does not.
    """
    gate = {"sponge_tune_settings": {"apply_sponge_tune": tuning}}
    plan.step("run", T0, T0 + DAY, deep_merge(_two_day_files("sponge"), gate))

    (problem,) = _found(plan, "run").problems

    assert "sponge_tune_settings.nrpf_sponge (2)" in problem
    assert words in problem
    assert "ucla-roms" not in problem
    assert ("wrt_sponge: false" in problem) != tuning


def test_every_stream_is_checked_or_refused() -> None:
    """A stream C-Star comes to know is checked here, or is one the model refuses."""
    schema = gpu_namelist_schema_for_ref("0.3.1")
    refused = {(s.group, s.key) for s in _GPU_STOP_SWITCHES_V0_2_0}

    missed = [
        (check.section, switch)
        for check in _STREAM_CHECKS
        if check.section in schema.model_fields and check.section not in _STREAM_GROUPS
        for switch in check.gate_fields
        if (check.section, switch) not in refused
    ]

    assert missed == []


def test_stream_of_a_feature_the_model_lacks_is_refused_once(plan: Plan) -> None:
    frc = {"wrt_frc": True, "output_period_frc": 86400.0, "nrpf_frc": 2}
    plan.step("run", T0, T0 + DAY, {**restarts(), "frc_output_settings": frc})

    (problem,) = _found(plan, "run").problems

    assert "forcing output is not available" in problem


def test_restart_period_of_the_step_overrides_counts(plan: Plan) -> None:
    """Two-day files do not divide the produced daily restart; the step's own
    period decides.
    """
    for name, days in (("three", 3), ("four", 4)):
        override = _override("basic_output_settings", output_period_rst=days * 86400)
        plan.step(name, T0, T0 + DAY, _two_day_files("random"), overrides=override)

    assert _found(plan, "three").problems
    assert _found(plan, "four").problems == ()


def test_first_of_two_streams_is_reported(plan: Plan) -> None:
    both = deep_merge(_two_day_files("random"), _two_day_files("cdr_lite"))
    plan.step("run", T0, T0 + DAY, both)

    (problem,) = _found(plan, "run").problems

    assert "nrpf_random" in problem
    assert "nrpf_cdr_lite" not in problem


@pytest.mark.parametrize(("records", "stops"), [(2, True), (1, False)])
def test_output_stream_of_a_blueprint(
    tmp_path: Path, records: int, stops: bool
) -> None:
    output = {"wrt_file_rst": True, "output_period_rst": 86400}
    random = {
        "do_random": True,
        "output_period_random": 86400,
        "nrpf_random": records,
    }
    blueprint = UclaRomsGpuBlueprint.model_validate(
        gpu_blueprint(
            tmp_path,
            basic_output_settings=output,
            random_output_settings=random,
        )
    )

    problems = get_application(APP_NAME).blueprint_problems(blueprint)

    assert [("nrpf_random (2)" in p) for p in problems] == ([True] if stops else [])


@pytest.mark.parametrize(
    ("stream", "stops"),
    [("his", True), ("avg", True), ("random", False)],
)
def test_release_that_does_not_check_the_streams(stream: str, stops: bool) -> None:
    """``v0.1.3-beta`` makes no such check: what was refused for it still is, in
    the words of C-Star's launch, and nothing more.
    """
    schema = gpu_namelist_schema_for_ref("v0.1.3-beta")

    problems = output_stream_problems(_two_day_files(stream), schema)

    assert bool(problems) == stops
    assert all(
        "C-Star's launch refuses" in p and "ucla-roms" not in p for p in problems
    )


def test_boundary_export_of_that_release_passes_as_before() -> None:
    """Its keys differ from the later ones."""
    upscale = {"do_upscale": True, "output_period_uscl": 86400.0, "nrpf_uscl": 7}
    settings = deep_merge(restarts(), {"upscale_settings": upscale})
    schema = gpu_namelist_schema_for_ref("v0.1.3-beta")

    assert output_stream_problems(settings, schema) == []


def _after_a_make(
    tmp_path: Path,
    blueprint: ForgeBlueprint,
    settings: dict[str, t.Any] | None = None,
) -> str:
    """What `cstar workplan check` says of a run step that waits for `blueprint`
    to be made, and overrides `settings` of the result.
    """
    blueprint.to_yaml(tmp_path / "forge.yaml")
    make = {
        "name": "make",
        "application": "forge",
        "blueprint": str(tmp_path / "forge.yaml"),
    }
    run: dict[str, t.Any] = {
        "name": "run",
        "application": APP_NAME,
        "blueprint": {"from_step": "make"},
        "depends_on": ["make"],
    }
    if settings:
        run["blueprint_overrides"] = {"namelist_overrides": settings}
    workplan = tmp_path / "workplan.yaml"
    text = {"name": "toy", "description": "toy", "steps": [make, run]}
    workplan.write_text(yaml.safe_dump(text))
    result = CliRunner().invoke(workplan_check, [str(workplan)])
    assert "Step 'make'" not in result.output, result.output
    return result.output


def _made(**edits: dict[str, t.Any]) -> ForgeBlueprint:
    """A GPU Forge blueprint without history output, its `edits` made by hand."""
    blueprint = _gpu_forge("roms-marbl-gpu-0.3.1-default")
    quiet = {"wrt_file_his": False, "wrt_file_avg": False}
    edits["ocean_vars"] = {**quiet, **edits.get("ocean_vars", {})}
    settings = dict(blueprint.model_settings)
    for section, values in edits.items():
        settings[section] = {**(settings.get(section) or {}), **values}
    return blueprint.model_copy(update={"model_settings": settings})


def test_deferred_step_of_an_online_sensitivity_run_passes(tmp_path: Path) -> None:
    """With MARBL the make leaves the CDR-LiTE output off."""
    blueprint = _made(
        ocean_vars={"output_period_rst": 21600.0},
        cdr_lite={"cdr_online_carbonate_sensitivity": True},
        cdr_lite_output={"output_period": 3600.0, "nrpf": 24},
        cppdefs={"cdr_lite": True},
        param={"nt_cdr_oae": 1},
    )

    assert "nrpf_cdr_lite" not in _after_a_make(tmp_path, blueprint)


@pytest.mark.parametrize("stored", [False, True])
def test_deferred_parent_extracts_unless_the_blueprint_says_not(
    tmp_path: Path, stored: bool
) -> None:
    """The make restarts every 31 records of an hour; the step, every day."""
    blueprint = _made(
        ocean_vars={"output_period_rst": 31 * 3600.0 * 2},
        extract_data={"do_extract": stored, "nrpf": 31},
    )
    child = NestedChild.model_validate(
        {"grid_kwargs": {"nx": 8, "ny": 8, "N": 3, "theta_s": 5.0, "theta_b": 2.0}}
    )
    domain = blueprint.domain.model_copy(
        update={"children": {"child": child}, "nest_period": 3600.0}
    )

    parent = blueprint.model_copy(update={"domain": domain})
    restart = {"basic_output_settings": {"output_period_rst": 86400}}

    printed = _after_a_make(tmp_path, parent, restart)

    assert ("nrpf_extract (31)" in printed) == stored


def test_deferred_step_writes_the_cdr_output_the_make_turns_on(
    tmp_path: Path,
) -> None:
    release = {
        "name": "a",
        "lat": 55.0,
        "lon": 0.0,
        "depth": 0.0,
        "tracer_fluxes": {"ALK": 1.0},
        "times": ["2012-01-01T00:00:00", "2012-01-02T00:00:00"],
    }
    forcing = {
        "start_time": "2012-01-01T00:00:00",
        "end_time": "2012-01-02T00:00:00",
        "model_reference_date": "2000-01-01T00:00:00",
        "releases": [release],
    }
    blueprint = _made(
        ocean_vars={"output_period_rst": 4 * 86400.0},
        cdr_output={"do_cdr_output": False, "nrpf": 2},
    )
    cdr = blueprint.cdr.model_validate({"mode": "simple", "cdr_forcing": forcing})
    blueprint = blueprint.model_copy(update={"cdr": cdr})
    blueprint.model_settings["cdr_output"]["output_period"] = 86400.0
    restart = {"basic_output_settings": {"output_period_rst": 3 * 86400}}

    assert "nrpf_cdr (2)" in _after_a_make(tmp_path, blueprint, restart)
