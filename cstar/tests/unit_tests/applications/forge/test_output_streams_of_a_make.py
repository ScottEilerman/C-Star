"""An output stream whose files do not divide the restart period is refused before
a make starts, not when its inputs have all been made.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest
import yaml
from typer.testing import CliRunner

from cstar.applications.forge.blueprint import NestedChild
from cstar.applications.forge.engine import blueprint_problems, process_forge_blueprint
from cstar.base.exceptions import InvalidForgeBlueprintError
from cstar.cli.workplan.check import app as workplan_check
from cstar.tests.unit_tests.applications.forge.test_early_refusals import (
    _merge,
    _resolve,
)
from cstar.tests.unit_tests.applications.forge.test_forge_blueprint import (
    _build_cdr_lite,
    _cdr_lite_forcing,
)

if TYPE_CHECKING:
    from pathlib import Path

    from cstar.applications.forge.blueprint import ForgeBlueprint

_DAY = 86400.0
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
