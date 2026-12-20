"""Tests for the workplan shape generators and normalizers."""

import os
import typing as t
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

import pytest
import yaml

from cstar.applications.core import EmittedBlueprint
from cstar.applications.ucla_roms.models import UclaRomsBlueprint
from cstar.base.utils import deep_merge
from cstar.orchestration.chains import find_array_chains
from cstar.orchestration.check import deep_check
from cstar.orchestration.models import (
    BlueprintIdentity,
    ComputeNeeds,
    DeferredBlueprintRef,
    InlineBlueprintRef,
    RunRef,
    Step,
    Workplan,
)
from cstar.orchestration.patterns import (
    TIMESTAMP_FMT,
    Generated,
    StepSource,
    available_restarts,
    chunk_steps,
    equal_windows,
    fixed_windows,
    forge_then_run,
    month_windows,
    normalize_legacy,
    predicted_restarts,
    spinup_ramp,
    upscale_chain,
)
from cstar.orchestration.serialization import deserialize, serialize
from cstar.orchestration.transforms import OverrideTransform

FIXTURES = Path(__file__).parent / "fixtures" / "patterns"
"""Directory holding the golden workplans."""

BASE = Step(name="run", application="roms_marbl", blueprint="/path/B.yaml")
"""A base step whose blueprint file does not exist."""


def dt(year: int, month: int, day: int) -> datetime:
    return datetime(year, month, day)


def dig(store: t.Any, *keys: str | int) -> t.Any:
    """Return the value at a nested key path of an override store."""
    for key in keys:
        store = store[key]
    return store


def assert_golden(name: str, generated: Generated) -> None:
    """Compare a generated workplan with its golden file.

    Regenerate deliberately with `UPDATE_GOLDEN=1`; a diff is a behaviour change.
    """
    wp = Workplan(
        name=name,
        description=f"golden for {name}",
        runs=generated.runs,
        steps=generated.steps,
    )
    path = FIXTURES / f"{name}.yaml"
    out = path.parent / f".{name}.actual.yaml"
    serialize(out, wp)
    try:
        if os.environ.get("UPDATE_GOLDEN") == "1":
            path.write_text(out.read_text())
        assert out.read_text() == path.read_text()
    finally:
        out.unlink(missing_ok=True)


class TestWindows:
    def test_month_partial_ends(self) -> None:
        windows = month_windows(dt(2023, 1, 15), dt(2023, 4, 10))
        assert windows == [
            (dt(2023, 1, 15), dt(2023, 2, 1)),
            (dt(2023, 2, 1), dt(2023, 3, 1)),
            (dt(2023, 3, 1), dt(2023, 4, 1)),
            (dt(2023, 4, 1), dt(2023, 4, 10)),
        ]

    def test_month_end_on_boundary_has_no_empty_window(self) -> None:
        windows = month_windows(dt(2023, 1, 1), dt(2023, 3, 1))
        assert windows == [
            (dt(2023, 1, 1), dt(2023, 2, 1)),
            (dt(2023, 2, 1), dt(2023, 3, 1)),
        ]

    def test_month_single_window_and_year_wrap(self) -> None:
        assert month_windows(dt(2023, 5, 3), dt(2023, 5, 20)) == [
            (dt(2023, 5, 3), dt(2023, 5, 20))
        ]
        assert month_windows(dt(2022, 12, 20), dt(2023, 1, 5)) == [
            (dt(2022, 12, 20), dt(2023, 1, 1)),
            (dt(2023, 1, 1), dt(2023, 1, 5)),
        ]

    @pytest.mark.parametrize("fn", [month_windows, lambda a, b: equal_windows(a, b, 2)])
    def test_empty_span_rejected(self, fn: t.Callable[..., t.Any]) -> None:
        with pytest.raises(ValueError, match="must be after start"):
            fn(dt(2023, 1, 1), dt(2023, 1, 1))

    def test_fixed_last_partial(self) -> None:
        windows = fixed_windows(dt(2023, 1, 1), dt(2023, 1, 11), timedelta(days=4))
        assert [w[1] for w in windows] == [
            dt(2023, 1, 5),
            dt(2023, 1, 9),
            dt(2023, 1, 11),
        ]

    def test_fixed_longer_than_span(self) -> None:
        assert fixed_windows(dt(2023, 1, 1), dt(2023, 1, 3), timedelta(days=30)) == [
            (dt(2023, 1, 1), dt(2023, 1, 3))
        ]

    def test_fixed_rejects_nonpositive(self) -> None:
        with pytest.raises(ValueError, match="positive"):
            fixed_windows(dt(2023, 1, 1), dt(2023, 1, 3), timedelta(0))

    def test_equal(self) -> None:
        windows = equal_windows(dt(2023, 1, 1), dt(2023, 1, 9), 4)
        assert windows[0][0] == dt(2023, 1, 1)
        assert windows[-1][1] == dt(2023, 1, 9)
        assert {b - a for a, b in windows} == {timedelta(days=2)}

    def test_equal_rejects_bad_counts(self) -> None:
        with pytest.raises(ValueError, match="at least 1"):
            equal_windows(dt(2023, 1, 1), dt(2023, 1, 9), 0)
        with pytest.raises(ValueError, match="non-empty"):
            equal_windows(dt(2023, 1, 1), dt(2023, 1, 1) + timedelta(microseconds=2), 5)


class TestChunkSteps:
    def test_golden_calendar_months_with_external_source(self) -> None:
        windows = month_windows(dt(2023, 1, 15), dt(2023, 4, 20))
        generated = chunk_steps(
            BASE,
            windows,
            prefix="run",
            first_source=StepSource(
                step="seg8@spinup",
                run_id="iceland0_ini",
                timestamp=dt(2023, 1, 15),
            ),
        )

        assert generated.runs == {"spinup": RunRef(run_id="iceland0_ini")}
        steps = generated.steps
        assert [s.name for s in steps] == [f"run-0{i}" for i in range(1, 5)]
        assert steps[0].depends_on == ["seg8@spinup"]
        assert [s.depends_on for s in steps[1:]] == [["run-01"], ["run-02"], ["run-03"]]
        assert steps[0].directives == {
            "continue-from": {"step": "seg8@spinup", "timestamp": "2023-01-15 00:00:00"}
        }
        assert steps[2].directives == {"continue-from": {"step": "run-02"}}
        for step, (_, end) in zip(steps, windows, strict=True):
            assert step.blueprint_overrides == {"runtime_params": {"end_date": end}}
            assert step.blueprint_path == BASE.blueprint_path

        assert_golden("chunks_monthly_external", generated)

    def test_first_source_path_and_cadence_and_walltime(self) -> None:
        windows = fixed_windows(dt(2023, 1, 1), dt(2023, 1, 3), timedelta(days=1))
        base = Step(
            name="run",
            application="roms_marbl",
            blueprint="/path/B.yaml",
            depends_on=["prep"],
            blueprint_overrides={"runtime_params": {"start_date": "x"}, "a": 1},
            compute_overrides={"scheduler": {"num_cpus": 8}},
            directives={"continue-from": {"path": "/old"}, "nest-from": {"step": "p"}},
        )
        # `prep` and `p` need not exist: only the generated steps are inspected
        generated = chunk_steps(
            base,
            windows,
            prefix="seg",
            first_source=StepSource(path="/restarts"),
            walltime=lambda a, b: f"{(b - a).days * 12}:00:00",
            restart_cadence={"output_period_rst": 86400.0},
        )
        first, second = generated.steps
        assert generated.runs == {}
        assert first.depends_on == ["prep"]
        assert first.directives["continue-from"] == {"path": "/restarts"}
        assert first.directives["nest-from"] == {"step": "p"}
        assert second.directives["continue-from"] == {"step": "seg-01"}
        assert first.compute_overrides == {
            "scheduler": {"num_cpus": 8, "max_walltime": "12:00:00"}
        }
        assert first.blueprint_overrides["a"] == 1
        assert dig(first.blueprint_overrides, "runtime_params", "start_date") == "x"
        assert first.blueprint_overrides["namelist_overrides"] == {
            "basic_output_settings": {"output_period_rst": 86400.0}
        }
        assert base.directives["continue-from"] == {"path": "/old"}
        assert dict(base.blueprint_overrides) == {
            "runtime_params": {"start_date": "x"},
            "a": 1,
        }
        assert base.compute_overrides == {"scheduler": {"num_cpus": 8}}

    def test_local_first_source_is_a_dependency(self) -> None:
        generated = chunk_steps(
            BASE,
            [(dt(2023, 1, 1), dt(2023, 1, 2))],
            prefix="x",
            first_source=StepSource(step="spin"),
        )
        assert generated.steps[0].depends_on == ["spin"]

    def test_no_directive_chain(self) -> None:
        base = Step(name="h", application="hello_world", blueprint="/path/h.yaml")
        generated = chunk_steps(
            base,
            equal_windows(dt(2023, 1, 1), dt(2023, 1, 4), 3),
            prefix="h",
            chain_directive=False,
        )
        assert [s.depends_on for s in generated.steps] == [[], ["h-01"], ["h-02"]]
        assert all(not s.directives for s in generated.steps)

    def test_name_padding_widens(self) -> None:
        windows = fixed_windows(dt(2023, 1, 1), dt(2023, 4, 11), timedelta(days=1))
        names = [s.name for s in chunk_steps(BASE, windows, prefix="d").steps]
        assert names[0] == "d-001" and names[-1] == "d-100"

    def test_invalid_inputs(self) -> None:
        window = [(dt(2023, 1, 1), dt(2023, 1, 2))]
        with pytest.raises(ValueError, match="at least one window"):
            chunk_steps(BASE, [], prefix="x")
        with pytest.raises(ValueError, match="prefix"):
            chunk_steps(BASE, window, prefix=" ")
        with pytest.raises(ValueError, match="chain_directive"):
            chunk_steps(
                BASE,
                window,
                prefix="x",
                first_source=StepSource(path="/p"),
                chain_directive=False,
            )

    STREAMS: t.ClassVar[dict[str, dict[str, float]]] = {
        "basic_output_settings": {"nrpf_avg": 86400.0, "nrpf_his": 3600.0},
        "cdr_output_settings": {"nrpf_cdr": 86400.0},
    }

    def test_segment_restarts_restart_each_month_at_its_end(self) -> None:
        # a partial January, February 2023 (28 d), March (31 d), April (30 d)
        # and, at the end, February 2024 (29 d)
        windows = [
            *month_windows(dt(2023, 1, 15), dt(2023, 5, 1)),
            *month_windows(dt(2024, 2, 1), dt(2024, 3, 1)),
        ]
        generated = chunk_steps(
            BASE, windows, prefix="m", segment_restarts=self.STREAMS
        )

        days = []
        for step, (start, end) in zip(generated.steps, windows, strict=True):
            days.append((end - start).days)
            assert step.blueprint_overrides["namelist_overrides"] == {
                "basic_output_settings": {
                    "wrt_file_rst": True,
                    "output_period_rst": (end - start).total_seconds(),
                    "monthly_restarts": False,
                    "nrpf_avg": days[-1],
                    "nrpf_his": 24 * days[-1],
                },
                "cdr_output_settings": {"nrpf_cdr": days[-1]},
            }
        assert days == [17, 28, 31, 30, 29]

    def test_segment_restarts_override_the_base_monthly_restarts(self) -> None:
        base = BASE.model_copy(
            update={
                "blueprint_overrides": {
                    "namelist_overrides": {
                        "basic_output_settings": {
                            "monthly_restarts": True,
                            "output_period_rst": 2678400.0,
                            "wrt_file_rst": False,
                        }
                    }
                }
            }
        )
        windows = month_windows(dt(2023, 2, 1), dt(2023, 3, 1))
        (step,) = chunk_steps(base, windows, prefix="m", segment_restarts={}).steps

        assert step.blueprint_overrides["namelist_overrides"] == {
            "basic_output_settings": {
                "monthly_restarts": False,
                "output_period_rst": 2419200.0,
                "wrt_file_rst": True,
            }
        }

    @pytest.mark.parametrize(
        ("streams", "match"),
        [
            # 5 days does not divide a 28-day February
            ({"cdr_output_settings": {"nrpf_cdr": 432000.0}}, "432000.0 s"),
            ({"cdr_output_settings": {"nrpf_cdr": 0.0}}, "positive"),
            # longer than the window
            ({"basic_output_settings": {"nrpf_avg": 2678400.0}}, "divide"),
            # so long that the window is 0 periods, to round-off
            ({"basic_output_settings": {"nrpf_avg": 1e16}}, "divide"),
            (
                {"basic_output_settings": {"output_period_rst": 86400.0}},
                "not basic_output_settings.output_period_rst",
            ),
            (
                {"basic_output_settings": {"nrpf_rst": 86400.0}},
                "not basic_output_settings.nrpf_rst",
            ),
        ],
    )
    def test_segment_restarts_refusals(
        self, streams: dict[str, dict[str, float]], match: str
    ) -> None:
        windows = month_windows(dt(2023, 2, 1), dt(2023, 3, 1))
        with pytest.raises(ValueError, match=match):
            chunk_steps(BASE, windows, prefix="m", segment_restarts=streams)

    def test_segment_restarts_refuse_a_fractional_window(self) -> None:
        # a 31-day month in 7 equal chunks: 382628.57... s each
        windows = equal_windows(dt(2023, 1, 1), dt(2023, 2, 1), 7)
        with pytest.raises(ValueError, match="not a whole number of seconds"):
            chunk_steps(BASE, windows, prefix="m", segment_restarts={})

    def test_segment_restarts_refuse_a_first_source_at_another_time(self) -> None:
        windows = month_windows(dt(2023, 2, 1), dt(2023, 3, 1))
        source = StepSource(step="spinup", timestamp=dt(2023, 1, 15))
        with pytest.raises(ValueError, match="not at the restart"):
            chunk_steps(
                BASE,
                windows,
                prefix="m",
                first_source=source,
                chain_directive=True,
                segment_restarts={},
            )
        aligned = source.model_copy(update={"timestamp": dt(2023, 2, 1)})
        chunk_steps(
            BASE,
            windows,
            prefix="m",
            first_source=aligned,
            chain_directive=True,
            segment_restarts={},
        )

    @pytest.mark.parametrize("cadence", [{"output_period_rst": 86400.0}, {}])
    def test_segment_restarts_refuse_a_restart_cadence(
        self, cadence: dict[str, float]
    ) -> None:
        windows = month_windows(dt(2023, 2, 1), dt(2023, 3, 1))
        with pytest.raises(ValueError, match="not both"):
            chunk_steps(
                BASE,
                windows,
                prefix="m",
                restart_cadence=cadence,
                segment_restarts={},
            )

    def test_chain_submission_is_written_on_every_segment(self) -> None:
        windows = equal_windows(dt(2023, 1, 1), dt(2023, 1, 4), 3)
        generated = chunk_steps(
            BASE,
            windows,
            prefix="x",
            walltime="01:00:00",
            chain_submission="array",
        )
        for step in generated.steps:
            assert step.compute_overrides == {
                "scheduler": {"max_walltime": "01:00:00", "chain_submission": "array"}
            }

    def test_chain_submission_unset_writes_nothing(self) -> None:
        windows = equal_windows(dt(2023, 1, 1), dt(2023, 1, 3), 2)
        plain = chunk_steps(BASE, windows, prefix="x")
        for step in plain.steps:
            assert step.compute_overrides == BASE.compute_overrides

    def test_spinup_ramp_chain_submission(self) -> None:
        ramp = [(timedelta(days=1), 60.0), (timedelta(days=2), 120.0)]
        generated = spinup_ramp(
            BASE, ramp, start=dt(2023, 1, 1), prefix="s", chain_submission="array"
        )
        for step in generated.steps:
            assert step.compute_overrides == {
                "scheduler": {"chain_submission": "array"}
            }

    def test_bad_walltime_is_loud(self) -> None:
        window = [(dt(2023, 1, 1), dt(2023, 1, 2))]
        with pytest.raises(ValueError, match=r"'3h'.*2023-01-01"):
            chunk_steps(BASE, window, prefix="x", walltime=lambda a, b: "3h")
        with pytest.raises(ValueError, match="'soon'"):
            chunk_steps(BASE, window, prefix="x", walltime="soon")

    def test_source_validation(self) -> None:
        with pytest.raises(ValueError, match="exactly one"):
            StepSource()
        with pytest.raises(ValueError, match="exactly one"):
            StepSource(step="a", path="/p")
        with pytest.raises(ValueError, match="run_id"):
            StepSource(step="a", run_id="r")


class TestSpinupRamp:
    def test_pac_shape(self) -> None:
        start = dt(2012, 1, 1)
        ramp = [
            (timedelta(weeks=1), 100.0),
            (timedelta(weeks=1), 200.0),
            (timedelta(weeks=2), 450.0),
        ]
        spin = spinup_ramp(
            BASE,
            ramp,
            start=start,
            prefix="spin",
            first_source=StepSource(path="/ini"),
        )
        main_start = start + timedelta(weeks=4)
        windows = month_windows(main_start, dt(2012, 4, 1))
        main_base = Step(
            name="run",
            application="roms_marbl",
            blueprint="/path/B.yaml",
            blueprint_overrides={
                "namelist_overrides": {"time_stepping": {"dt": 900.0}}
            },
        )
        main = chunk_steps(
            main_base,
            windows,
            prefix="main",
            first_source=StepSource(step=spin.steps[-1].name),
            walltime=lambda a, b: f"{(b - a).days:02d}:00:00",
        )
        generated = Generated(steps=[*spin.steps, *main.steps], runs={})

        assert [s.name for s in spin.steps] == ["spin-01", "spin-02", "spin-03"]
        assert [
            dig(s.blueprint_overrides, "namelist_overrides", "time_stepping", "dt")
            for s in spin.steps
        ] == [100.0, 200.0, 450.0]
        assert [
            dig(s.blueprint_overrides, "runtime_params", "end_date") for s in spin.steps
        ] == [dt(2012, 1, 8), dt(2012, 1, 15), dt(2012, 1, 29)]
        for step in generated.steps:
            assert set(dig(step.blueprint_overrides, "runtime_params")) == {"end_date"}
        assert {
            dig(s.blueprint_overrides, "namelist_overrides", "time_stepping", "dt")
            for s in main.steps
        } == {900.0}
        assert spin.steps[0].directives == {"continue-from": {"path": "/ini"}}
        assert main.steps[0].depends_on == ["spin-03"]
        assert main.steps[0].directives == {"continue-from": {"step": "spin-03"}}
        assert [
            dig(s.compute_overrides, "scheduler", "max_walltime") for s in main.steps
        ] == [f"{(b - a).days:02d}:00:00" for a, b in windows]
        assert_golden("pac_ramp_then_months", generated)

    def test_rejects_nonpositive_duration(self) -> None:
        with pytest.raises(ValueError, match="positive"):
            spinup_ramp(BASE, [(timedelta(0), 1.0)], start=dt(2012, 1, 1), prefix="s")


def test_forge_then_run_matches_wizard_export() -> None:
    emitted = EmittedBlueprint(
        filename="B_x.yaml",
        application="roms_marbl",
        producer=BlueprintIdentity(kind="Blueprint", application="forge", name="x"),
        compute_needs=ComputeNeeds(tasks=32),
        start_date=dt(2012, 1, 1),
        end_date=dt(2012, 2, 1),
        use_pio=True,
        grid_filename="g.nc",
    )
    generated = forge_then_run(Path("/data/forge.yaml"), emitted)
    forge, run = generated.steps

    assert generated.runs == {}
    assert (forge.name, forge.application) == ("forge", "forge")
    assert forge.blueprint_path == "/data/forge.yaml"
    assert (run.name, run.application, run.depends_on) == (
        "ucla_roms",
        "ucla_roms",
        ["forge"],
    )
    assert run.blueprint_path == DeferredBlueprintRef(
        from_step="forge", filename="B_x.yaml"
    )
    assert run.compute_overrides == {"scheduler": {"num_cpus": 32}}

    renamed = forge_then_run(Path("/data/forge.yaml"), emitted, names=("f", "r"))
    assert [s.name for s in renamed.steps] == ["f", "r"]
    assert renamed.steps[1].depends_on == ["f"]


@pytest.mark.parametrize(
    ("needs", "expected"),
    [
        pytest.param(ComputeNeeds(tasks=12), {"num_cpus": 12}, id="cpu"),
        pytest.param(
            ComputeNeeds(tasks=12, gpu_tasks=8),
            {"num_cpus": 12, "num_gpus": 8},
            id="gpu",
        ),
    ],
)
def test_forge_then_run_records_compute_needs(
    needs: ComputeNeeds, expected: dict[str, int]
) -> None:
    """Verify the deferred step records `num_gpus` only when the emitted needs
    include GPU tasks.
    """
    emitted = EmittedBlueprint(
        filename="B_x.yaml",
        application="roms_marbl",
        producer=BlueprintIdentity(kind="Blueprint", application="forge", name="x"),
        compute_needs=needs,
        start_date=dt(2012, 1, 1),
        end_date=dt(2012, 2, 1),
        use_pio=True,
        grid_filename="g.nc",
    )

    _, run = forge_then_run(Path("/data/forge.yaml"), emitted).steps

    assert run.compute_overrides == {"scheduler": expected}


class TestUpscaleChain:
    @staticmethod
    def level(name: str, application: str = "roms_marbl", **kwargs: t.Any) -> Step:
        return Step(
            name=name,
            application=application,
            blueprint=f"/path/{name}.yaml",
            **kwargs,
        )

    def test_three_levels(self) -> None:
        inner = self.level("inner", directives={"nest-from": {"step": "middle"}})
        middle = self.level(
            "middle", depends_on=["outer"], workflow_overrides={"clobber": True}
        )
        outer = self.level("outer")
        generated = upscale_chain(
            [inner, middle, outer], use_pio_of=lambda s: s.name == "outer"
        )

        names = [s.name for s in generated.steps]
        assert names == [
            "upscale_inner_middle",
            "middle_up",
            "upscale_middle_outer",
            "outer_up",
        ]
        up1, mid_up, up2, out_up = generated.steps
        assert up1.application == up2.application == "upscaler"
        assert isinstance(up1.blueprint_path, InlineBlueprintRef)
        assert up1.depends_on == ["inner"]
        assert up1.blueprint_overrides == {
            "uscl_file_location": "{{output_dir: inner}}",
            "pio": False,
        }
        # the second upscale reads the re-run parent, not the original
        assert up2.depends_on == ["middle_up"]
        assert up2.blueprint_overrides == {
            "uscl_file_location": "{{output_dir: middle_up}}",
            "pio": True,
        }
        assert mid_up.depends_on == ["outer", "upscale_inner_middle"]
        assert mid_up.workflow_overrides == {"clobber": True}
        assert mid_up.blueprint_path == middle.blueprint_path
        assert dig(mid_up.blueprint_overrides, "cdr_forcing", "data", 0) == {
            "location": "{{output_dir: upscale_inner_middle}}/upscaled_cdr.nc"
        }
        assert out_up.depends_on == ["upscale_middle_outer"]
        assert dig(
            out_up.blueprint_overrides, "cdr_forcing", "data", 0, "location"
        ) == ("{{output_dir: upscale_middle_outer}}/upscaled_cdr.nc")
        assert "cdr_forcing" not in middle.blueprint_overrides
        Workplan(
            name="u",
            description="u",
            steps=[inner, middle, outer, *generated.steps],
        )

    def test_refuses_chunks_passed_as_separate_levels(self) -> None:
        first = self.level("a-01")
        second = Step(
            name="a-02",
            application="roms_marbl",
            blueprint=first.blueprint_path,
            depends_on=["a-01"],
            directives={"continue-from": {"step": "a-01"}},
        )
        with pytest.raises(ValueError, match="as one sequence"):
            upscale_chain(
                [first, second, self.level("outer")], use_pio_of=lambda _: True
            )

    @staticmethod
    def chain(
        prefix: str,
        months: int = 3,
        *,
        first_source: StepSource | None = None,
        application: str = "roms_marbl",
    ) -> list[Step]:
        base = Step(
            name=prefix, application=application, blueprint=f"/path/{prefix}.yaml"
        )
        windows = month_windows(dt(2023, 1, 1), dt(2023, 1 + months, 1))
        return chunk_steps(
            base, windows, prefix=prefix, first_source=first_source
        ).steps

    @staticmethod
    def location(name: str) -> str:
        return "{{output_dir: " + name + "}}"

    def test_chunked_child_and_chunked_parent(self) -> None:
        child, parent = self.chain("in"), self.chain("out")
        generated = upscale_chain(
            [child, parent], use_pio_of=lambda s: s.name == "out-01"
        )

        up, *ups = generated.steps
        assert up.name == "upscale_in_out"
        assert up.depends_on == ["in-01", "in-02", "in-03"]
        assert up.blueprint_overrides == {
            "uscl_file_locations": [
                self.location(n) for n in ("in-01", "in-02", "in-03")
            ],
            "pio": True,
        }
        assert [s.name for s in ups] == ["out_up-01", "out_up-02", "out_up-03"]
        assert ups[0].depends_on == ["upscale_in_out"]
        assert ups[1].depends_on == ["out_up-01"]
        assert "continue-from" not in ups[0].directives
        assert ups[2].directives == {"continue-from": {"step": "out_up-02"}}
        for mirrored, source in zip(ups, child, strict=True):
            assert dig(
                mirrored.blueprint_overrides, "runtime_params", "end_date"
            ) == dig(source.blueprint_overrides, "runtime_params", "end_date")
            assert mirrored.blueprint_path == parent[0].blueprint_path
        assert dig(
            ups[1].blueprint_overrides, "cdr_forcing", "data", 0, "location"
        ) == (self.location("upscale_in_out") + "/upscaled_cdr.nc")
        Workplan(name="u", description="u", steps=[*child, *parent, *generated.steps])

    def test_gpu_child_under_cpu_parent(self) -> None:
        child = self.level("inner", application="ucla_roms_gpu")
        generated = upscale_chain(
            [child, self.level("outer")], use_pio_of=lambda _: False
        )

        assert [s.name for s in generated.steps] == ["upscale_inner_outer", "outer_up"]
        up, out_up = generated.steps
        assert up.blueprint_overrides["uscl_file_location"] == self.location("inner")
        assert out_up.application == "ucla_roms"

    def test_rerun_chunks_keep_the_parent_segment_restarts(self) -> None:
        windows = month_windows(dt(2023, 1, 1), dt(2023, 4, 1))
        child = self.chain("in")
        parent = chunk_steps(
            Step(name="out", application="roms_marbl", blueprint="/path/out.yaml"),
            windows,
            prefix="out",
            segment_restarts={"basic_output_settings": {"nrpf_avg": 86400.0}},
        ).steps
        _, *ups = upscale_chain([child, parent], use_pio_of=lambda _: False).steps

        for mirrored, source in zip(ups, parent, strict=True):
            assert (
                mirrored.blueprint_overrides["namelist_overrides"]
                == source.blueprint_overrides["namelist_overrides"]
            )
        assert dig(
            ups[1].blueprint_overrides,
            "namelist_overrides",
            "basic_output_settings",
            "output_period_rst",
        ) == float(28 * 86400)

    def test_chunked_gpu_child_under_chunked_cpu_parent(self) -> None:
        child = self.chain("in", application="ucla_roms_gpu")
        parent = self.chain("out")
        assert {s.application for s in child} == {"ucla_roms_gpu"}
        generated = upscale_chain([child, parent], use_pio_of=lambda _: False)

        up, *ups = generated.steps
        assert up.name == "upscale_in_out"
        assert up.blueprint_overrides["uscl_file_locations"] == [
            self.location(n) for n in ("in-01", "in-02", "in-03")
        ]
        assert [s.name for s in ups] == ["out_up-01", "out_up-02", "out_up-03"]
        assert {s.application for s in ups} == {"ucla_roms"}

    def test_refuses_gpu_parent(self) -> None:
        with pytest.raises(ValueError, match="cannot run a parent level") as ex:
            upscale_chain(
                [self.level("inner"), self.level("outer", application="ucla_roms_gpu")],
                use_pio_of=lambda _: False,
            )
        assert "'outer'" in str(ex.value)
        assert "ucla_roms_gpu" in str(ex.value)
        assert "has not been tested" in str(ex.value)

    def test_refuses_gpu_middle_level(self) -> None:
        with pytest.raises(ValueError, match="cannot run a parent level") as ex:
            upscale_chain(
                [
                    self.level("inner"),
                    self.level("middle", application="ucla_roms_gpu"),
                    self.level("outer"),
                ],
                use_pio_of=lambda _: False,
            )
        assert "'middle'" in str(ex.value)

    def test_refuses_any_chunk_of_a_parent_that_is_gpu(self) -> None:
        parent = self.chain("out")
        parent[2] = parent[2].model_copy(update={"application": "ucla_roms_gpu"})
        with pytest.raises(ValueError, match="cannot run a parent level") as ex:
            upscale_chain([self.level("inner"), parent], use_pio_of=lambda _: True)
        assert "'out-03'" in str(ex.value)

    def test_chunked_parent_must_end_where_the_child_does(self) -> None:
        with pytest.raises(
            ValueError,
            match="must end its chunks where 'in' does. Chunk 'out' at the same",
        ):
            upscale_chain(
                [self.chain("in", months=2), self.chain("out", months=3)],
                use_pio_of=lambda _: False,
            )

    def test_each_up_chunk_reruns_the_matching_parent_chunk(self) -> None:
        child = self.chain("in")
        parent = self.chain("out")
        for i, chunk in enumerate(parent):
            parent[i] = chunk.model_copy(
                update={
                    "depends_on": [*chunk.depends_on, f"big-0{i + 1}"],
                    "blueprint_overrides": deep_merge(
                        chunk.blueprint_overrides, {"marker": i}
                    ),
                    "compute_overrides": {"scheduler": {"max_walltime": f"0{i}:00:00"}},
                    "workflow_overrides": {"marker": i},
                    "directives": {
                        **chunk.directives,
                        "nest-from": {"step": f"big-0{i + 1}"},
                    },
                }
            )
        ups = upscale_chain([child, parent], use_pio_of=lambda _: False).steps[1:]

        for i, (up, chunk) in enumerate(zip(ups, parent, strict=True)):
            assert up.blueprint_overrides["marker"] == i
            assert dig(up.blueprint_overrides, "runtime_params", "end_date") == dig(
                chunk.blueprint_overrides, "runtime_params", "end_date"
            )
            assert dig(up.blueprint_overrides, "cdr_forcing", "data", 0) == {
                "location": self.location("upscale_in_out") + "/upscaled_cdr.nc"
            }
            assert up.compute_overrides == chunk.compute_overrides
            assert up.workflow_overrides == {"marker": i}
            assert up.directives["nest-from"] == {"step": f"big-0{i + 1}"}
        assert ups[0].depends_on == ["big-01", "upscale_in_out"]
        assert ups[2].depends_on == ["out_up-02", "big-03"]
        assert ups[2].directives["continue-from"] == {"step": "out_up-02"}
        assert "continue-from" not in ups[0].directives

    def test_chunked_child_and_unchunked_parent(self) -> None:
        child, parent = self.chain("in"), self.level("outer", depends_on=["prep"])
        generated = upscale_chain([child, parent], use_pio_of=lambda _: False)

        assert [s.name for s in generated.steps] == [
            "upscale_in_outer",
            "outer_up-01",
            "outer_up-02",
            "outer_up-03",
        ]
        assert generated.steps[1].depends_on == ["prep", "upscale_in_outer"]
        assert generated.steps[1].blueprint_path == parent.blueprint_path
        assert generated.steps[3].directives == {
            "continue-from": {"step": "outer_up-02"}
        }

    def test_unchunked_child_and_chunked_parent_is_refused(self) -> None:
        with pytest.raises(ValueError, match="pass 'inner' as chunks"):
            upscale_chain(
                [self.level("inner"), self.chain("out")], use_pio_of=lambda _: True
            )

    def test_three_levels_with_chunks(self) -> None:
        levels = [self.chain("a"), self.chain("b"), self.chain("c")]
        generated = upscale_chain(levels, use_pio_of=lambda _: False)

        assert [s.name for s in generated.steps] == [
            "upscale_a_b",
            "b_up-01",
            "b_up-02",
            "b_up-03",
            "upscale_b_c",
            "c_up-01",
            "c_up-02",
            "c_up-03",
        ]
        second = generated.steps[4]
        # the second upscale reads the re-run parent chain, not the original
        assert second.depends_on == ["b_up-01", "b_up-02", "b_up-03"]
        assert second.blueprint_overrides["uscl_file_locations"] == [
            self.location(f"b_up-0{i}") for i in (1, 2, 3)
        ]
        assert generated.steps[5].depends_on == ["upscale_b_c"]
        Workplan(
            name="u",
            description="u",
            steps=[*(s for lv in levels for s in lv), *generated.steps],
        )

    @pytest.mark.parametrize(
        ("mutate", "match"),
        [
            ("rename", "not one `chunk_steps` chain"),
            ("no_continue", "must continue from 'in-01'"),
            ("no_end_date", "must override `runtime_params.end_date`"),
            ("empty", "must not be empty"),
        ],
    )
    def test_malformed_chain_is_refused(self, mutate: str, match: str) -> None:
        chain = self.chain("in", months=2)
        if mutate == "rename":
            chain[1] = chain[1].model_copy(update={"name": "in-07"})
        elif mutate == "no_continue":
            chain[1] = chain[1].model_copy(update={"directives": {}})
        elif mutate == "no_end_date":
            chain[1] = chain[1].model_copy(update={"blueprint_overrides": {}})
        else:
            chain = []
        with pytest.raises(ValueError, match=match):
            upscale_chain([chain, self.level("outer")], use_pio_of=lambda _: True)

    @pytest.mark.parametrize("option", ["up_blueprints", "up_starts"])
    def test_stray_option_key_is_refused(self, option: str) -> None:
        value = (
            {"in": "/x.yaml"}
            if option == "up_blueprints"
            else {"in": StepSource(path="/r")}
        )
        kwargs: dict[str, t.Any] = {option: value}
        with pytest.raises(ValueError, match=rf"{option}.*\['in'\].*valid: \['out'\]"):
            upscale_chain(
                [self.level("in"), self.level("out")],
                use_pio_of=lambda _: True,
                **kwargs,
            )

    def test_up_blueprints_must_name_every_parent(self) -> None:
        with pytest.raises(ValueError, match=r"up_blueprints.*\['top'\]"):
            upscale_chain(
                [self.level("in"), self.level("mid"), self.level("top")],
                use_pio_of=lambda _: True,
                up_blueprints={"mid": "/forged/mid_up.yaml"},
            )

    @pytest.mark.parametrize("chunked", [True, False])
    def test_up_starts_sets_first_segment_source(self, chunked: bool) -> None:
        child = self.chain("in") if chunked else self.level("in")
        start = StepSource(step="spin", timestamp=dt(2023, 1, 1))
        generated = upscale_chain(
            [child, self.level("out", directives={"continue-from": {"path": "/old"}})],
            use_pio_of=lambda _: True,
            up_starts={"out": start},
        )
        first = generated.steps[1]
        assert first.directives == {
            "continue-from": {"step": "spin", "timestamp": "2023-01-01 00:00:00"}
        }
        assert first.depends_on == ["upscale_in_out", "spin"]
        if chunked:
            assert generated.steps[2].directives == {
                "continue-from": {"step": "out_up-01"}
            }

    def test_up_starts_declares_an_external_run(self) -> None:
        generated = upscale_chain(
            [self.level("in"), self.level("out")],
            use_pio_of=lambda _: True,
            up_starts={"out": StepSource(step="s@other", run_id="r1")},
        )
        assert generated.runs == {"other": RunRef(run_id="r1")}

    def test_default_start_is_the_parents(self) -> None:
        parent = self.level("out", directives={"continue-from": {"path": "/old"}})
        generated = upscale_chain([self.chain("in"), parent], use_pio_of=lambda _: True)
        assert generated.steps[1].directives == {"continue-from": {"path": "/old"}}

    @pytest.mark.parametrize("chunked", [True, False])
    def test_up_blueprints_used_for_every_segment(self, chunked: bool) -> None:
        child = self.chain("in") if chunked else self.level("in")
        parent = self.chain("out") if chunked else self.level("out")
        generated = upscale_chain(
            [child, parent],
            use_pio_of=lambda _: True,
            up_blueprints={"out": "/forged/up.yaml"},
        )
        ups = generated.steps[1:]
        assert len(ups) == (3 if chunked else 1)
        assert all(s.blueprint_path == "/forged/up.yaml" for s in ups)

    def test_up_blueprint_from_step_is_a_dependency(self) -> None:
        generated = upscale_chain(
            [self.level("in"), self.level("out")],
            use_pio_of=lambda _: True,
            up_blueprints={"out": DeferredBlueprintRef(from_step="forge")},
        )
        assert generated.steps[1].depends_on == ["upscale_in_out", "forge"]

    def test_up_blueprint_from_step_is_a_dependency_of_every_chunk(self) -> None:
        child, parent = self.chain("in"), self.chain("out")
        generated = upscale_chain(
            [child, parent],
            use_pio_of=lambda _: True,
            up_blueprints={"out": DeferredBlueprintRef(from_step="forge")},
        )
        ups = generated.steps[1:]
        assert ups[0].depends_on == ["upscale_in_out", "forge"]
        assert ups[1].depends_on == ["out_up-01", "forge"]
        assert ups[2].depends_on == ["out_up-02", "forge"]
        forge = Step(name="forge", application="roms_marbl", blueprint="/f.yaml")
        Workplan(
            name="u",
            description="u",
            steps=[forge, *child, *parent, *generated.steps],
        )

    def test_up_override_is_the_only_cdr_forcing_entry(
        self, single_step_workplan: Workplan
    ) -> None:
        parent = single_step_workplan.steps[0]
        blueprint = deserialize(parent.blueprint_path, UclaRomsBlueprint)
        assert blueprint.cdr_forcing is None

        generated = upscale_chain(
            [
                self.chain("in", months=1),
                [
                    parent.model_copy(
                        update={
                            "name": "out-01",
                            "blueprint_overrides": {
                                "runtime_params": {"end_date": dt(2023, 2, 1)}
                            },
                            "directives": {"continue-from": {"step": "x"}},
                        }
                    )
                ],
            ],
            use_pio_of=lambda _: True,
        )
        up = generated.steps[-1]
        applied = OverrideTransform().apply(blueprint, up.blueprint_overrides)

        assert applied.cdr_forcing is not None
        assert [d.location for d in applied.cdr_forcing.data] == [
            self.location("upscale_in_out") + "/upscaled_cdr.nc"
        ]

    def test_refuses_parent_with_cdr_forcing(self) -> None:
        parent = self.level("outer", blueprint_overrides={"cdr_forcing": {"data": []}})
        with pytest.raises(ValueError, match="own CDR release"):
            upscale_chain([self.level("inner"), parent], use_pio_of=lambda _: True)

    def test_refuses_any_chunk_of_a_parent_with_cdr_forcing(self) -> None:
        parent = self.chain("out")
        parent[2] = parent[2].model_copy(
            update={
                "blueprint_overrides": {
                    **parent[2].blueprint_overrides,
                    "cdr_forcing": {},
                }
            }
        )
        with pytest.raises(ValueError, match="out-03"):
            upscale_chain([self.level("inner"), parent], use_pio_of=lambda _: True)

    def test_refuses_too_few_levels_and_other_applications(self) -> None:
        with pytest.raises(ValueError, match="at least two"):
            upscale_chain([self.level("only")], use_pio_of=lambda _: True)
        other = Step(name="o", application="nest_ic", blueprint="inline")
        with pytest.raises(ValueError, match="not yet supported"):
            upscale_chain([self.level("inner"), other], use_pio_of=lambda _: True)

    def test_accepts_level_authored_under_earlier_application_name(self) -> None:
        inner = self.level("inner")
        assert inner.application == "ucla_roms"
        generated = upscale_chain(
            [inner, self.level("outer")], use_pio_of=lambda _: False
        )
        assert [s.name for s in generated.steps] == ["upscale_inner_outer", "outer_up"]

    def test_refusal_names_the_application_it_supports(self) -> None:
        other = Step(name="o", application="nest_ic", blueprint="inline")
        with pytest.raises(ValueError, match="other than ucla_roms") as ex:
            upscale_chain([self.level("inner"), other], use_pio_of=lambda _: True)
        assert "ucla_roms or ucla_roms_gpu" in str(ex.value)
        assert "['o']" in str(ex.value)

    def test_name_collision_is_loud(self) -> None:
        with pytest.raises(ValueError, match="collide"):
            upscale_chain(
                [self.level("inner"), self.level("outer"), self.level("outer_up")],
                use_pio_of=lambda _: True,
            )


class TestNormalizeLegacy:
    @pytest.fixture
    def workplan(self, tmp_path: Path) -> tuple[Workplan, Path]:
        run_root = tmp_path / "run"
        blueprint = tmp_path / "nest.yaml"
        blueprint.write_text(
            yaml.safe_dump(
                {
                    "name": "nest",
                    "application": "nest_ic",
                    "parent_grid": "/g.nc",
                    "parent_rst": "/r.nc",
                    "child_grid": "/c.nc",
                    "pio": True,
                }
            )
        )
        nest_conversion = Step(
            name="nest_conversion_Iceland0_Iceland1",
            application="nest_ic",
            blueprint=str(blueprint),
            blueprint_overrides={
                "parent_grid": "/g2.nc",
                "parent_rst": "/legacy/joined_output/output_rst.20230101000000.nc",
                "child_grid": "/c.nc",
                "pio": False,
            },
        )
        spin_up = Step(
            name="spin-up",
            application="roms_marbl",
            blueprint="/path/B.yaml",
            directives={
                "nest-from": {
                    "rst_path": str(
                        run_root / "tasks" / "nest-conversion-iceland0-iceland1"
                    ),
                    "bry_path": "/elsewhere/segment1/joined_output/",
                }
            },
        )
        segment1 = Step(
            name="segment1",
            application="roms_marbl",
            blueprint="/path/B.yaml",
            directives={
                "nest-from": {
                    "rst_path": "{{root_dir: spin-up}}/output",
                    "bry_path": "/elsewhere/joined_output/",
                },
                "continue-from": {
                    "path": str(
                        run_root
                        / "tasks"
                        / "spin-up"
                        / "output"
                        / "output_rst.20230215000000.nc"
                    )
                },
            },
        )
        wp = Workplan(
            name="legacy",
            description="legacy",
            steps=[nest_conversion, spin_up, segment1],
        )
        return wp, run_root

    def test_rewrites(self, workplan: tuple[Workplan, Path]) -> None:
        wp, run_root = workplan
        before = wp.model_dump()

        normalized, changes = normalize_legacy(wp, run_root=run_root)

        assert wp.model_dump() == before
        assert normalized is not wp
        nest_conv, spin, seg = normalized.steps

        assert isinstance(nest_conv.blueprint_path, InlineBlueprintRef)
        assert nest_conv.blueprint_overrides["parent_rst"] == (
            "/legacy/output/output_rst.20230101000000.nc"
        )

        assert spin.directives == {
            "nest-from": {"path": "/elsewhere/segment1/output/"},
            "continue-from": {"step": "nest_conversion_Iceland0_Iceland1"},
        }
        assert spin.depends_on == ["nest_conversion_Iceland0_Iceland1"]

        # rst_path conflicts with the existing continue-from: left in place
        assert seg.directives["nest-from"] == {
            "rst_path": "{{root_dir: spin-up}}/output",
            "path": "/elsewhere/output/",
        }
        assert seg.directives["continue-from"] == {
            "step": "spin-up",
            "timestamp": dt(2023, 2, 15).strftime(TIMESTAMP_FMT),
        }
        assert seg.depends_on == ["spin-up"]

        by_step: dict[str, list[tuple[str, str]]] = {}
        for c in changes:
            by_step.setdefault(c.step, []).append((c.field, c.reason))
        fields = {k: [f for f, _ in v] for k, v in by_step.items()}
        assert fields["nest_conversion_Iceland0_Iceland1"] == [
            "blueprint_overrides.parent_rst",
            "blueprint",
        ]
        assert fields["spin-up"] == [
            "directives.nest-from.rst_path",
            "directives.nest-from.bry_path",
            "directives.nest-from.path",
            "directives.continue-from.path",
            "depends_on",
        ]
        assert fields["segment1"] == [
            "directives.nest-from.rst_path",
            "directives.nest-from.bry_path",
            "directives.nest-from.path",
            "directives.continue-from.path",
            "depends_on",
        ]
        reasons = dict(by_step["spin-up"])
        assert reasons["directives.nest-from.rst_path"] == (
            "rst_path was removed in 0.20.0; the restart moved to continue-from"
        )
        assert reasons["directives.nest-from.bry_path"] == (
            "bry_path was removed in 0.20.0; use path"
        )
        conflict = by_step["segment1"][0]
        assert conflict[1].startswith("conflict: continue-from already present")
        assert (
            Workplan.model_validate(normalized.model_dump(by_alias=True)) == normalized
        )

    def test_without_run_root_keeps_paths(
        self, workplan: tuple[Workplan, Path]
    ) -> None:
        wp, _ = workplan
        normalized, changes = normalize_legacy(wp)
        spin = normalized.steps[1]
        assert "path" in dig(spin.directives, "continue-from")
        assert not any(c.field == "depends_on" for c in changes)

    def test_nest_path_tokens_merge_into_steps(self, tmp_path: Path) -> None:
        run_root = tmp_path / "r"
        a = Step(name="a", application="roms_marbl", blueprint="/b.yaml")
        b = Step(name="B b", application="roms_marbl", blueprint="/b.yaml")
        c = Step(
            name="c",
            application="roms_marbl",
            blueprint="/b.yaml",
            directives={
                "nest-from": {
                    "path": f"{run_root}/tasks/a/output; {run_root}/tasks/b-b/output"
                }
            },
        )
        wp = Workplan(name="w", description="w", steps=[a, b, c])
        normalized, _ = normalize_legacy(wp, run_root=run_root)
        assert normalized.steps[2].directives == {"nest-from": {"step": "a;B b"}}
        assert normalized.steps[2].depends_on == ["a", "B b"]

        mixed = c.model_copy(
            update={"directives": {"nest-from": {"path": f"{run_root}/tasks/a;/x"}}}
        )
        wp = Workplan(name="w", description="w", steps=[a, b, mixed])
        normalized, changes = normalize_legacy(wp, run_root=run_root)
        assert normalized.steps[2].directives == mixed.directives
        assert changes == []

    def test_missing_blueprint_file_and_partial_overrides_not_inlined(
        self, tmp_path: Path
    ) -> None:
        file = tmp_path / "n.yaml"
        file.write_text(
            yaml.safe_dump({"application": "nest_ic", "parent_rst": "/r", "pio": True})
        )
        partial = Step(
            name="partial",
            application="nest_ic",
            blueprint=str(file),
            blueprint_overrides={"parent_rst": "/r"},
        )
        missing = Step(
            name="missing",
            application="nest_ic",
            blueprint=str(tmp_path / "gone.yaml"),
            blueprint_overrides={"parent_rst": "/r"},
        )
        wp = Workplan(name="w", description="w", steps=[partial, missing])
        normalized, changes = normalize_legacy(wp)
        assert changes == []
        assert not any(s.is_inline for s in normalized.steps)

    def test_provenance_is_not_blueprint_configuration(self, tmp_path: Path) -> None:
        """A recorded provenance does not keep an otherwise covered blueprint file
        from being inlined.
        """
        file = tmp_path / "n.yaml"
        file.write_text(
            yaml.safe_dump(
                {
                    "application": "nest_ic",
                    "parent_rst": "/r",
                    "provenance": {"generated_by": {"tool": "wizard", "id": "i"}},
                }
            )
        )
        step = Step(
            name="covered",
            application="nest_ic",
            blueprint=str(file),
            blueprint_overrides={"parent_rst": "/r"},
        )
        wp = Workplan(name="w", description="w", steps=[step])
        normalized, _ = normalize_legacy(wp)
        assert normalized.steps[0].is_inline


class TestRestarts:
    def test_available_restarts(self, tmp_path: Path) -> None:
        out = tmp_path / "output"
        out.mkdir()
        (out / "output_rst.20230101000000.nc").touch()
        (out / "output_rst.20230102000000.000.nc").touch()
        (out / "output_rst.20230102000000.001.nc").touch()
        (out / "output_rst.20230101000000.001.nc").touch()
        (out / "output_his.20230103000000.nc").touch()
        assert available_restarts(out) == [dt(2023, 1, 1), dt(2023, 1, 2)]

    def test_available_restarts_missing_dir(self, tmp_path: Path) -> None:
        assert available_restarts(tmp_path / "nope") == []

    def test_predicted_restarts(self) -> None:
        windows = month_windows(dt(2023, 1, 1), dt(2023, 3, 1))
        assert predicted_restarts(windows, None) == [dt(2023, 2, 1), dt(2023, 3, 1)]

        weekly = predicted_restarts(
            [(dt(2023, 1, 1), dt(2023, 1, 20))],
            {"output_period_rst": 7 * 86400.0, "monthly_restarts": False},
        )
        assert weekly == [dt(2023, 1, 8), dt(2023, 1, 15), dt(2023, 1, 20)]

        monthly = predicted_restarts(
            [(dt(2023, 1, 1), dt(2023, 1, 20))],
            {"output_period_rst": 7 * 86400.0, "monthly_restarts": True},
        )
        assert monthly == [dt(2023, 1, 20)]


class TestChunkedUpscalingWorkplan:
    """A whole workplan of chunked levels, as `cstar workplan check` validates it."""

    @staticmethod
    def build(
        blueprint: Path,
        *,
        chain_submission: t.Any = None,
        child: Step | None = None,
    ) -> Workplan:
        windows = month_windows(dt(2020, 1, 1), dt(2020, 4, 1))
        tail_windows = month_windows(dt(2020, 4, 1), dt(2020, 6, 1))

        def chunks(name: str, step: Step | None = None, **kwargs: t.Any) -> list[Step]:
            return chunk_steps(
                step or Step(name=name, application="ucla_roms", blueprint=blueprint),
                kwargs.pop("windows", windows),
                prefix=name,
                chain_submission=chain_submission,
                **kwargs,
            ).steps

        children, parent = chunks("child", child), chunks("out")
        up = upscale_chain(
            [children, parent],
            use_pio_of=lambda _: False,
            up_blueprints={"out": blueprint},
        ).steps
        tail = chunks(
            "out_tail",
            windows=tail_windows,
            first_source=StepSource(step="out_up-03"),
        )
        return Workplan(
            name="chunked-upscale",
            description="Chunked child and parent, upscaled, with a parent-only tail.",
            steps=[*children, *parent, *up, *tail],
            **(
                {"compute_environment": {"launcher": "slurm"}}
                if chain_submission
                else {}
            ),
        )

    async def test_deep_check_finds_no_problems(
        self, single_step_workplan: Workplan
    ) -> None:
        wp = self.build(Path(single_step_workplan.steps[0].blueprint_path))

        transformed, problems = await deep_check(wp, None, mock.Mock())

        assert problems == []
        assert transformed is not None
        tail = next(s for s in wp.steps if s.name == "out_tail-01")
        assert tail.depends_on == ["out_up-03"]
        assert tail.directives == {"continue-from": {"step": "out_up-03"}}

    async def test_deep_check_with_gpu_child_chunks(
        self,
        single_step_workplan: Workplan,
        bp_templates_dir: Path,
        tmp_path: Path,
    ) -> None:
        gpu_template = bp_templates_dir / "ucla_roms_gpu" / "blueprint.2.0.0.yaml"
        gpu_blueprint = tmp_path / "gpu_blueprint.yaml"
        gpu_blueprint.write_text(
            gpu_template.read_text().replace(
                "working_dir: .", f"working_dir: {tmp_path}"
            )
        )
        wp = self.build(
            Path(single_step_workplan.steps[0].blueprint_path),
            child=Step(
                name="child", application="ucla_roms_gpu", blueprint=gpu_blueprint
            ),
        )
        assert {s.application for s in wp.steps if s.name.startswith("child")} == {
            "ucla_roms_gpu"
        }

        transformed, problems = await deep_check(wp, None, mock.Mock())

        assert problems == []
        assert transformed is not None

    async def test_array_chains(self, single_step_workplan: Workplan) -> None:
        wp = self.build(
            Path(single_step_workplan.steps[0].blueprint_path),
            chain_submission="array",
        )

        transformed, problems = await deep_check(wp, None, mock.Mock())
        assert problems == []
        assert transformed is not None
        chains, chain_problems = find_array_chains(transformed.steps)

        assert chain_problems == []
        members = [chain.members for chain in chains]
        assert ("child-01", "child-02", "child-03") in members
        # the tail continues from the last `out_up` chunk, so they form one chain
        assert (
            "out_up-01",
            "out_up-02",
            "out_up-03",
            "out_tail-01",
            "out_tail-02",
        ) in members
