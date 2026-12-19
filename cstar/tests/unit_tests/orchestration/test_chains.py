import typing as t
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from cstar.orchestration.chains import (
    ArrayChain,
    chain_problems,
    find_array_chains,
    split_reused,
)
from cstar.orchestration.launch.common import stranded_message
from cstar.orchestration.launch.local import LocalLauncher
from cstar.orchestration.launch.pbs import PBSLauncher
from cstar.orchestration.launch.slurm import SlurmLauncher
from cstar.orchestration.models import Step, Workplan
from cstar.orchestration.patterns import chunk_steps
from cstar.orchestration.transforms import WorkplanTransformer

ARRAY = {"chain_submission": "array"}


def step(
    name: str,
    *deps: str,
    app: str = "hello_world",
    flag: bool = True,
    **scheduler: t.Any,
) -> Step:
    """Build a step whose scheduler overrides are already merged."""
    spec = {**scheduler, **(ARRAY if flag else {})}
    return Step(
        name=name,
        application=app,
        blueprint=f"/path/{name}.yaml",
        depends_on=list(deps),
        compute_overrides={"scheduler": spec} if spec else {},
    )


def test_a_flagged_chain_is_found() -> None:
    chains, problems = find_array_chains([step("a"), step("b", "a"), step("c", "b")])

    assert chains == [ArrayChain(("a", "b", "c"))]
    assert chains[0].head == "a"
    assert problems == []


def test_a_hello_world_chain_without_directives_is_found() -> None:
    steps = [
        step("h-1", queue_name="debug"),
        step("h-2", "h-1", queue_name="debug", max_walltime="00:10:00"),
        step("h-3", "h-2", queue_name="debug"),
    ]

    chains, problems = find_array_chains(steps)

    assert [c.members for c in chains] == [("h-1", "h-2", "h-3")]
    assert problems == []


def test_a_lone_flagged_step_is_no_chain() -> None:
    assert find_array_chains([step("a")]) == ([], [])


def test_unflagged_steps_are_no_chain() -> None:
    steps = [step("a", flag=False), step("b", "a", flag=False)]

    assert find_array_chains(steps) == ([], [])


def test_the_head_may_depend_on_other_steps() -> None:
    steps = [
        step("forge", app="forge", flag=False),
        step("a", "forge"),
        step("b", "a"),
    ]

    chains, problems = find_array_chains(steps)

    assert [c.members for c in chains] == [("a", "b")]
    assert problems == []


def test_an_external_dependency_does_not_make_a_head_a_link() -> None:
    chains, problems = find_array_chains([step("a", "up@other"), step("b", "a")])

    assert [c.members for c in chains] == [("a", "b")]
    assert problems == []


def test_two_chains_are_found_separately() -> None:
    steps = [step("a"), step("b", "a"), step("x"), step("y", "x")]

    chains, _ = find_array_chains(steps)

    assert [c.members for c in chains] == [("a", "b"), ("x", "y")]


def test_a_segment_with_another_dependency_is_a_problem() -> None:
    steps = [step("a"), step("other", flag=False), step("b", "a", "other")]

    chains, problems = find_array_chains(steps)

    assert chains == []
    assert len(problems) == 1
    assert "'b'" in problems[0] and "a, other" in problems[0]
    assert "linear chain" in problems[0]


def test_a_segment_may_repeat_a_dependency_already_upstream() -> None:
    """Verify a segment listing a step upstream of the one before it still chains."""
    steps = [
        step("p1"),
        step("p2", "p1"),
        step("c1", "p2", "p1"),
        step("c2", "c1"),
    ]

    chains, problems = find_array_chains(steps)

    assert [c.members for c in chains] == [("p1", "p2", "c1", "c2")]
    assert problems == []


def test_a_producer_listed_on_every_segment_is_one_chain() -> None:
    """Verify the head's dependency repeated on every later segment adds no fork."""
    steps = [
        step("forge", app="forge", flag=False),
        step("a", "forge"),
        step("b", "a", "forge"),
        step("c", "forge", "b"),
    ]

    chains, problems = find_array_chains(steps)

    assert [c.members for c in chains] == [("a", "b", "c")]
    assert problems == []


def test_a_repeated_external_dependency_is_one_chain() -> None:
    """Verify an external dependency of the head may be repeated on a segment."""
    steps = [step("a", "up@other"), step("b", "a", "up@other")]

    chains, problems = find_array_chains(steps)

    assert [c.members for c in chains] == [("a", "b")]
    assert problems == []


def test_an_external_dependency_not_upstream_is_a_problem() -> None:
    """Verify an external dependency the step before lacks breaks the chain."""
    steps = [step("a"), step("b", "a", "up@other")]

    chains, problems = find_array_chains(steps)

    assert chains == []
    assert len(problems) == 1
    assert "'b'" in problems[0] and "a, up@other" in problems[0]


def test_interleaved_chains_are_a_problem() -> None:
    """Verify a segment depending on two flagged steps neither upstream of the other."""
    steps = [
        step("p1"),
        step("p2", "p1"),
        step("c1"),
        step("c2", "c1", "p2"),
    ]

    chains, problems = find_array_chains(steps)

    assert [c.members for c in chains] == [("p1", "p2")]
    assert len(problems) == 1
    assert "'c2'" in problems[0] and "c1, p2" in problems[0]


def test_a_fork_is_a_problem() -> None:
    steps = [step("a"), step("b", "a"), step("c", "a")]

    chains, problems = find_array_chains(steps)

    assert chains == []
    assert len(problems) == 1
    assert "'b', 'c'" in problems[0] and "'a'" in problems[0]


def test_a_plain_step_feeding_a_flagged_chain_is_no_member() -> None:
    """A spin-up submitted as a plain job may lead into a chain of array segments."""
    steps = [
        step("spin", flag=False, num_cpus=4),
        step("a", "spin", num_cpus=8),
        step("b", "a", num_cpus=8),
    ]

    chains, problems = find_array_chains(steps)

    assert [c.members for c in chains] == [("a", "b")]
    assert problems == []


def test_a_plain_step_after_a_flagged_chain_is_no_member() -> None:
    steps = [step("a"), step("b", "a"), step("after", "b", flag=False)]

    chains, problems = find_array_chains(steps)

    assert [c.members for c in chains] == [("a", "b")]
    assert problems == []


def test_a_flag_on_only_some_consecutive_steps_makes_a_shorter_chain() -> None:
    steps = [step("a", flag=False), step("b", "a"), step("c", "b")]

    chains, problems = find_array_chains(steps)

    assert [c.members for c in chains] == [("b", "c")]
    assert problems == []


def test_members_with_different_scheduler_settings_are_a_problem() -> None:
    steps = [step("a", num_cpus=4), step("b", "a", num_cpus=8)]

    chains, problems = find_array_chains(steps)

    assert len(chains) == 1
    assert len(problems) == 1
    assert "scheduler num_cpus" in problems[0] and "'b'" in problems[0]


def test_members_with_different_walltimes_are_fine() -> None:
    steps = [step("a", max_walltime="01:00:00"), step("b", "a", max_walltime="9:00:00")]

    assert find_array_chains(steps)[1] == []


def test_members_with_different_applications_are_a_problem() -> None:
    steps = [step("a"), step("b", "a", app="roms_marbl")]

    chains, problems = find_array_chains(steps)

    assert len(chains) == 1
    assert len(problems) == 1
    assert "application" in problems[0]


def test_a_chain_from_chunk_steps_is_one_chain() -> None:
    base = Step(name="run", application="hello_world", blueprint="/path/h.yaml")
    windows = [(datetime(2023, 1, d), datetime(2023, 1, d + 1)) for d in (1, 2, 3)]

    generated = chunk_steps(
        base,
        windows,
        prefix="h",
        walltime="01:00:00",
        chain_directive=False,
        chain_submission="array",
    )

    chains, problems = find_array_chains(generated.steps)
    assert [c.members for c in chains] == [("h-01", "h-02", "h-03")]
    assert problems == []


def test_non_slurm_launcher_is_refused() -> None:
    steps = [step("a"), step("b", "a")]

    assert chain_problems(steps, SlurmLauncher) == []
    for launcher in (PBSLauncher, LocalLauncher):
        problems = chain_problems(steps, launcher)
        assert len(problems) == 1
        assert f"submits job arrays (slurm); {launcher.name} was chosen" in problems[0]


def test_an_unflagged_workplan_has_no_problems_on_any_launcher() -> None:
    assert chain_problems([step("a", flag=False)], PBSLauncher) == []


def _sysmgr_with_limit(limit: int | None, *, known: bool = True) -> MagicMock:
    sysmgr = MagicMock()
    if known:
        sysmgr.scheduler.get_queue.return_value.max_submit_per_user = limit
    else:
        sysmgr.scheduler.get_queue.side_effect = ValueError("no such queue")
    return sysmgr


def test_a_chain_longer_than_the_submit_limit_is_refused() -> None:
    steps = [
        step("a", queue_name="debug"),
        step("b", "a", queue_name="debug"),
        step("c", "b", queue_name="debug"),
    ]

    with patch(
        "cstar.orchestration.chains.get_sysmgr", return_value=_sysmgr_with_limit(2)
    ):
        problems = chain_problems(steps, SlurmLauncher)

    assert problems == [
        "chain 'a'..'c' has 3 segments, more than the 2 jobs queue debug "
        "lets one user submit"
    ]


@pytest.mark.parametrize(
    "sysmgr",
    [
        _sysmgr_with_limit(3),
        _sysmgr_with_limit(None),
        _sysmgr_with_limit(None, known=False),
        MagicMock(scheduler=None),
    ],
    ids=["fits", "no-limit", "unknown-queue", "no-scheduler"],
)
def test_the_submit_limit_is_skipped_when_it_does_not_apply(sysmgr: MagicMock) -> None:
    steps = [
        step("a", queue_name="debug"),
        step("b", "a", queue_name="debug"),
        step("c", "b", queue_name="debug"),
    ]

    with patch("cstar.orchestration.chains.get_sysmgr", return_value=sysmgr):
        assert chain_problems(steps, SlurmLauncher) == []


def _flagged_workplan(bp: Path, *, directives: bool = False) -> Workplan:
    steps = [
        Step(
            name=n,
            application="hello_world",
            blueprint=bp.as_posix(),
            depends_on=deps,
            compute_overrides={"scheduler": ARRAY},
            directives={"not-a-directive": {"k": "v"}}
            if directives and n == "a"
            else {},
        )
        for n, deps in (("a", []), ("b", ["a"]))
    ]
    return Workplan(
        name="array-on-local",
        description="a flagged chain on the local launcher",
        steps=steps,
        compute_environment={"launcher": "local"},
    )


def test_workplan_transformer_reports_chain_problems(
    hello_world_bp_path: Path,
) -> None:
    """Verify `apply` refuses a flagged chain on a launcher that cannot array it."""
    wp = _flagged_workplan(hello_world_bp_path)

    with pytest.raises(ValueError, match=r"1 chain problem\(s\) found") as error:
        WorkplanTransformer(wp).apply()

    assert "submits job arrays" in str(error.value)


def test_directive_problems_are_reported_before_chain_problems(
    hello_world_bp_path: Path,
) -> None:
    """Verify a workplan with both kinds reports the directive problem."""
    wp = _flagged_workplan(hello_world_bp_path, directives=True)

    with pytest.raises(ValueError, match=r"1 directive problem\(s\) found"):
        WorkplanTransformer(wp).apply()


def _deferred_chunk_workplan(bp: Path, *, producer_on_every_segment: bool) -> Workplan:
    """Build a producer and three array segments whose blueprint it writes."""
    producer = Step(name="make-inputs", application="hello_world", blueprint=bp)
    base = Step.model_validate(
        {
            "name": "run",
            "application": "hello_world",
            "blueprint": {"from_step": "make-inputs", "filename": "generated.yaml"},
            "depends_on": ["make-inputs"],
        },
    )
    windows = [(datetime(2023, 1, d), datetime(2023, 1, d + 1)) for d in (1, 2, 3)]
    segments = chunk_steps(
        base,
        windows,
        prefix="h",
        walltime="01:00:00",
        chain_directive=False,
        chain_submission="array",
    ).steps
    if producer_on_every_segment:
        segments = [
            s.model_copy(update={"depends_on": [*s.depends_on, "make-inputs"]})
            if "make-inputs" not in s.depends_on
            else s
            for s in segments
        ]
    return Workplan(
        name="deferred-chunks",
        description="array segments whose blueprint a producer writes",
        steps=[producer, *segments],
        compute_environment={"launcher": "slurm"},
    )


@pytest.mark.parametrize("producer_on_every_segment", [False, True])
def test_a_deferred_array_chain_passes_the_workplan_check(
    hello_world_bp_path: Path, producer_on_every_segment: bool
) -> None:
    """Verify array segments with a deferred blueprint resolve as one chain.

    The producer is listed on the first segment only, as `chunk_steps` writes
    it, or on every segment.
    """
    wp = _deferred_chunk_workplan(
        hello_world_bp_path, producer_on_every_segment=producer_on_every_segment
    )
    sysmgr = _queue_sysmgr(10)

    with (
        patch("cstar.orchestration.chains.get_sysmgr", return_value=sysmgr),
        patch("cstar.orchestration.launch.common.get_sysmgr", return_value=sysmgr),
    ):
        transformed = WorkplanTransformer(wp).apply()

    chains, problems = find_array_chains(transformed.steps)
    assert [c.members for c in chains] == [("h-01", "h-02", "h-03")]
    assert problems == []


def _queue_sysmgr(limit: int, primary: str = "main") -> MagicMock:
    sysmgr = MagicMock()
    sysmgr.scheduler.primary_queue_name = primary
    sysmgr.scheduler.get_queue.return_value.max_submit_per_user = limit
    return sysmgr


def _three_segments() -> list[Step]:
    return [step("a"), step("b", "a"), step("c", "b")]


def test_the_submit_limit_uses_the_queue_the_environment_names(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The queue is the one submission resolves, not only one the workplan names."""
    monkeypatch.setenv("CSTAR_SCHEDULER_QUEUE", "debug")
    sysmgr = _queue_sysmgr(2)

    with (
        patch("cstar.orchestration.chains.get_sysmgr", return_value=sysmgr),
        patch("cstar.orchestration.launch.common.get_sysmgr", return_value=sysmgr),
    ):
        problems = chain_problems(_three_segments(), SlurmLauncher)

    sysmgr.scheduler.get_queue.assert_called_once_with("debug")
    assert len(problems) == 1
    assert "more than the 2 jobs queue debug" in problems[0]


def test_the_submit_limit_uses_the_systems_primary_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("CSTAR_SCHEDULER_QUEUE", raising=False)
    sysmgr = _queue_sysmgr(2, primary="main")

    with (
        patch("cstar.orchestration.chains.get_sysmgr", return_value=sysmgr),
        patch("cstar.orchestration.launch.common.get_sysmgr", return_value=sysmgr),
    ):
        problems = chain_problems(_three_segments(), SlurmLauncher)

    sysmgr.scheduler.get_queue.assert_called_once_with("main")
    assert "more than the 2 jobs queue main" in problems[0]


def test_a_queue_in_the_workplan_beats_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CSTAR_SCHEDULER_QUEUE", "debug")
    sysmgr = _queue_sysmgr(2)
    steps = [
        step(n, *d, queue_name="long") for n, d in (("a", ()), ("b", "a"), ("c", "b"))
    ]

    with (
        patch("cstar.orchestration.chains.get_sysmgr", return_value=sysmgr),
        patch("cstar.orchestration.launch.common.get_sysmgr", return_value=sysmgr),
    ):
        chain_problems(steps, SlurmLauncher)

    sysmgr.scheduler.get_queue.assert_called_once_with("long")


def test_split_reused_keeps_the_leading_settled_segments() -> None:
    assert split_reused(["a", "b", "c"], [True, False, False]) == (1, [])
    assert split_reused(["a", "b", "c"], [True, True, True]) == (3, [])
    assert split_reused(["a", "b", "c"], [False, False, False]) == (0, [])


def test_split_reused_names_a_settled_segment_inside_the_tail() -> None:
    assert split_reused(["a", "b", "c", "d"], [False, True, False, True]) == (
        0,
        ["b", "d"],
    )
    assert "'b' of chain 'a'" in stranded_message("a", "b")
    assert "--clobber" in stranded_message("a", "b")


def test_the_branches_of_a_fork_each_start_their_own_chain() -> None:
    steps = [
        step("a"),
        step("b", "a"),
        step("c", "a"),
        step("b2", "b"),
        step("c2", "c"),
    ]

    chains, problems = find_array_chains(steps)

    assert [c.members for c in chains] == [("b", "b2"), ("c", "c2")]
    assert len(problems) == 1
    assert "'b', 'c'" in problems[0]


def test_effective_queue_without_a_scheduler_is_empty_when_none_is_named(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("CSTAR_SCHEDULER_QUEUE", raising=False)
    sysmgr = MagicMock(scheduler=None)

    with patch("cstar.orchestration.launch.common.get_sysmgr", return_value=sysmgr):
        assert SlurmLauncher.effective_queue(step("a")) == ""
