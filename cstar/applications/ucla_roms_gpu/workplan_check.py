"""Check a planned GPU run against the limits roms-marbl-gpu stops on.

The model finds these only once it runs, after the build and the queue: an output
record with more variables than its writer holds, a feature it does not have, more
forcing files than it reads, and carbonate sensitivities that do not span the run.
The first two follow from the namelist (:func:`feature_problems`, :func:`record_problems`); the others also
need the run window and what other steps write, so they are checked against the
workplan (:func:`workplan_findings`).
"""

import math
import typing as t
from collections.abc import Mapping, Sequence
from datetime import timedelta

from cstar.applications.core import EmittedRun, StepFindings
from cstar.applications.ucla_roms.planned_run import (
    EPOCH,
    FORCING_KINDS,
    PlannedRun,
    PlannedRuns,
    PlanUnknownError,
    blueprint_settings,
    generated_files,
)
from cstar.applications.ucla_roms_gpu.models import (
    APP_NAME,
    TilingParameterSet,
    UclaRomsGpuBlueprint,
)
from cstar.base.utils import coerce_datetime
from cstar.orchestration.models import DeferredBlueprintRef
from cstar.orchestration.orchestration import LiveWorkplan
from cstar.roms.forcing_window import FileTimes, files_in_window
from cstar.roms.namelist import RomsNamelistBase
from cstar.roms.precheck import (
    GPU_MAX_FORCING_FILES,
    NamelistConsistencyError,
    check_gpu_array_sizes,
    check_gpu_features,
    check_gpu_record_sizes,
)
from cstar.roms.source_coverage import (
    SourceRecords,
    coverage_problems,
    date_after,
)

_LAUNCH_KEYS: t.Final = {
    "grid_settings": "grdname",
    "initial_conditions": "inifile",
    "forcing_files": "frcfiles",
}
"""The namelist keys C-Star fills in when it launches the model, by group: what a
planned namelist holds for them says nothing about the run."""

_Settings: t.TypeAlias = Mapping[str, Mapping[str, t.Any]]


def _refusals(*checks: t.Callable[[], None]) -> list[str]:
    """Run namelist checks and return what each refuses."""
    problems = []
    for check in checks:
        try:
            check()
        except NamelistConsistencyError as err:
            problems.append(str(err))
    return problems


def feature_problems(settings: _Settings, schema: type[RomsNamelistBase]) -> list[str]:
    """Name the settings the GPU model stops on at start-up.

    Parameters
    ----------
    settings : Mapping[str, Mapping[str, Any]]
        Every value the run's namelist will hold, by group.
    schema : type[RomsNamelistBase]
        The namelist schema of the pinned model release.

    Returns
    -------
    list[str]
    """
    planned = {
        group: {k: v for k, v in values.items() if k != _LAUNCH_KEYS.get(group)}
        for group, values in settings.items()
    }
    return _refusals(
        lambda: check_gpu_features(planned, schema),
        lambda: check_gpu_array_sizes(planned),
    )


def record_problems(
    settings: _Settings, schema: type[RomsNamelistBase], *, writers: int
) -> list[str]:
    """Name the output records that hold more variables than the GPU model writes.

    Parameters
    ----------
    settings : Mapping[str, Mapping[str, Any]]
        Every value the run's namelist will hold, by group.
    schema : type[RomsNamelistBase]
        The namelist schema of the pinned model release. The records of a release
        that reads ``cppdefs.opt`` (v0.1.3-beta) are not known, and pass.
    writers : int
        The run's writer ranks.

    Returns
    -------
    list[str]
    """
    if schema.reads_cppdefs_opt:
        return []
    return _refusals(lambda: check_gpu_record_sizes(settings, writers=writers))


def _cdr_lite_tracers(settings: _Settings) -> int:
    """Count the CDR-LiTE tracers a namelist asks for."""
    param = settings.get("param_settings") or {}
    return 2 * (param.get("nt_cdr_oae") or 0) + (param.get("nt_cdr_dor") or 0)


def settings_warnings(settings: _Settings) -> list[str]:
    """Name what in a run's namelist is legal and probably unintended.

    Parameters
    ----------
    settings : Mapping[str, Mapping[str, Any]]
        Every value the run's namelist will hold, by group.

    Returns
    -------
    list[str]
        A message when the history output holds every CDR-LiTE tracer in 3-D.
    """
    tracers = _cdr_lite_tracers(settings)
    history = (settings.get("basic_output_settings") or {}).get("wrt_file_his")
    if not (
        tracers
        and history
        and (settings.get("ts_output_settings") or {}).get("wrt_passive")
    ):
        return []
    return [
        f"The history output holds all {tracers} CDR-LiTE tracers in 3-D, because "
        "ts_output_settings wrt_passive is on (the default). If the CDR-LiTE output "
        "(_cdrtrc) is enough, set namelist_overrides: ts_output_settings: "
        "wrt_passive: false."
    ]


def blueprint_findings(blueprint: UclaRomsGpuBlueprint) -> tuple[list[str], list[str]]:
    """Check a blueprint's own namelist.

    Parameters
    ----------
    blueprint : UclaRomsGpuBlueprint
        The blueprint, its overrides applied.

    Returns
    -------
    tuple[list[str], list[str]]
        The problems and the warnings. A namelist that cannot be read here is a
        warning: the same checks run when the step starts.
    """
    try:
        settings = blueprint_settings(blueprint)
    except PlanUnknownError as err:
        what = "the features it switches on; the size of its output records"
        return [], [_unchecked(what, err)]
    schema = blueprint.namelist_schema
    writers = blueprint.tiling.layout.writers
    return (
        feature_problems(settings, schema)
        + record_problems(settings, schema, writers=writers),
        settings_warnings(settings),
    )


def _unchecked(what: str, why: object) -> str:
    """Word the warning for a limit that could not be checked."""
    return f"Not checked against the GPU model's limits: {what} ({why})."


def _deferred_record_findings(run: PlannedRun) -> tuple[list[str], list[str]]:
    """Check the output records of a step whose blueprint is yet to be written."""
    if run.uncounted_tracers:
        raise PlanUnknownError(run.uncounted_tracers)
    if not (tiling := run.blueprint.get("tiling")):
        msg = "the blueprint it will get does not fix the tiling"
        raise PlanUnknownError(msg)
    try:
        writers = TilingParameterSet.model_validate(tiling).layout.writers
    except ValueError as err:
        msg = f"its tiling is not valid: {err}"
        raise PlanUnknownError(msg) from err
    return (
        record_problems(run.settings, run.schema, writers=writers),
        settings_warnings(run.settings),
    )


def emitted_run_warnings(emitted: EmittedRun) -> list[str]:
    """Name the limits a GPU run would break if it took an emitted blueprint as is.

    Only warnings: the steps that take the blueprint may override its settings and
    shorten its window, and are checked themselves (:func:`workplan_findings`).

    Parameters
    ----------
    emitted : EmittedRun
        The run the producer will emit.

    Returns
    -------
    list[str]
    """
    warnings: list[str] = []
    if (tiling := emitted.blueprint.get("tiling")) and not emitted.uncounted_tracers:
        writers = TilingParameterSet.model_validate(tiling).layout.writers
        warnings += [
            f"A step must override this to run the blueprint: {problem}"
            for problem in record_problems(
                emitted.settings, emitted.namelist_schema, writers=writers
            )
        ]
    start, end = (
        coerce_datetime(emitted.blueprint["runtime_params"][key])
        for key in ("start_date", "end_date")
    )
    files = sum(generated_files(emitted, kind, start, end)[0] for kind in FORCING_KINDS)
    if files > GPU_MAX_FORCING_FILES:
        warnings.append(
            f"It generates at least {files} forcing files for {start} to {end}. The "
            f"GPU model reads at most {GPU_MAX_FORCING_FILES} in one run, and Forge "
            "refuses the whole list when it configures the build, after generating "
            "it: split the window over several Forge steps."
        )
    return warnings


def forcing_file_findings(run: PlannedRun) -> tuple[list[str], list[str]]:
    """Check how many forcing files a step reads.

    Parameters
    ----------
    run : PlannedRun
        The planned run.

    Returns
    -------
    tuple[list[str], list[str]]
        A problem when the files the step is certain to read exceed the limit; a
        warning when only those it may read do.

    Raises
    ------
    PlanUnknownError
        If the files cannot be counted.
    """
    counts = run.forcing_counts(read_files=False)
    if sum(count.most for count in counts) <= GPU_MAX_FORCING_FILES:
        return [], []
    counts = run.forcing_counts(read_files=True)
    least = sum(count.least for count in counts)
    most = sum(count.most for count in counts)
    if most <= GPU_MAX_FORCING_FILES:
        return [], []
    listing = ", ".join(
        f"{c.most} {c.kind}" if c.least == c.most else f"{c.least} to {c.most} {c.kind}"
        for c in counts
    )
    window = f"{run.start} to {run.end}"
    remedy = (
        "Shorten the step, or put more records in each file (for `nest-from`, raise "
        "extract_data_settings nrpf_extract in the parent; for "
        "`carbonate-sensitivity-from`, cdr_gas_exch_output_settings nrpf_cdr_gas in "
        "the source)."
    )
    if least > GPU_MAX_FORCING_FILES:
        return [
            f"The GPU model reads at most {GPU_MAX_FORCING_FILES} forcing files in "
            f"one run, and this step's window ({window}) needs {least}: {listing}. "
            f"{remedy}"
        ], []
    return [], [
        f"This step's window ({window}) may need up to {most} forcing files "
        f"({listing}), and the GPU model reads at most {GPU_MAX_FORCING_FILES} in "
        f"one run. {remedy}"
    ]


def _records_read(sources: Sequence[SourceRecords]) -> list[SourceRecords]:
    """The records the GPU model keeps of files it is given in this order.

    It skips a record that is not later than the last one it kept (``bind_series``
    in ``src/host/frc_io.F90``), so an earlier period listed later is lost.
    """
    kept: list[SourceRecords] = []
    last = -math.inf
    for source in sources:
        later = source.later_than(last)
        if later.times:
            kept.append(later)
            last = max(later.times)
    return kept


def _reads_sensitivities(run: PlannedRun) -> bool:
    """Whether a run has CDR-LiTE tracers and does not compute their carbonate
    sensitivities itself.
    """
    online = run.group("cdr_lite_settings").get("cdr_online_carbonate_sensitivity")
    has_tracers = bool(run.uncounted_tracers) or _cdr_lite_tracers(run.settings) > 0
    return has_tracers and not online


def sensitivity_problems(run: PlannedRun) -> list[str]:
    """Check that a CDR-LiTE step's carbonate sensitivities span its run.

    Parameters
    ----------
    run : PlannedRun
        The planned run.

    Returns
    -------
    list[str]

    Raises
    ------
    PlanUnknownError
        If the window or the sensitivities' times cannot be told.
    """
    try:
        needed = _reads_sensitivities(run)
    except PlanUnknownError:
        # a step that is handed sensitivities is taken to read them
        if not run.takes_sensitivities_from_steps:
            raise
        needed = True
    if not needed:
        return []
    if silent := run.silent_sensitivity_sources:
        names = ", ".join(repr(name) for name in silent)
        return [
            f"It takes its carbonate sensitivities from {names}, which writes none: "
            "set cdr_gas_exch_output_settings do_cdr_gas_exch_output: true there."
        ]
    if (sources := run.sensitivity_sources) is None:
        return []
    if not sources:
        if run.lists_forcing:
            msg = "its forcing files may hold them; they are looked for at launch"
            raise PlanUnknownError(msg)
        return [
            "Its CDR-LiTE tracers need carbonate sensitivities, and it is given none. "
            "Add a `carbonate-sensitivity-from` directive naming the runs that write "
            "them, list them under forcing.carbonate_sensitivity, or set "
            "cdr_lite_settings cdr_online_carbonate_sensitivity: true."
        ]
    # C-Star gives the run only the sources with records its window needs
    spans = [
        FileTimes(
            variables=frozenset({"sensitivity"}),
            raw_spans={"time": (min(source.times), max(source.times))},
            reference=EPOCH,
            cyclic=False,
        )
        for source in sources
    ]
    in_window = files_in_window(spans, run.start, run.end)
    given = [
        source for source, needed in zip(sources, in_window, strict=True) if needed
    ]
    start, end = ((time - EPOCH) / timedelta(days=1) for time in (run.start, run.end))

    def gaps_in(records: Sequence[SourceRecords]) -> list[str]:
        return coverage_problems(
            records, start, end, when=lambda days: date_after(EPOCH, days)
        )

    if not (gaps := gaps_in(_records_read(given))):
        return []
    if not gaps_in(given):
        remedy = (
            "The sources cover the run, but not in the order listed, and the GPU "
            "model skips a record earlier than one it has read: list them in time "
            "order."
        )
    else:
        remedy = (
            "Add the source runs that hold the missing time, or change the step's "
            "window."
        )
    return [
        f"The carbonate sensitivities do not cover its run ({run.start} to "
        f"{run.end}): {'; '.join(gaps)}. {remedy}"
    ]


def workplan_findings(workplan: LiveWorkplan) -> list[StepFindings]:
    """Check every GPU step of a workplan.

    A step with its own blueprint has had its namelist checked already
    (`blueprint_findings`); a deferred step's is checked here, on what its producer
    will emit.

    Parameters
    ----------
    workplan : LiveWorkplan
        The transformed workplan.

    Returns
    -------
    list[StepFindings]
        One entry per step with a problem or a warning.
    """
    runs = PlannedRuns(workplan)
    findings = []
    for step in workplan.steps:
        if step.application != APP_NAME:
            continue
        run = runs.get(step.name)
        problems: list[str] = []
        warnings: list[str] = []
        unknown: dict[str, list[str]] = {}

        checks: list[
            tuple[str, t.Callable[[PlannedRun], tuple[list[str], list[str]]]]
        ] = [
            ("the number of forcing files", forcing_file_findings),
            (
                "the period of its carbonate sensitivities",
                lambda planned: (sensitivity_problems(planned), []),
            ),
        ]
        if isinstance(step.blueprint_path, DeferredBlueprintRef):
            checks += [
                (
                    "the features it switches on",
                    lambda planned: (
                        feature_problems(planned.settings, planned.schema),
                        [],
                    ),
                ),
                ("the size of its output records", _deferred_record_findings),
            ]
        for what, check in checks:
            try:
                found, noted = check(run)
            except PlanUnknownError as err:
                unknown.setdefault(str(err), []).append(what)
            else:
                problems += found
                warnings += noted
        if unknown:
            warnings.append(
                " ".join(
                    _unchecked("; ".join(what), why) for why, what in unknown.items()
                )
            )
        if problems or warnings:
            findings.append(StepFindings(step.name, tuple(problems), tuple(warnings)))
    return findings
