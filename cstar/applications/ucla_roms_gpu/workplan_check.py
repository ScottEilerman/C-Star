"""Check a planned GPU run against the limits roms-marbl-gpu stops on.

The model finds these only once it runs, after the build and the queue: a feature it
does not have, an output stream whose files do not divide the restart period, more
tracers than it advects, an output record with more variables
than its writer holds, a tile too large to write its restart, more forcing files than it
reads, and carbonate sensitivities that do not span the run. The first four follow from
the namelist (:func:`namelist_problems`); the others also need the run window and what
other steps write, so they are checked against the workplan (:func:`workplan_findings`).
"""

import typing as t
from collections.abc import Mapping
from datetime import timedelta
from functools import partial

from cstar.applications.core import EmittedRun, StepFindings
from cstar.applications.ucla_roms.planned_run import (
    EPOCH,
    FORCING_KINDS,
    InvalidNamelistError,
    PlannedRun,
    PlannedRuns,
    PlanUnknownError,
    blueprint_settings,
    generated_files,
    planned_date,
)
from cstar.applications.ucla_roms_gpu.models import (
    APP_NAME,
    TilingParameterSet,
    UclaRomsGpuBlueprint,
)
from cstar.orchestration.models import DeferredBlueprintRef
from cstar.orchestration.orchestration import LiveWorkplan
from cstar.roms.forcing_window import FileTimes, files_in_window
from cstar.roms.namelist import (
    RomsNamelistBase,
    TracerAdvectionSettings,
    tracer_advection_problems,
)
from cstar.roms.precheck import (
    GPU_MAX_FORCING_FILES,
    NamelistConsistencyError,
    check_gpu_array_sizes,
    check_gpu_features,
    check_gpu_record_sizes,
    check_gpu_restart_size,
    check_gpu_tracer_count,
    check_output_streams_divide_rst,
)
from cstar.roms.source_coverage import (
    READ_ORDER_REMEDY,
    date_after,
    gap_problems,
    order_problems,
    span_problems,
)

_FEATURES: t.Final = "the features it switches on"
_TRACERS: t.Final = "the number of its passive tracers"
_RECORDS: t.Final = "the size of its output records"
_RESTART: t.Final = "the size of its restart"
_FILES: t.Final = "the number of forcing files"
"""What each check of the namelist is called when it could not be made."""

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


def tracer_problems(settings: _Settings, schema: type[RomsNamelistBase]) -> list[str]:
    """Say when a run has more passive tracers than the GPU model advects.

    Parameters
    ----------
    settings : Mapping[str, Mapping[str, Any]]
        Every value the run's namelist will hold, by group.
    schema : type[RomsNamelistBase]
        The namelist schema of the pinned model release. The tracers of a release
        that reads ``cppdefs.opt`` (v0.1.3-beta) are not counted, and pass.

    Returns
    -------
    list[str]
    """
    if schema.reads_cppdefs_opt:
        return []
    return _refusals(lambda: check_gpu_tracer_count(settings))


_STREAM_GROUPS: t.Final = (
    "basic_output_settings",
    "bgc_settings",
    "cdr_output_settings",
    "cdr_lite_output_settings",
    "cdr_gas_exch_output_settings",
    "random_output_settings",
    "sponge_tune_settings",
    "upscale_settings",
    "extract_data_settings",
)
"""The namelist groups of the output streams roms-marbl-gpu 0.2.0 has; the other
streams C-Star knows are features it refuses."""


def output_stream_problems(
    settings: _Settings, schema: type[RomsNamelistBase]
) -> list[str]:
    """Say when the files of an output stream do not divide the restart period.

    From 0.2.0 roms-marbl-gpu stops at start-up on any stream it writes; the
    sponge tuning output it ignores with ``apply_sponge_tune`` off is refused by
    C-Star's launch. ``v0.1.3-beta`` makes no such check: its history and average
    files are checked for C-Star's launch, and its boundary export is not checked
    here. A stream that is off is never a problem.

    Parameters
    ----------
    settings : Mapping[str, Mapping[str, Any]]
        Every value the run's namelist will hold, by group.
    schema : type[RomsNamelistBase]
        The namelist schema of the pinned model release.

    Returns
    -------
    list[str]
        The message for the first such stream, or nothing.
    """

    def refusals(groups: t.Iterable[str], **words: str) -> list[str]:
        streams = {group: settings.get(group) or {} for group in groups}
        # every switch compiled in: the namelist alone gates a stream
        built = dict.fromkeys(("marbl", "marbl_diags", "cdr_forcing"), True)
        built["upscaling"] = True
        if schema.reads_cppdefs_opt:
            built = {"marbl": True, "upscaling": True}
        return _refusals(
            lambda: check_output_streams_divide_rst(
                streams, built, schema=schema, **words
            )
        )

    launch = "C-Star's launch refuses the run"
    if schema.reads_cppdefs_opt:
        return refusals(("basic_output_settings", "upscale_settings"), stops=launch)

    def on(group: str, key: str) -> bool:
        return bool((settings.get(group) or {}).get(key))

    unread = set()
    if not on("marbl_biogeochemistry_settings", "use_marbl"):
        unread.add("bgc_settings")
    sponge = on("sponge_tune_settings", "apply_sponge_tune")
    if not sponge:
        unread.add("sponge_tune_settings")
    found = refusals(
        (group for group in _STREAM_GROUPS if group not in unread),
        stops="roms-marbl-gpu stops at start-up",
    )
    if found or sponge:
        return found
    # C-Star's launch checks what the model ignores here
    ignored = refusals(("basic_output_settings", "sponge_tune_settings"), stops=launch)
    return [
        f"{problem} roms-marbl-gpu does not write this output with apply_sponge_tune "
        "off, so sponge_tune_settings wrt_sponge: false settles it."
        for problem in ignored
    ]


def namelist_problems(
    settings: _Settings, schema: type[RomsNamelistBase], *, writers: int
) -> list[str]:
    """Name every limit that a run's whole namelist breaks.

    Parameters
    ----------
    settings : Mapping[str, Mapping[str, Any]]
        Every value the run's namelist will hold, by group.
    schema : type[RomsNamelistBase]
        The namelist schema of the pinned model release.
    writers : int
        The run's writer ranks.

    Returns
    -------
    list[str]
    """
    problems = (
        feature_problems(settings, schema)
        + output_stream_problems(settings, schema)
        + tracer_problems(settings, schema)
        + record_problems(settings, schema, writers=writers)
    )
    # one limit can stop two checks: the tracer count stops MPDATA too
    return list(dict.fromkeys(problems))


def restart_problems(
    settings: _Settings,
    schema: type[RomsNamelistBase],
    tiling: TilingParameterSet,
    *,
    grid: str | None,
    seconds: float | None,
    uncounted: str = "",
) -> list[str]:
    """Say when a tile's restart record is larger than the GPU model can write.

    Parameters
    ----------
    settings : Mapping[str, Mapping[str, Any]]
        Every value the run's namelist will hold, by group.
    schema : type[RomsNamelistBase]
        The namelist schema of the pinned model release.
    tiling : TilingParameterSet
        The run's tiles, nodes, and writers.
    grid : str | None
        The location of the grid file; `None` when it is yet to be made.
    seconds : float | None
        How long the run is, in model time; `None` when not known.
    uncounted : str
        Why `settings` does not count every tracer; empty when it does.

    Returns
    -------
    list[str]

    Raises
    ------
    PlanUnknownError
        If it cannot be told: most often because the size of the tiles follows from the
        land mask of a grid file that is not here.
    """
    layout = tiling.layout
    try:
        unknown = check_gpu_restart_size(
            settings,
            schema=schema,
            tiles=(tiling.n_procs_x, tiling.n_procs_y),
            nodes=layout.nodes,
            writers=layout.writers,
            grid=grid,
            seconds=seconds,
            uncounted=uncounted,
        )
    except NamelistConsistencyError as err:
        return [str(err)]
    if unknown:
        raise PlanUnknownError(unknown)
    return []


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
    except InvalidNamelistError as err:
        return [str(err)], []
    except PlanUnknownError as err:
        what = f"{_FEATURES}; {_TRACERS}; {_RECORDS}"
        return [], [_unchecked(what, err)]
    schema = blueprint.namelist_schema
    writers = blueprint.tiling.layout.writers
    warnings = settings_warnings(settings)
    if schema.reads_cppdefs_opt:
        why = (
            f"roms-marbl-gpu {blueprint.code.roms.checkout_target} can set its tracers "
            "in groups C-Star does not read"
        )
        warnings.append(_unchecked(f"{_TRACERS}; {_RECORDS}", why))
    return namelist_problems(settings, schema, writers=writers), warnings


def _unchecked(what: str, why: object) -> str:
    """Word the warning for a limit that could not be checked."""
    return f"Not checked against the GPU model's limits: {what} ({why})."


def _deferred_feature_problems(run: PlannedRun) -> list[str]:
    """Check the features of a step whose blueprint is yet to be written.

    `blueprint_settings` validates a whole namelist, and with it the rules between
    groups; the settings of a deferred step are not whole, so the tracer advection
    rules are asked for here.
    """
    settings = run.settings
    if run.uncounted_tracers:
        # the zeros the counts stand at are not the run's
        param = settings.get("param_settings", {}).items()
        counts = ("nt_cdr_oae", "nt_cdr_dor")
        settings = settings | {
            "param_settings": {k: v for k, v in param if k not in counts}
        }
    problems = feature_problems(settings, run.schema)
    problems += output_stream_problems(settings, run.schema)
    if advection := run.group("tracer_advection_settings"):
        numerics = run.group("numerics_settings")
        problems += tracer_advection_problems(
            TracerAdvectionSettings.model_validate(advection),
            parabolic_splines=bool(numerics.get("parabolic_splines")),
            adv_isoneutral=bool(numerics.get("adv_isoneutral")),
            diag_trc=bool(run.group("diagnostics_settings").get("diag_trc")),
            do_upscale=bool(run.group("upscale_settings").get("do_upscale")),
            n_cdr_lite_tracers=_cdr_lite_tracers(run.settings)
            or int(bool(run.uncounted_tracers)),
        )
    return problems


def _deferred_tracer_problems(run: PlannedRun) -> list[str]:
    """Check the tracer count of a step whose blueprint is yet to be written."""
    # what is counted is a lower bound, so more than the limit is already a problem
    problems = tracer_problems(run.settings, run.schema)
    if not problems and run.uncounted_tracers:
        raise PlanUnknownError(run.uncounted_tracers)
    return problems


def _planned_tiling(run: PlannedRun) -> TilingParameterSet:
    """Return the tiling of a step, which a deferred one may not have yet."""
    if not (tiling := run.blueprint.get("tiling")):
        msg = "the blueprint it will get does not fix the tiling"
        raise PlanUnknownError(msg)
    try:
        return TilingParameterSet.model_validate(tiling)
    except ValueError as err:
        msg = f"its tiling is not valid: {err}"
        raise PlanUnknownError(msg) from err


def _deferred_record_findings(run: PlannedRun) -> tuple[list[str], list[str]]:
    """Check the output records of a step whose blueprint is yet to be written."""
    if run.uncounted_tracers:
        raise PlanUnknownError(run.uncounted_tracers)
    writers = _planned_tiling(run).layout.writers
    return (
        record_problems(run.settings, run.schema, writers=writers),
        settings_warnings(run.settings),
    )


def _named_grid(blueprint: Mapping[str, t.Any]) -> str | None:
    """Return the grid file a run will read: the one its namelist overrides name, else
    the blueprint's. `None` when a producer is yet to make it.
    """
    overrides = blueprint.get("namelist_overrides") or {}
    if named := (overrides.get("grid_settings") or {}).get("grdname"):
        return str(named)
    try:
        return str(blueprint["grid"]["data"][0]["location"])
    except (KeyError, IndexError, TypeError):
        return None


def _planned_restart_problems(run: PlannedRun) -> list[str]:
    """Check the restart of a step, over the run it will make: one that continues
    another starts at that one's last restart, not on its blueprint's start date.
    """
    if not run.group("basic_output_settings").get("wrt_file_rst"):
        return []
    try:
        seconds = run.seconds
    except PlanUnknownError:
        seconds = None
    return restart_problems(
        run.settings,
        run.schema,
        _planned_tiling(run),
        grid=_named_grid(run.blueprint),
        seconds=seconds,
        uncounted=run.uncounted_tracers,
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
    settings, schema = emitted.settings, emitted.namelist_schema
    uncounted = emitted.uncounted_tracers
    unknown = {uncounted: [_TRACERS, _RECORDS]} if uncounted else {}
    dates = emitted.blueprint["runtime_params"]
    window = None
    try:
        window = planned_date(dates["start_date"]), planned_date(dates["end_date"])
    except PlanUnknownError as err:
        unknown.setdefault(str(err), []).append(_FILES)
    problems = tracer_problems(settings, schema)
    if given := emitted.blueprint.get("tiling"):
        tiling = TilingParameterSet.model_validate(given)
        if not uncounted:
            writers = tiling.layout.writers
            problems += record_problems(settings, schema, writers=writers)
        try:
            problems += restart_problems(
                settings,
                schema,
                tiling,
                grid=_named_grid(emitted.blueprint),
                seconds=(window[1] - window[0]).total_seconds() if window else None,
                uncounted=uncounted,
            )
        except PlanUnknownError as err:
            unknown.setdefault(str(err), []).append(_RESTART)
    warnings = [
        f"A step must override this to run the blueprint: {problem}"
        for problem in problems
    ]
    warnings += [_unchecked("; ".join(what), why) for why, what in unknown.items()]
    if window is None:
        return warnings
    start, end = window
    files = sum(generated_files(emitted, kind, start, end)[0] for kind in FORCING_KINDS)
    if files > GPU_MAX_FORCING_FILES:
        warnings.append(
            f"It generates at least {files} forcing files for {start} to {end}, and "
            f"the GPU model reads at most {GPU_MAX_FORCING_FILES} in one run: split "
            "the window over several model steps, each of which reads only the files "
            "of its own dates."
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
        "Shorten the run, or put more records in each file (for `nest-from`, raise "
        "extract_data_settings nrpf_extract in the parent; for "
        "`carbonate-sensitivity-from`, cdr_gas_exch_output_settings nrpf_cdr_gas in "
        "the source)."
    )
    if least > GPU_MAX_FORCING_FILES:
        return [
            f"The GPU model reads at most {GPU_MAX_FORCING_FILES} forcing files in "
            f"one run, and this run ({window}) needs {least}: {listing}. "
            f"{remedy}"
        ], []
    return [], [
        f"This run ({window}) may need up to {most} forcing files "
        f"({listing}), and the GPU model reads at most {GPU_MAX_FORCING_FILES} in "
        f"one run. {remedy}"
    ]


def _reads_sensitivities(run: PlannedRun) -> bool:
    """Whether a run has CDR-LiTE tracers and does not compute their carbonate
    sensitivities itself.
    """
    online = run.group("cdr_lite_settings").get("cdr_online_carbonate_sensitivity")
    has_tracers = bool(run.uncounted_tracers) or _cdr_lite_tracers(run.settings) > 0
    return has_tracers and not online


def _first(problems: list[str]) -> str:
    """Name the first problem and count the others: a file can have a gap a day."""
    more = f" (and {len(problems) - 1} more)" if len(problems) > 1 else ""
    return problems[0] + more


def sensitivity_findings(run: PlannedRun) -> tuple[list[str], list[str]]:
    """Check that a CDR-LiTE step's carbonate sensitivities span its run.

    Parameters
    ----------
    run : PlannedRun
        The planned run.

    Returns
    -------
    tuple[list[str], list[str]]
        The problems, and a warning for a gap in files the blueprint lists itself:
        the model runs across it, and the launch refuses a gap only in what a
        directive gathers.

    Raises
    ------
    PlanUnknownError
        If the window or the sensitivities' times cannot be told.
    """
    try:
        needed = _reads_sensitivities(run)
    except PlanUnknownError:
        # a step that is handed sensitivities is taken to read them
        if not run.has_sensitivity_directive:
            raise
        needed = True
    if not needed:
        return [], []
    if silent := run.silent_sensitivity_sources:
        names = ", ".join(repr(name) for name in silent)
        return [
            f"It takes its carbonate sensitivities from {names}, which writes none: "
            "set cdr_gas_exch_output_settings do_cdr_gas_exch_output: true there."
        ], []
    if (sources := run.sensitivity_sources) is None:
        return [], []
    if not sources:
        if run.lists_forcing:
            msg = "its forcing files may hold them; they are looked for at launch"
            raise PlanUnknownError(msg)
        return [
            "Its CDR-LiTE tracers need carbonate sensitivities, and it is given none. "
            "Add a `carbonate-sensitivity-from` directive naming the runs that write "
            "them, list them under forcing.carbonate_sensitivity, or set "
            "cdr_lite_settings cdr_online_carbonate_sensitivity: true."
        ], []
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
    when = partial(date_after, EPOCH)
    gaps = gap_problems(given, start, end, when=when)
    warnings = []
    if gaps and not run.has_sensitivity_directive:
        warnings.append(
            f"The carbonate sensitivity files it lists have {_first(gaps)}. The model "
            "interpolates across a gap: check that no file or record is missing."
        )
        gaps = []
    remedy = (
        "Add the source runs that hold the missing time, or change the step's window."
    )
    problems = gaps + span_problems(given, start, end, when=when)
    if not problems:
        problems = order_problems(given, start, end, when=when)
        remedy = READ_ORDER_REMEDY
    if not problems:
        return [], warnings
    return [
        f"The carbonate sensitivities do not cover its run ({run.start} to "
        f"{run.end}): {_first(problems)}. {remedy}"
    ], warnings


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
            (_FILES, forcing_file_findings),
            ("the period of its carbonate sensitivities", sensitivity_findings),
        ]
        if isinstance(step.blueprint_path, DeferredBlueprintRef):
            checks += [
                (
                    _FEATURES,
                    lambda planned: (_deferred_feature_problems(planned), []),
                ),
                (
                    _TRACERS,
                    lambda planned: (_deferred_tracer_problems(planned), []),
                ),
                (_RECORDS, _deferred_record_findings),
            ]
        checks.append(
            (_RESTART, lambda planned: (_planned_restart_problems(planned), []))
        )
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
            # one limit can stop two checks: the tracer count stops MPDATA too
            unique = tuple(dict.fromkeys(problems))
            findings.append(StepFindings(step.name, unique, tuple(warnings)))
    return findings
