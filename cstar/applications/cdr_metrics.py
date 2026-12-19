"""Compute CDR (carbon dioxide removal) metrics from the `_cdr` output of
UCLA-ROMS runs with MARBL.

The application reads the `_cdr` output (``<root>_cdr.<YYYYMMDDHHMMSS>.nc``) of
one or more UCLA-ROMS runs with MARBL, computes the CDR metrics with roms-tools'
``compute_cdr_metrics``, and writes the resulting time series and figures to
``<working_dir>/output``:

- ``cdr_metrics.nc``: the time series (uptake efficiencies, cumulative
  uptake in tonnes CO2, averaging window length). For nested domains, the
  combined series and each domain's uptake. For a domain with a budget, also
  its carbon budget in mol (see below).
- ``cdr_metrics.png``: roms-tools' "CO2 uptake and CDR efficiency" figure.
- ``cdr_domains.png``: for nested domains, a map of the domain outlines.

The step records the time series as an ``analysis`` product (role
``cdr_metrics``) and the images as ``figure`` products.

A run may be split into segments (e.g. chained with ``continue-from``), each
writing its own `_cdr` files; the application stitches them along time. With
ucla-roms (observed on 0.10.1 and 0.11.0) the averaged air-sea flux diagnostics
written after a restart differ from an uninterrupted run's, so only the
DIC-difference metrics of a segmented run reproduce the unsegmented run exactly.
The blueprint maps a domain name to the domain's ROMS grid file and the ordered
sources of its `_cdr` output::

    application: cdr_metrics
    name: wio-cdr-metrics
    description: CDR metrics for the western Indian Ocean release.
    domains:
      wio:
        grid:
          location: input/wio_grid.nc
        sources:
          - location: runs/segment-01/output
          - location: runs/segment-02/output

``domains`` is a mapping, not a list, so that an inline workplan step can set
it through its ``blueprint_overrides``, which do not accept a top-level list
of mappings.

Each source is a directory or a single `_cdr` file. A step's ``output``
directory reads the `_cdr` files the step's record lists in it; a directory
without such a record is searched recursively. The first source must hold the
segment containing the release, because the cumulative sums start at the first
record. Records are sorted by time after loading, and a gap or overlap between
the averaging windows of consecutive records is an error. In a workplan, a
source can be a ``{{output_dir: <step>}}`` placeholder naming the producing step.

A nested (upscaled) experiment lists the domains child first. The child holds
the release; each parent receives the child's boundary perturbation as its
source and has ``source_role: transfer``::

    domains:
      child:
        grid:
          location: input/child_grid.nc
        sources:
          - location: runs/child/output
      parent:
        source_role: transfer
        grid:
          location: input/parent_grid.nc
        sources:
          - location: runs/parent/output

The domains are combined with roms-tools' ``UpscaledCDR`` (uptake summed over
the domains, efficiency normalised by the release domains' cumulative source),
which also writes ``cdr_domains.png``. Every domain must be a MARBL run writing
`_cdr` output: a CDR-lite parent (which writes `_cdrtrc`) cannot be analysed.

A domain can also ask for its alkalinity and DIC budget: the change in the
anomaly inventory against the release, the air-sea uptake and the export through
the open boundaries. ``boundary_sources`` gives the sources of the domain's
`_uscl` output (``<root>_uscl.<YYYYMMDDHHMMSS>.nc``, written with
``upscale_settings.do_upscale``), read like ``sources``; ``region_mask`` is an
optional netCDF file of 0/1 masks on the domain's grid, one data variable per
region, which adds the budget per region::

    domains:
      child:
        grid:
          location: input/child_grid.nc
        sources:
          - location: runs/child/output
        boundary_sources:
          - location: runs/child/output
        region_mask:
          location: input/regions.nc

The run must also write ``hALK``, ``hALK_ALT_CO2``, ``ALK_ALT_source`` and
``DIC_ALT_source`` to `_cdr` output, and the `_cdr` output period must be a whole
multiple of the `_uscl` period. The budget variables (``cdr_ALK_export`` over
``boundary``, ``cdr_ALK_budget_residual``, ...) are those of roms-tools'
``compute_cdr_metrics``; with several domains each is named
``<domain>_<name>`` over ``<domain>_boundary`` or ``<domain>_region``. This needs
a roms-tools that computes the budget, which is checked before anything is read.
"""

import contextlib
import functools
import typing as t
import warnings
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path

import numpy as np
from pydantic import Field, field_validator

from cstar.applications.core import (
    ApplicationDefinition,
    ArtifactKind,
    ArtifactSpec,
    RunnerResult,
    register_application,
)
from cstar.base.exceptions import CstarError
from cstar.base.log import get_logger
from cstar.base.utils import lazy_import
from cstar.entrypoint.runner import BlueprintRunner
from cstar.execution.file_system import JobFileSystemManager
from cstar.execution.handler import ExecutionStatus
from cstar.orchestration.manifest import recorded_files_in, require_recorded_files
from cstar.orchestration.models import (
    Blueprint,
    ConfiguredBaseModel,
    PathLocation,
    RequiredString,
)
from cstar.roms.outputs import CdrOutputFile, TimestampedOutputFile, UpscalingFile

if t.TYPE_CHECKING:
    from types import ModuleType

    import xarray as xr

roms_tools = lazy_import("roms_tools")

APP_NAME: t.Final[str] = "cdr_metrics"
"""The unique identifier for the CDR metrics application type."""
_APP_NAME_LONG: t.Final[str] = "CDR Metrics"
"""The long-form application name."""

METRICS_FILENAME: t.Final[str] = "cdr_metrics.nc"
"""The name of the metrics time series file, written to the step's `output` directory."""
FIGURE_FILENAME: t.Final[str] = "cdr_metrics.png"
"""The name of the metrics figure, written to the step's `output` directory."""
DOMAINS_FIGURE_FILENAME: t.Final[str] = "cdr_domains.png"
"""The name of the map of nested domain outlines, written for two or more domains."""

_CDR_OUTPUT_HINT: t.Final[str] = (
    "The producing run must be a MARBL run with CDR forcing and "
    "`cdr_output.do_cdr_output` set (forge turns it on for an active MARBL CDR forcing)."
)
"""Appended to not-found errors so users know what a run needs to write `_cdr` output."""
_UPSCALING_OUTPUT_HINT: t.Final[str] = (
    "The producing run must set `upscale_settings.do_upscale` on a MARBL build "
    "with CDR forcing."
)
"""Appended to not-found errors so users know what a run needs to write `_uscl` output."""

_AVG_SETTING: t.Final[str] = (
    "`cdr_output.do_cdr_output` and `cdr_output.do_avg` "
    "(window times are only written for averaged output)"
)
_MARBL_SETTING: t.Final[str] = (
    "`cdr_output.do_cdr_output` on a MARBL build with CDR forcing "
    "(a CDR-LiTE parent writes `_cdrtrc`, not `_cdr`, output)"
)
_SOURCE_SETTING: t.Final[str] = (
    "`cdr_output.do_cdr_output` with an active CDR forcing (`cdr_frc.cdr_source`)"
)
_RELEASE_CONSTRAINT_MARKER: t.Final[str] = "release constraints"
"""The phrase roms-tools' `compute_cdr_metrics` uses when a release's source has
the wrong sign; the error then gets a `source_sign_report`."""

_REQUIRED_VARIABLES: t.Final[dict[str, str]] = {
    "avg_begin_time": _AVG_SETTING,
    "avg_end_time": _AVG_SETTING,
    "FG_CO2": _MARBL_SETTING,
    "FG_ALT_CO2": _MARBL_SETTING,
    "hDIC": _MARBL_SETTING,
    "hDIC_ALT_CO2": _MARBL_SETTING,
    "ALK_source": _SOURCE_SETTING,
    "DIC_source": _SOURCE_SETTING,
}
"""The variables roms-tools' `compute_cdr_metrics` reads from `_cdr` output, each
with the ROMS setting that writes it."""

_BUDGET_VARIABLES: t.Final[dict[str, str]] = {
    "hALK": _MARBL_SETTING,
    "hALK_ALT_CO2": _MARBL_SETTING,
    "ALK_ALT_source": _SOURCE_SETTING,
    "DIC_ALT_source": _SOURCE_SETTING,
}
"""The variables roms-tools' budget reads from `_cdr` output on top of
`_REQUIRED_VARIABLES`, each with the ROMS setting that writes it; checked only
for a domain that asks for a budget."""

CDR_METRICS_VARIABLES: t.Final[tuple[str, ...]] = tuple(_REQUIRED_VARIABLES)
"""The variables CDR metrics are computed from; compression keeps them exact
(`UclaRomsApplication.protected_variables`)."""

_BOUNDARY_KEYWORD: t.Final[str] = "boundary"
"""The parameter of roms-tools' `compute_cdr_metrics` taking the `_uscl` output."""
_REGION_MASKS_KEYWORD: t.Final[str] = "region_masks"
"""The parameter of roms-tools' `compute_cdr_metrics` taking the region masks."""
_CHECK_INPUTS_FUNCTION: t.Final[str] = "check_cdr_metrics_inputs"
"""The roms-tools function that checks the inputs of `compute_cdr_metrics` without
reading a 3-D field; its presence marks a version computing the budget."""
_TIME_DIM: t.Final[str] = "time"
"""The record dimension of the output and of the metrics."""

log = get_logger(__name__)

_File = t.TypeVar("_File", bound=TimestampedOutputFile)


class CdrDomain(ConfiguredBaseModel):
    """A model domain and the `_cdr` output to compute its metrics from."""

    grid: PathLocation
    """The domain's ROMS grid file."""
    sources: list[PathLocation] = Field(min_length=1)
    """The ordered sources of the domain's `_cdr` output: each a directory (a
    step's `output` directory reads the files the step recorded; any other is
    searched recursively), or a single `_cdr` file. The first must hold the
    segment containing the release, because cumulative sums start at the first
    record."""
    boundary_sources: list[PathLocation] = Field(default_factory=list)
    """The ordered sources of the domain's `_uscl` (upscaling) output, which
    give the budget its export through the open boundaries: each a directory (a
    step's `output` directory reads the files the step recorded; any other is
    searched recursively), or a single `_uscl` file. The `_cdr` output period
    must be a whole multiple of the `_uscl` period."""
    region_mask: PathLocation | None = None
    """A netCDF file whose data variables are 0/1 masks on the domain's rho grid
    (`eta_rho`, `xi_rho`), one per region; the budget is also given per region.
    Optional."""
    source_role: t.Literal["release", "transfer"] = Field(default="release")
    """``"release"`` for the domain holding the CDR release; ``"transfer"`` for a
    parent that receives the child's upscaled boundary perturbation as its
    source (roms-tools skips the release sign checks and leaves that domain's
    efficiencies undefined; its uptake counts in the total)."""

    @property
    def is_budget(self) -> bool:
        """Whether the domain asks for the carbon budget (`boundary_sources` or
        `region_mask` is set).
        """
        return bool(self.boundary_sources) or self.region_mask is not None


class CdrMetricsBlueprint(Blueprint):
    """A blueprint for computing CDR metrics from the `_cdr` output of UCLA-ROMS runs with MARBL."""

    application: str = APP_NAME
    """The application identifier."""
    schema_version: str = "1.2.0"
    """The current schema version for this blueprint."""
    domains: dict[RequiredString, CdrDomain] = Field(min_length=1)
    """The domains to compute metrics for, by domain name, ordered child to parent:
    first the domain holding the release, then its parent, and so on (C-Star's
    YAML I/O preserves mapping order). One domain gives single-domain metrics;
    several are combined with roms-tools' `UpscaledCDR`, which sums the uptake
    and normalises the efficiency by the release domains' cumulative source."""

    @field_validator("domains", mode="after")
    @classmethod
    def _require_release_domain(
        cls, value: Mapping[str, CdrDomain]
    ) -> Mapping[str, CdrDomain]:
        if len(value) > 1 and not any(
            domain.source_role == "release" for domain in value.values()
        ):
            names = ", ".join(repr(name) for name in value)
            msg = (
                "nested CDR metrics need the domain holding the release: "
                f"domains {names} all have source_role 'transfer'. Set "
                "`source_role: release` on the child domain."
            )
            raise ValueError(msg)
        return value


def _source_files(
    source: Path, file_type: type[_File], kind: ArtifactKind, hint: str
) -> Sequence[_File]:
    """Locate the output of one kind in one source.

    The files the record beside a directory lists under `kind` are used when
    any of them is a `file_type` file in the directory itself; a directory
    without such a record (an unrelated step's, one written by C-Star 0.17.0,
    or none) is searched recursively, and a file is taken as it is.

    Parameters
    ----------
    source : Path
        A directory, such as a step's `output` directory, or a file.
    file_type : type[TimestampedOutputFile]
        The kind of output file to locate.
    kind : ArtifactKind
        The kind a step record lists those files under.
    hint : str
        What a run needs to write this output, appended to a not-found error.

    Returns
    -------
    Sequence[TimestampedOutputFile]
        The source's files, under the resolved source.

    Raises
    ------
    CstarError
        If the record cannot be read, or a file it lists is missing.
    CstarSchemaTooNewError
        If the record's schema is newer than this build reads (see `VersionedDocument`).
    FileNotFoundError
        If a searched source holds no such output.
    ValueError
        If the source does not exist, or names a file that is not such output.
    """
    source = source.expanduser().resolve()
    if source.is_dir():
        # listed under the resolved step root, as the search names its files
        recorded = recorded_files_in(source, kind, lambda path: file_type(path=path))
        if recorded:
            # the search would skip a missing file and leave a gap in the series
            require_recorded_files(source.parent, [file.path for file in recorded])
            return recorded
        log.debug(f"No recorded {file_type.LABEL} in {source}; searching the directory")

    try:
        return file_type.find(source, notfound_ok=False) or ()
    except FileNotFoundError as err:
        raise FileNotFoundError(f"{err}. {hint}") from err


def _find_output_files(
    sources: Sequence[PathLocation],
    file_type: type[_File],
    kind: ArtifactKind,
    hint: str,
) -> list[_File]:
    """Locate the whole files of one kind of output in each source.

    Parameters
    ----------
    sources : Sequence[PathLocation]
        The directories or files to read, in order (see `_source_files`).
    file_type : type[TimestampedOutputFile]
        The kind of output file to locate.
    kind : ArtifactKind
        The kind a step record lists those files under.
    hint : str
        What a run needs to write this output, appended to a not-found error.

    Returns
    -------
    list[TimestampedOutputFile]
        The files of every source in the order given, without duplicates.

    Raises
    ------
    CstarError
        If a step record cannot be read, or a file it lists is missing.
    FileNotFoundError
        If a source holds no such output.
    ValueError
        If a source does not exist, names a file that is not such output, or
        holds a partitioned piece of it.
    """
    found: dict[Path, _File] = {}
    for source in sources:
        for file in _source_files(source.location, file_type, kind, hint):
            if file.is_partitioned:
                msg = (
                    f"{file.path} is a partitioned piece of {file_type.LABEL}, not a "
                    "whole file. Join the pieces first (C-Star steps leave whole "
                    "files in `<step>/output/`), or point the source at the step's "
                    "`output/`."
                )
                raise ValueError(msg)
            found.setdefault(file.path, file)

    log.debug(f"Found {len(found)} {file_type.LABEL} files in {len(sources)} sources")
    return list(found.values())


def find_cdr_output(sources: Sequence[PathLocation]) -> list[CdrOutputFile]:
    """Locate the `_cdr` output files in each source.

    Parameters
    ----------
    sources : Sequence[PathLocation]
        The directories or files to read, in order: a step's `output`
        directory yields the files the step recorded, any other directory is
        searched recursively.

    Returns
    -------
    list[CdrOutputFile]
        The files of every source in the order given, without duplicates.

    Raises
    ------
    CstarError
        If a step record cannot be read, or a `_cdr` file it lists is missing.
    FileNotFoundError
        If a source holds no `_cdr` output.
    ValueError
        If a source does not exist, names a file that is not `_cdr` output, or
        holds a partitioned piece of `_cdr` output.
    """
    return _find_output_files(
        sources, CdrOutputFile, ArtifactKind.cdr_output, _CDR_OUTPUT_HINT
    )


def find_upscaling_output(sources: Sequence[PathLocation]) -> list[UpscalingFile]:
    """Locate the `_uscl` output files in each source.

    Parameters
    ----------
    sources : Sequence[PathLocation]
        The directories or files to read, in order (see `find_cdr_output`).

    Returns
    -------
    list[UpscalingFile]
        The files of every source in the order given, without duplicates.

    Raises
    ------
    CstarError
        If a step record cannot be read, or a `_uscl` file it lists is missing.
    FileNotFoundError
        If a source holds no `_uscl` output.
    ValueError
        If a source does not exist, names a file that is not `_uscl` output, or
        holds a partitioned piece of `_uscl` output.
    """
    return _find_output_files(
        sources, UpscalingFile, ArtifactKind.upscaling, _UPSCALING_OUTPUT_HINT
    )


def check_required_variables(
    files: Sequence[CdrOutputFile],
    required: Mapping[str, str] = _REQUIRED_VARIABLES,
) -> None:
    """Verify that `_cdr` output holds the variables the CDR metrics need.

    Only the variable names are read, so the check is cheap for large output.

    Parameters
    ----------
    files : Sequence[CdrOutputFile]
        The output files of one domain.
    required : Mapping[str, str]
        The variables to look for, each with the ROMS setting that writes it.

    Raises
    ------
    ValueError
        If a file lacks any of the variables; every missing variable is
        reported with the number of files lacking it and the ROMS setting that
        writes it.
    """
    import xarray as xr

    lacking: dict[str, list[Path]] = defaultdict(list)
    for file in files:
        with xr.open_dataset(file.path, decode_times=False) as ds:
            for name in required:
                if name not in ds.variables:
                    lacking[name].append(file.path)

    if not lacking:
        return

    by_setting: dict[str, list[str]] = defaultdict(list)
    for name, paths in lacking.items():
        by_setting[required[name]].append(
            f"`{name}` ({len(paths)} of {len(files)} files)"
        )
    problems = [
        f"{', '.join(names)}: written by {setting}"
        for setting, names in by_setting.items()
    ]
    first = min(path for paths in lacking.values() for path in paths)
    msg = (
        "CDR output lacks variables needed for CDR metrics (first file affected: "
        f"{first}). {'; '.join(problems)}."
    )
    raise ValueError(msg)


def _time_labels(times: np.ndarray) -> list[str]:
    """Format time coordinate values for a message."""
    if np.issubdtype(times.dtype, np.datetime64):
        return [str(label) for label in np.datetime_as_string(times, unit="s")]
    return [str(value) for value in times]


def check_contiguous(ds: "xr.Dataset") -> None:
    """Verify that the averaging windows of consecutive records meet end to start.

    Only the 1-D `avg_begin_time` and `avg_end_time` variables are read.

    Parameters
    ----------
    ds : xr.Dataset
        The time-sorted CDR output, with `time`, `avg_begin_time` and
        `avg_end_time` (seconds).

    Raises
    ------
    ValueError
        If the output lacks the averaging window times, or if consecutive
        windows overlap or leave a gap (more than a second); every problem is
        reported. Windows of differing lengths only log a warning.
    """
    missing = [name for name in ("avg_begin_time", "avg_end_time") if name not in ds]
    if missing:
        msg = (
            f"CDR output is missing {missing}. The `_cdr` output must be averaged "
            "(`cdr_output.do_avg`) for CDR metrics to be computed."
        )
        raise ValueError(msg)

    begin = np.asarray(ds["avg_begin_time"].values, dtype=float)
    end = np.asarray(ds["avg_end_time"].values, dtype=float)
    labels = _time_labels(np.asarray(ds["time"].values))

    overlaps: list[str] = []
    gaps: list[str] = []
    mismatched = ~np.isclose(begin[1:], end[:-1], atol=1.0, rtol=0)
    for i in np.flatnonzero(mismatched):
        offset = begin[i + 1] - end[i]
        between = f"records {labels[i]} and {labels[i + 1]} ({abs(offset):g} s)"
        (gaps if offset > 0 else overlaps).append(between)

    problems: list[str] = []
    if overlaps:
        problems.append(
            "overlapping averaging windows between "
            + "; ".join(overlaps)
            + ": sources overlap or a segment is listed twice"
        )
    if gaps:
        problems.append(
            "gaps between "
            + "; ".join(gaps)
            + ": a segment is probably missing from `sources`"
        )
    if problems:
        msg = "CDR output is not contiguous in time: " + "; and ".join(problems) + "."
        raise ValueError(msg)

    lengths = np.unique(np.round(end - begin))
    if lengths.size > 1:
        log.warning(
            "CDR output has averaging windows of different lengths "
            f"({', '.join(f'{length:g} s' for length in lengths)}); cumulative "
            "sums weight each window by its own length, so check the output setup."
        )


def load_cdr_output(
    grid_path: Path, files: Sequence[CdrOutputFile]
) -> tuple["xr.Dataset", "xr.Dataset"]:
    """Open `_cdr` output as one time-sorted dataset and check it is contiguous.

    Parameters
    ----------
    grid_path : Path
        The ROMS grid file of the output's domain.
    files : Sequence[CdrOutputFile]
        The output files to concatenate along time.

    Returns
    -------
    tuple[xr.Dataset, xr.Dataset]
        The lazily loaded output and the grid dataset.

    Raises
    ------
    ValueError
        If the records are not contiguous in time (see `check_contiguous`).
    """
    grid = roms_tools.Grid(filename=grid_path)
    ds = roms_tools.ROMSOutput(
        grid=grid, path=[file.path for file in files], use_dask=True
    ).ds

    # roms-tools concatenates in lexical order of the full file paths, which is
    # not chronological across segment directories
    if not ds["time"].to_index().is_monotonic_increasing:
        ds = ds.sortby("time")
        log.debug(f"Sorted the records of {len(files)} CDR output files by time")

    check_contiguous(ds)
    return ds, grid.ds


def supports_budget() -> bool:
    """Whether the installed roms-tools computes the carbon budget.

    Returns
    -------
    bool
        Whether it has `check_cdr_metrics_inputs`, which comes with the budget
        of `compute_cdr_metrics` (`boundary`, `region_masks`).
    """
    return hasattr(roms_tools.analysis.cdr_analysis, _CHECK_INPUTS_FUNCTION)


def check_budget_support(domains: Mapping[str, CdrDomain]) -> None:
    """Verify the installed roms-tools can compute the budgets the domains ask for.

    Parameters
    ----------
    domains : Mapping[str, CdrDomain]
        The domains of the blueprint, by name.

    Raises
    ------
    CstarError
        If a domain asks for a budget and the installed roms-tools lacks it.
    """
    asking = [name for name, domain in domains.items() if domain.is_budget]
    if asking and not supports_budget():
        names = ", ".join(repr(name) for name in asking)
        msg = (
            f"Domains {names} ask for a carbon budget (`boundary_sources` or "
            f"`region_mask`), but the installed roms-tools {roms_tools.__version__} "
            "cannot compute one. Install a roms-tools whose `compute_cdr_metrics` "
            "accepts `boundary` and `region_masks`, and that has "
            "`check_cdr_metrics_inputs`."
        )
        raise CstarError(msg)


def load_upscaling_output(files: Sequence[UpscalingFile]) -> "xr.Dataset":
    """Open `_uscl` output lazily as one time-sorted dataset.

    Each file is one dask chunk, so a long run's boundary strips are read a
    file at a time rather than held in memory. The times are left as the
    seconds ROMS wrote, as roms-tools' budget expects.

    Parameters
    ----------
    files : Sequence[UpscalingFile]
        The output files to concatenate along time.

    Returns
    -------
    xr.Dataset
        The records of every file, sorted by `avg_begin_time`.

    Raises
    ------
    CstarError
        If a file cannot be read.
    """
    import xarray as xr

    pieces = []
    for file in files:
        try:
            pieces.append(
                xr.open_dataset(
                    file.path, chunks={}, decode_times=False, decode_timedelta=False
                )
            )
        except (OSError, ValueError) as err:
            raise CstarError(f"Cannot read {file.path}: {err}") from err
    return xr.concat(pieces, dim=_TIME_DIM).sortby("avg_begin_time")


def load_region_masks(path: Path) -> "xr.Dataset":
    """Open a region-mask file in memory.

    Parameters
    ----------
    path : Path
        A netCDF file whose data variables are the region masks.

    Returns
    -------
    xr.Dataset
        The masks.

    Raises
    ------
    CstarError
        If the file cannot be read.
    """
    import xarray as xr

    path = path.expanduser()
    try:
        with xr.open_dataset(path) as ds:
            return ds.load()
    except (OSError, ValueError) as err:
        raise CstarError(f"Cannot read {path}: {err}") from err


def metric_series(ds_cdr: "xr.Dataset") -> "xr.Dataset":
    """Select the time series from the metrics computed by roms-tools.

    Keeping every variable over `time` alone, or over `time` and one labelled
    dimension (a string coordinate, such as the budget's `boundary` and
    `region`), rather than naming them, follows whichever series the installed
    roms-tools computes. The 2-D area and 3-D `hDIC` fields, with their lateral
    coordinates, are left out.

    Parameters
    ----------
    ds_cdr : xr.Dataset
        The result of `compute_cdr_metrics`.

    Returns
    -------
    xr.Dataset
        The time series, loaded into memory.
    """
    labels = {
        str(name)
        for name, coord in ds_cdr.coords.items()
        if coord.dims == (name,) and coord.dtype.kind in "OSU"
    }
    series_dims = [(_TIME_DIM,), *((_TIME_DIM, label) for label in labels)]
    names = [name for name, var in ds_cdr.data_vars.items() if var.dims in series_dims]
    series = ds_cdr[names]
    series = series.drop_vars(
        [
            name
            for name, coord in series.coords.items()
            if coord.dims not in [(_TIME_DIM,), *((label,) for label in labels)]
        ]
    )
    return series.load()


def source_sign_report(ds: "xr.Dataset") -> str:
    """Describe where the CDR source has the wrong sign for a release.

    A release adds alkalinity and removes DIC, so roms-tools requires
    ``ALK_source >= 0`` and ``DIC_source <= 0``. This realizes both source
    fields, so call it only to explain a failed check.

    Parameters
    ----------
    ds : xr.Dataset
        The time-sorted CDR output, with `time`, `avg_begin_time`,
        `avg_end_time`, `ALK_source` and `DIC_source`.

    Returns
    -------
    str
        One line per source variable: the cells and records with the wrong sign,
        when the first and last occur, the worst value, and the time-integrated
        wrong-sign amount as a share of the integrated ALK source.
    """
    import dask

    window = np.asarray((ds["avg_end_time"] - ds["avg_begin_time"]).values, dtype=float)
    labels = _time_labels(np.asarray(ds["time"].values))

    stats: dict[str, dict[str, t.Any]] = {}
    for name, sign in (("ALK_source", "negative"), ("DIC_source", "positive")):
        da = ds[name]
        dims = [dim for dim in da.dims if dim != "time"]
        bad = da < 0 if sign == "negative" else da > 0
        n_cells, n_bad_records, wrong, right, worst = dask.compute(
            bad.sum(),
            bad.any(dims),
            da.where(bad, 0.0).sum(dims),
            da.where(~bad, 0.0).sum(dims),
            da.min() if sign == "negative" else da.max(),
        )
        stats[name] = {
            "sign": sign,
            "n_cells": int(n_cells),
            "records": np.flatnonzero(n_bad_records.values),
            "wrong": float((wrong.values * window).sum()),
            "right": float((right.values * window).sum()),
            "worst": float(worst),
            "units": da.attrs.get("units", "?"),
        }

    reference = stats["ALK_source"]["right"]
    lines = []
    for name, stat in stats.items():
        records = stat["records"]
        if not stat["n_cells"]:
            lines.append(f"{name}: no sign violations")
            continue
        share = (
            f"{100 * abs(stat['wrong']) / reference:.3f}% of the integrated ALK source"
            if reference
            else "undefined against a zero integrated ALK source"
        )
        lines.append(
            f"{name} has {stat['sign']} values (roms-tools requires the opposite): "
            f"{stat['n_cells']} cells in {records.size} of {window.size} records "
            f"({labels[records[0]]} .. {labels[records[-1]]}), worst cell "
            f"{stat['worst']:.4g} {stat['units']}; time-integrated wrong-sign amount "
            f"{stat['wrong']:.4g} {stat['units'].removesuffix('/s')} = {share}"
        )
    return "\n".join(lines)


@contextlib.contextmanager
def _figure_backend() -> Iterator["ModuleType"]:
    """Provide pyplot on the non-interactive backend and close its figures after.

    roms-tools' plot functions end with ``plt.show()``, which warns on this
    backend and does nothing.

    Yields
    ------
    module
        `matplotlib.pyplot`.
    """
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    try:
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", message=".*non-interactive.*")
            yield plt
    finally:
        plt.close("all")


def _save_figure(series: "xr.Dataset", path: Path) -> None:
    """Plot the uptake efficiency and uptake of a metrics series to a file.

    Parameters
    ----------
    series : xr.Dataset
        The metrics time series.
    path : Path
        The image file to write.
    """
    with _figure_backend() as plt:
        roms_tools.plot.plot_uptake_efficiency(series)
        plt.gcf().savefig(path)


def _save_upscaled_figures(
    upscaled: t.Any, figure_path: Path, domains_path: Path
) -> None:
    """Plot the combined metrics of nested domains and a map of the domains.

    Parameters
    ----------
    upscaled : roms_tools.UpscaledCDR
        The combined metrics.
    figure_path : Path
        The image file for the combined efficiency and uptake.
    domains_path : Path
        The image file for the outlines of the domains.
    """
    with _figure_backend():
        upscaled.plot(save_path=str(figure_path))
        upscaled.plot_domains(save_path=str(domains_path))


class PreparedDomain(t.NamedTuple):
    """A domain whose inputs were found, checked and opened, ready to compute."""

    name: str
    domain: CdrDomain
    ds: "xr.Dataset"
    grid_ds: "xr.Dataset"
    n_files: int
    budget: dict[str, "xr.Dataset"]
    """The `boundary` and `region_masks` arguments of `compute_cdr_metrics`."""


def prepare_domain(name: str, domain: CdrDomain) -> PreparedDomain:
    """Find, check and open the inputs of one domain, computing nothing.

    The `_cdr` output stays lazy; the small `_uscl` strips and masks are read.

    Parameters
    ----------
    name : str
        The domain's name, for messages.
    domain : CdrDomain
        The domain's grid, sources, source role and budget inputs.

    Returns
    -------
    PreparedDomain
        The opened inputs.

    Raises
    ------
    CstarError
        If a step record cannot be read, a `_cdr` file it lists is missing, or a
        `_uscl` or mask file cannot be read.
    FileNotFoundError
        If a source holds no `_cdr` or `_uscl` output.
    ValueError
        If the output is incomplete or not contiguous, or the budget inputs fail
        roms-tools' checks.
    KeyError
        If roms-tools' check requires a variable that is missing.
    """
    prefix = f"Domain {name!r}: "
    budget: dict[str, xr.Dataset] = {}
    try:
        files = find_cdr_output(domain.sources)
        check_required_variables(
            files,
            {**_REQUIRED_VARIABLES, **_BUDGET_VARIABLES}
            if domain.is_budget
            else _REQUIRED_VARIABLES,
        )
        if domain.boundary_sources:
            budget[_BOUNDARY_KEYWORD] = load_upscaling_output(
                find_upscaling_output(domain.boundary_sources)
            )
        if domain.region_mask is not None:
            budget[_REGION_MASKS_KEYWORD] = load_region_masks(
                domain.region_mask.location
            )
        ds, grid_ds = load_cdr_output(domain.grid.location, files)
        if domain.is_budget:
            # Raises `ValueError` for a budget input it refuses, and `KeyError`
            # for a missing variable, which should not happen: the tables checked
            # above hold every variable it needs and every grid has `pm` and
            # `pn`. Both get the domain's name below, before any domain is
            # computed.
            roms_tools.analysis.cdr_analysis.check_cdr_metrics_inputs(
                ds, grid_ds, source_role=domain.source_role, **budget
            )
    except FileNotFoundError as err:
        raise FileNotFoundError(f"{prefix}{err}") from err
    except ValueError as err:
        raise ValueError(f"{prefix}{err}") from err
    except KeyError as err:
        raise KeyError(f"{prefix}{err.args[0] if err.args else err}") from err
    except CstarError as err:
        raise CstarError(f"{prefix}{err}") from err
    return PreparedDomain(name, domain, ds, grid_ds, len(files), budget)


def compute_prepared_metrics(prepared: PreparedDomain) -> "xr.Dataset":
    """Compute the CDR metrics of a prepared domain.

    Parameters
    ----------
    prepared : PreparedDomain
        The result of `prepare_domain`.

    Returns
    -------
    xr.Dataset
        The result of roms-tools' `compute_cdr_metrics` (still lazy).

    Raises
    ------
    ValueError
        If roms-tools refuses the inputs, with the domain's name in the message;
        for a release domain with wrong-sign sources the message reports where.
    """
    name, domain, ds = prepared.name, prepared.domain, prepared.ds
    prefix = f"Domain {name!r}: "
    try:
        return roms_tools.analysis.cdr_analysis.compute_cdr_metrics(
            ds, prepared.grid_ds, source_role=domain.source_role, **prepared.budget
        )
    except ValueError as err:
        if domain.source_role != "release" or _RELEASE_CONSTRAINT_MARKER not in str(
            err
        ):
            raise ValueError(f"{prefix}{err}") from err
        msg = (
            f"{prefix}{err}\n{source_sign_report(ds)}\n"
            "A parent receiving an upscaled perturbation is a 'transfer' domain "
            "(source_role: transfer); a release domain with wrong-sign sources is "
            "a forcing error."
        )
        raise ValueError(msg) from err


def compute_domain_metrics(name: str, domain: CdrDomain) -> tuple["xr.Dataset", int]:
    """Compute the CDR metrics of one domain from its `_cdr` output.

    Parameters
    ----------
    name : str
        The domain's name, for messages.
    domain : CdrDomain
        The domain's grid, sources, source role and budget inputs.

    Returns
    -------
    tuple[xr.Dataset, int]
        The result of roms-tools' `compute_cdr_metrics` (still lazy) and the
        number of `_cdr` files it was computed from.

    Raises
    ------
    CstarError
        If an input cannot be read (see `prepare_domain`).
    FileNotFoundError
        If a source holds no output.
    ValueError
        If the output is incomplete or not contiguous, or roms-tools refuses it.
    """
    prepared = prepare_domain(name, domain)
    return compute_prepared_metrics(prepared), prepared.n_files


class CdrMetricsRunner(BlueprintRunner[CdrMetricsBlueprint]):
    """Worker class that computes CDR metrics from the `_cdr` output of UCLA-ROMS runs with MARBL."""

    @t.override
    async def run(self) -> RunnerResult[CdrMetricsBlueprint]:
        """Process the blueprint.

        Returns
        -------
        RunnerResult
            The result of the blueprint processing.
        """
        domains = self.blueprint.domains
        check_budget_support(domains)
        # every domain's inputs are checked before any metrics are computed
        prepared = [prepare_domain(name, domain) for name, domain in domains.items()]
        ds_cdrs = {p.name: compute_prepared_metrics(p) for p in prepared}

        out_dir = JobFileSystemManager(self.blueprint.effective_working_dir).output_dir
        out_dir.mkdir(parents=True, exist_ok=True)
        metrics_path = out_dir / METRICS_FILENAME
        figure_path = out_dir / FIGURE_FILENAME
        written = [metrics_path, figure_path]

        if len(ds_cdrs) == 1:
            (ds_cdr,) = ds_cdrs.values()
            series = metric_series(ds_cdr)
            save_figures = functools.partial(_save_figure, series, figure_path)
        else:
            upscaled = roms_tools.UpscaledCDR(domains=ds_cdrs)
            series = metric_series(upscaled.ds)
            domains_path = out_dir / DOMAINS_FIGURE_FILENAME
            written.append(domains_path)
            save_figures = functools.partial(
                _save_upscaled_figures, upscaled, figure_path, domains_path
            )

        # UpscaledCDR's format, so single and nested files read the same
        series.attrs["domains"] = ", ".join(
            f"{name}:{domain.source_role}" for name, domain in domains.items()
        )
        series.attrs["cdr_grid_files"] = ", ".join(
            domain.grid.location.as_posix() for domain in domains.values()
        )
        series.attrs["cdr_source_files"] = sum(p.n_files for p in prepared)
        series.attrs["roms_tools_version"] = roms_tools.__version__

        series.to_netcdf(metrics_path)
        save_figures()
        log.info(f"Wrote CDR metrics to {', '.join(str(path) for path in written)}")

        self.add_state(ExecutionStatus.COMPLETED)
        return self.result


@register_application
class CdrMetricsApplication(
    ApplicationDefinition[CdrMetricsBlueprint, CdrMetricsRunner],
):
    name = APP_NAME
    long_name = _APP_NAME_LONG
    runner = CdrMetricsRunner
    blueprint = CdrMetricsBlueprint

    @t.override
    def artifacts(self, blueprint: CdrMetricsBlueprint) -> Sequence[ArtifactSpec]:
        """Declare the metrics and figures a cdr_metrics run leaves.

        The map of the domains is declared for nested domains only, the runs
        that write it.

        Parameters
        ----------
        blueprint : CdrMetricsBlueprint
            The blueprint of the cdr_metrics step.

        Returns
        -------
        Sequence[ArtifactSpec]
            The metrics and figure patterns.
        """
        # a manager on a placeholder root only spells the layout; it touches no disk
        fs = JobFileSystemManager(Path("/"))
        output = fs.output_dir.relative_to(fs.root_dir)
        specs = [
            ArtifactSpec(
                kind=ArtifactKind.analysis,
                pattern=(output / METRICS_FILENAME).as_posix(),
                metadata={"role": "cdr_metrics"},
            ),
            ArtifactSpec(
                kind=ArtifactKind.figure,
                pattern=(output / FIGURE_FILENAME).as_posix(),
                metadata={"role": "metrics"},
            ),
        ]
        if len(blueprint.domains) > 1:
            specs.append(
                ArtifactSpec(
                    kind=ArtifactKind.figure,
                    pattern=(output / DOMAINS_FIGURE_FILENAME).as_posix(),
                    metadata={"role": "domains"},
                )
            )
        return specs
