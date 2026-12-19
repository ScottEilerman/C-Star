import logging
import textwrap
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest import mock

import numpy as np
import pandas as pd
import pytest
import xarray as xr
import yaml
from pydantic import ValidationError

from cstar.applications import cdr_metrics
from cstar.applications.cdr_metrics import (
    _BUDGET_VARIABLES,
    _REQUIRED_VARIABLES,
    APP_NAME,
    DOMAINS_FIGURE_FILENAME,
    FIGURE_FILENAME,
    METRICS_FILENAME,
    CdrDomain,
    CdrMetricsApplication,
    CdrMetricsBlueprint,
    CdrMetricsRunner,
    check_budget_support,
    check_contiguous,
    check_required_variables,
    compute_domain_metrics,
    find_cdr_output,
    find_upscaling_output,
    load_cdr_output,
    load_upscaling_output,
    metric_series,
    source_sign_report,
    supports_budget,
)
from cstar.applications.core import ArtifactKind, RunnerRequest, get_application
from cstar.base.exceptions import CstarError
from cstar.entrypoint.config import ServiceConfiguration
from cstar.execution.handler import ExecutionStatus
from cstar.orchestration.manifest import (
    STEP_RECORD_NAME,
    Product,
    StepRecord,
    describe_steps,
    expand_artifacts,
    write_step_record,
)
from cstar.orchestration.models import BlueprintIdentity, PathLocation, Workplan
from cstar.orchestration.serialization import (
    deserialize,
    load_blueprint,
    serialize,
)
from cstar.roms.outputs import CdrOutputFile, UpscalingFile

WINDOW = 3600.0
"""The averaging window length (seconds) of the synthetic CDR output."""

needs_budget = pytest.mark.skipif(
    not supports_budget(),
    reason="the installed roms-tools has no carbon budget (no `check_cdr_metrics_inputs`)",
)
"""Marks a test that computes the budget with roms-tools."""


def _touch(path: Path) -> Path:
    """Create an empty file, and its parent directories."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()
    return path


def _write_cdr_file(
    path: Path, *, omit: Sequence[str] = (), budget: bool = False
) -> Path:
    """Write a minimal NetCDF `_cdr` file, holding the variables the metrics need.

    Only the variable names matter: the application reads the names from disk,
    and the data comes from the patched `ROMSOutput`. Variables in *omit* are
    left out. With `budget`, the variables of the budget are written too.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    wanted = {**_REQUIRED_VARIABLES, **(_BUDGET_VARIABLES if budget else {})}
    names = [name for name in wanted if name not in omit]
    xr.Dataset({name: ("time", np.zeros(2)) for name in names}).to_netcdf(path)
    return path


def _domain(
    grid: Path,
    *sources: Path,
    source_role: str | None = None,
    boundary_sources: Sequence[Path] = (),
    region_mask: Path | None = None,
) -> dict[str, Any]:
    """Build the raw mapping of one domain."""
    domain: dict[str, Any] = {
        "grid": {"location": str(grid)},
        "sources": [{"location": str(source)} for source in sources],
    }
    if source_role is not None:
        domain["source_role"] = source_role
    if boundary_sources:
        domain["boundary_sources"] = [{"location": str(p)} for p in boundary_sources]
    if region_mask is not None:
        domain["region_mask"] = {"location": str(region_mask)}
    return domain


def _locations(*paths: Path) -> list[PathLocation]:
    return [PathLocation(location=path) for path in paths]


def _window_ds(begin: Sequence[float], end: Sequence[float]) -> xr.Dataset:
    """Build a dataset holding only the averaging windows, one record per window."""
    times = pd.date_range("2012-01-01 00:30", periods=len(begin), freq="h")
    return xr.Dataset(
        {
            "avg_begin_time": ("time", np.asarray(begin, dtype=float)),
            "avg_end_time": ("time", np.asarray(end, dtype=float)),
        },
        coords={"time": times},
    )


_OPEN_SIDES = ("south", "east", "north", "west")
"""The open sides of the synthetic budget fixtures, in roms-tools' order."""
_SIDE_SHARE = {"south": 1.0, "east": 0.25, "north": 0.5, "west": 0.25}
"""Each side's share of the export of the south side."""
_USCL_PER_CDR = 2
"""`_uscl` windows per `_cdr` window."""
_USCL_WINDOW = WINDOW / _USCL_PER_CDR
"""The `_uscl` window length (seconds)."""
_EXPORT_RATE = {"ALK": 1e-4, "DIC": 2e-4}
"""Outward transport (mol/s) of each tracer through the south side in the first
`_uscl` window; it grows by that much with each window."""
_CELL_AREA = 1e6
"""The area (m^2) of a grid cell of `_grid_ds`."""
_FLUX_ANOMALY = 1e-7
"""The air-sea flux anomaly (mmol/m^2/s) of the first record of a budget fixture."""


def _uscl_transport(tracer: str, side: str, windows: Sequence[int]) -> np.ndarray:
    """Return the outward transport (mol/s) through `side` in `_uscl` windows `windows`."""
    return _EXPORT_RATE[tracer] * _SIDE_SHARE[side] * (np.asarray(windows) + 1.0)


def _cdr_export(tracer: str, n: int, sides: Sequence[str] = _OPEN_SIDES) -> np.ndarray:
    """Return the cumulative export (mol) through `sides` at each of `n` `_cdr` records.

    The budget starts at the first record, so the first value is 0.
    """
    windows = np.arange(_USCL_PER_CDR * (n - 1))
    per_window = (
        sum(_uscl_transport(tracer, side, windows) for side in sides) * _USCL_WINDOW
    )
    return np.r_[0.0, np.cumsum(per_window)[_USCL_PER_CDR - 1 :: _USCL_PER_CDR]]


def _cdr_output_ds(
    n: int = 4,
    *,
    lon_range: tuple[float, float] = (0.0, 0.0),
    lat_range: tuple[float, float] = (0.0, 0.0),
    transfer: bool = False,
    ny: int = 3,
    budget: bool = False,
) -> xr.Dataset:
    """Build a dask-backed CDR output with `n` contiguous records, as `ROMSOutput` yields.

    One cell releases alkalinity (and removes DIC), and the air-sea flux and DIC
    inventory differ from the control (`*_ALT_CO2`) by an amount growing in time.
    With `transfer`, that cell's sources have the opposite signs, as a parent's
    signed perturbation can. The `ny` x 4 cells span the given longitude and
    latitude ranges. With `budget`, the release is in an interior cell (the budget
    refuses one on the outer ring) and the variables of the budget are added,
    with the units it reads.
    """
    nz, nx = 2, 4
    begin = WINDOW * np.arange(n)
    growth = np.arange(1, n + 1, dtype=float)

    sign = -1.0 if transfer else 1.0
    cell = (1, 1) if budget else (0, 0)
    alk = np.zeros((n, nz, ny, nx))
    alk[:, 0, cell[0], cell[1]] = sign
    dic = np.zeros((n, nz, ny, nx))
    dic[:, 0, cell[0], cell[1]] = -sign
    lat, lon = np.meshgrid(
        np.linspace(*lat_range, ny), np.linspace(*lon_range, nx), indexing="ij"
    )
    flux_scale = _FLUX_ANOMALY if budget else 1e-3
    flux = np.broadcast_to(growth[:, None, None], (n, ny, nx))
    inventory = np.broadcast_to(growth[:, None, None, None], (n, nz, ny, nx))

    dims4 = ("time", "s_rho", "eta_rho", "xi_rho")
    dims3 = ("time", "eta_rho", "xi_rho")
    ds = xr.Dataset(
        {
            "avg_begin_time": ("time", begin),
            "avg_end_time": ("time", begin + WINDOW),
            "ALK_source": (dims4, alk),
            "DIC_source": (dims4, dic),
            "FG_CO2": (dims3, 2 * flux_scale * flux, {"units": "mmol/m^2/s"}),
            "FG_ALT_CO2": (dims3, flux_scale * flux, {"units": "mmol/m^2/s"}),
            "hDIC": (dims4, 10.0 + inventory, {"units": "mmol/m^2"}),
            "hDIC_ALT_CO2": (dims4, np.full((n, nz, ny, nx), 10.0)),
        },
        coords={
            "time": pd.date_range("2012-01-01 00:30", periods=n, freq="h"),
            "lat_rho": (("eta_rho", "xi_rho"), lat),
            "lon_rho": (("eta_rho", "xi_rho"), lon),
        },
    )
    if budget:
        # The anomaly is all in the release cell, sized so the budget closes: its
        # change is the release (plus uptake, for DIC) less the export that
        # `_write_uscl_file` writes.
        zero = np.zeros((n, nz, ny, nx))
        released = sign * 1e-3 * WINDOW * np.arange(n)
        uptake_per_window = (
            _FLUX_ANOMALY * 1e-3 * growth * (ny - 2) * (nx - 2) * _CELL_AREA * WINDOW
        )
        uptaken = np.r_[0.0, np.cumsum(uptake_per_window[1:])]
        amount = {
            "ALK": 0.5 + released - _cdr_export("ALK", n),
            "DIC": -released + uptaken - _cdr_export("DIC", n),
        }
        for tracer, unit in (("ALK", "meq/m^2"), ("DIC", "mmol/m^2")):
            h = zero.copy()
            h[:, 0, cell[0], cell[1]] = amount[tracer] * 1e3 / _CELL_AREA
            ds[f"h{tracer}"] = (dims4, h, {"units": unit})
            ds[f"h{tracer}_ALT_CO2"] = (dims4, zero, {"units": unit})
            ds[f"{tracer}_ALT_source"] = (dims4, zero, {"units": "mmol/s"})
            ds[f"{tracer}_source"].attrs["units"] = "mmol/s"
    return ds.chunk({"time": 1})


def _write_uscl_file(
    path: Path,
    windows: Sequence[int],
    *,
    sides: Sequence[str] = _OPEN_SIDES,
    ny: int = 3,
) -> Path:
    """Write a `_uscl` file as ucla-roms does, with one record per window in `windows`.

    Window `i` begins at the end of the first `_cdr` window plus `i` `_uscl` periods.
    Each open side has `ALK_add_<side>` and `DIC_add_<side>`, transport through the
    side per layer and point (north and south over `s_rho` and `xi_rho`, east and
    west over `s_rho` and `eta_rho`), positive out of the domain, as the product of
    a concentration and a flow.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    nz, nx = 2, 4
    i = np.asarray(windows)
    begin = WINDOW + i * _USCL_WINDOW
    data: dict[str, Any] = {
        "avg_begin_time": ("time", begin),
        "avg_end_time": ("time", begin + _USCL_WINDOW),
    }
    units = {"ALK": "meq/m^3 * m3/s", "DIC": "mmol/m^3 * m3/s"}
    for side in sides:
        along = ("xi_rho", nx) if side in ("north", "south") else ("eta_rho", ny)
        dims = ("time", "s_rho", along[0])
        for tracer in ("ALK", "DIC"):
            # mol/s to meq/s (or mmol/s), shared by the layers and points
            per_cell = _uscl_transport(tracer, side, i) * 1e3 / (nz * along[1])
            strip = np.broadcast_to(per_cell[:, None, None], (i.size, nz, along[1]))
            data[f"{tracer}_add_{side}"] = (
                dims,
                strip.copy(),
                {"units": units[tracer]},
            )
    xr.Dataset(data, coords={"time": begin + _USCL_WINDOW / 2}).to_netcdf(path)
    return path


def _write_region_mask(path: Path, ny: int = 3) -> Path:
    """Write two region masks: the interior row, and everything else."""
    inside = np.zeros((ny, 4), dtype=np.int8)
    inside[1, 1:3] = 1
    dims = ("eta_rho", "xi_rho")
    xr.Dataset({"shelf": (dims, inside), "offshore": (dims, 1 - inside)}).to_netcdf(
        path
    )
    return path


def _grid_ds(ny: int = 3) -> xr.Dataset:
    """Build the grid dataset: `ny` x 4 cells, 1 km square."""
    shape = (ny, 4)
    return xr.Dataset(
        {
            "pm": (("eta_rho", "xi_rho"), np.full(shape, 1e-3)),
            "pn": (("eta_rho", "xi_rho"), np.full(shape, 1e-3)),
        }
    )


@pytest.fixture
def cdr_dirs(tmp_path: Path) -> dict[str, Path]:
    """Two segment directories each holding `_cdr` output, among other files.

    The `_cdr` files are real NetCDF files holding the variables the metrics need.
    `seg-01` also holds the other kinds of file whose names share the `_cdr`
    prefix, or are otherwise not CDR output, which discovery must skip.
    """
    seg1, seg2 = tmp_path / "seg-01", tmp_path / "seg-02"
    _write_cdr_file(seg1 / "output" / "x_cdr.20120101000000.nc")
    _write_cdr_file(seg1 / "output" / "x_cdr.20120101020000.nc")
    _write_cdr_file(seg2 / "output" / "x_cdr.20120101040000.nc")
    for decoy in (
        "x_cdrgas.20120101000000.nc",
        "x_cdrtrc.20120101000000.nc",
        "x_his.20120101000000.nc",
        "x_cdr.nc",
    ):
        _touch(seg1 / "output" / decoy)
    return {"seg-01": seg1, "seg-02": seg2}


@pytest.fixture
def blueprint_kwargs(tmp_path: Path, cdr_dirs: dict[str, Path]) -> dict[str, Any]:
    """Minimal valid keyword arguments for constructing a `CdrMetricsBlueprint`."""
    return {
        "name": "test-cdr-metrics",
        "description": "A test CDR metrics blueprint.",
        "working_dir": tmp_path / "work",
        "domains": {
            "wio": _domain(
                tmp_path / "grid.nc", cdr_dirs["seg-01"], cdr_dirs["seg-02"]
            ),
        },
    }


def _make_runner(blueprint: CdrMetricsBlueprint) -> CdrMetricsRunner:
    """Construct a `CdrMetricsRunner` wired to *blueprint* without touching disk.

    `RunnerRequest.blueprint` normally deserializes from a URI on first
    access; setting the private `_bp` cache directly lets the request return
    an in-memory blueprint instance instead.
    """
    request: RunnerRequest[CdrMetricsBlueprint] = RunnerRequest(
        "unused://blueprint", CdrMetricsBlueprint
    )
    request._bp = blueprint

    service_config = ServiceConfiguration(
        as_service=False,
        loop_delay=0,
        health_check_frequency=None,
        log_level=logging.DEBUG,
        health_check_log_threshold=10,
        name="test_cdr_metrics_runner",
    )

    return CdrMetricsRunner(request, service_config)


class _FakeRomsTools:
    """Stands in for `roms_tools.Grid` and `roms_tools.ROMSOutput`.

    Records what they were called with and serves the datasets set on it: `ds`
    for every grid, except those of `ds_by_grid` (a domain's output, by the path
    of its grid file).
    """

    def __init__(self) -> None:
        self.ds: xr.Dataset = _cdr_output_ds()
        self.ds_by_grid: dict[Path, xr.Dataset] = {}
        self.grid_ds: xr.Dataset = _grid_ds()
        self.grid_paths: list[Path] = []
        self.output_paths: list[list[Path]] = []

    def grid(self, filename: Path) -> mock.Mock:
        self.grid_paths.append(filename)
        return mock.Mock(ds=self.grid_ds, path=filename)

    def roms_output(self, *, grid: mock.Mock, path: list[Path], use_dask: bool) -> Any:
        assert use_dask is True
        assert grid.ds is self.grid_ds
        self.output_paths.append(list(path))
        return mock.Mock(ds=self.ds_by_grid.get(grid.path, self.ds))


@pytest.fixture
def fake_roms_tools(monkeypatch: pytest.MonkeyPatch) -> _FakeRomsTools:
    """Replace the grid and output readers the application reaches through its
    `roms_tools` import, leaving the real metrics computation and plotting.
    """
    fake = _FakeRomsTools()
    monkeypatch.setattr(cdr_metrics.roms_tools, "Grid", fake.grid)
    monkeypatch.setattr(cdr_metrics.roms_tools, "ROMSOutput", fake.roms_output)
    return fake


class TestCdrMetricsApplication:
    """Tests for the registration of the application."""

    def test_registered(self) -> None:
        """Verify the application resolves by name to its blueprint and runner."""
        app = get_application(APP_NAME)

        assert isinstance(app, CdrMetricsApplication)
        assert app.blueprint is CdrMetricsBlueprint
        assert app.runner is CdrMetricsRunner


class TestCdrMetricsBlueprint:
    """Tests for the validation of `CdrMetricsBlueprint`."""

    def test_one_domain_validates(self, blueprint_kwargs: dict[str, Any]) -> None:
        """Verify one domain validates, with its sources in the order given."""
        bp = CdrMetricsBlueprint(**blueprint_kwargs)

        assert bp.application == APP_NAME
        assert list(bp.domains) == ["wio"]
        domain = bp.domains["wio"]
        assert [s.location.name for s in domain.sources] == ["seg-01", "seg-02"]
        assert domain.grid.location.name == "grid.nc"

    def test_source_role_defaults_to_release(
        self, blueprint_kwargs: dict[str, Any]
    ) -> None:
        """Verify a domain holds the release unless it says otherwise."""
        bp = CdrMetricsBlueprint(**blueprint_kwargs)

        assert bp.domains["wio"].source_role == "release"

    def test_nested_domains_validate(
        self, tmp_path: Path, blueprint_kwargs: dict[str, Any]
    ) -> None:
        """Verify a release child and a transfer parent validate, child first."""
        blueprint_kwargs["domains"] = {
            "child": _domain(tmp_path / "child.nc", tmp_path),
            "parent": _domain(tmp_path / "parent.nc", tmp_path, source_role="transfer"),
        }

        bp = CdrMetricsBlueprint(**blueprint_kwargs)

        assert list(bp.domains) == ["child", "parent"]
        assert [d.source_role for d in bp.domains.values()] == ["release", "transfer"]

    def test_nested_domains_need_a_release(
        self, tmp_path: Path, blueprint_kwargs: dict[str, Any]
    ) -> None:
        """Verify several domains that all receive a transfer are refused, naming them."""
        blueprint_kwargs["domains"] = {
            name: _domain(tmp_path / f"{name}.nc", tmp_path, source_role="transfer")
            for name in ("child", "parent")
        }

        with pytest.raises(
            ValueError, match="need the domain holding the release"
        ) as exc:
            CdrMetricsBlueprint(**blueprint_kwargs)

        assert "'child', 'parent'" in str(exc.value)

    def test_a_lone_transfer_domain_is_allowed(
        self, tmp_path: Path, blueprint_kwargs: dict[str, Any]
    ) -> None:
        """Verify the release is only required of nested domains."""
        blueprint_kwargs["domains"] = {
            "wio": _domain(tmp_path / "grid.nc", tmp_path, source_role="transfer")
        }

        bp = CdrMetricsBlueprint(**blueprint_kwargs)

        assert bp.domains["wio"].source_role == "transfer"

    def test_invalid_source_role_is_refused(
        self, tmp_path: Path, blueprint_kwargs: dict[str, Any]
    ) -> None:
        """Verify a source role other than `release` and `transfer` is refused."""
        blueprint_kwargs["domains"] = {
            "wio": _domain(tmp_path / "grid.nc", tmp_path, source_role="parent")
        }

        with pytest.raises(ValidationError, match="source_role"):
            CdrMetricsBlueprint(**blueprint_kwargs)

    def test_empty_domains_are_refused(self, blueprint_kwargs: dict[str, Any]) -> None:
        """Verify at least one domain is required."""
        blueprint_kwargs["domains"] = {}

        with pytest.raises(ValidationError, match="at least 1"):
            CdrMetricsBlueprint(**blueprint_kwargs)

    def test_blank_domain_name_is_refused(
        self, tmp_path: Path, blueprint_kwargs: dict[str, Any]
    ) -> None:
        """Verify a domain's name cannot be blank."""
        blueprint_kwargs["domains"] = {" ": _domain(tmp_path / "grid.nc", tmp_path)}

        with pytest.raises(ValidationError, match="at least 1 character"):
            CdrMetricsBlueprint(**blueprint_kwargs)

    def test_list_of_domains_is_refused(
        self, tmp_path: Path, blueprint_kwargs: dict[str, Any]
    ) -> None:
        """Verify `domains` is a mapping by name, not a list."""
        blueprint_kwargs["domains"] = [_domain(tmp_path / "grid.nc", tmp_path)]

        with pytest.raises(ValidationError, match="domains"):
            CdrMetricsBlueprint(**blueprint_kwargs)

    def test_empty_sources_are_refused(
        self, tmp_path: Path, blueprint_kwargs: dict[str, Any]
    ) -> None:
        """Verify a domain needs at least one source."""
        blueprint_kwargs["domains"] = {"wio": _domain(tmp_path / "grid.nc")}

        with pytest.raises(ValidationError, match="at least 1"):
            CdrMetricsBlueprint(**blueprint_kwargs)

    def test_extra_keys_are_forbidden(
        self, tmp_path: Path, blueprint_kwargs: dict[str, Any]
    ) -> None:
        """Verify unknown keys are refused at the blueprint, domain and location levels."""
        with pytest.raises(ValidationError, match="bogus"):
            CdrMetricsBlueprint(**blueprint_kwargs, bogus=1)

        domain = _domain(tmp_path / "grid.nc", tmp_path)
        blueprint_kwargs["domains"] = {"wio": {**domain, "name": "wio"}}
        with pytest.raises(ValidationError, match="name"):
            CdrMetricsBlueprint(**blueprint_kwargs)

        blueprint_kwargs["domains"] = {
            "wio": {**domain, "grid": {"location": "grid.nc", "extra": 1}}
        }
        with pytest.raises(ValidationError, match="extra"):
            CdrMetricsBlueprint(**blueprint_kwargs)

    def test_relative_locations_anchor_to_the_blueprint_file(
        self, tmp_path: Path
    ) -> None:
        """Verify loading a blueprint file anchors relative locations to its directory,
        and leaves absolute locations and workplan placeholders as written.
        """
        bp_dir = tmp_path / "blueprints"
        bp_dir.mkdir()
        absolute = tmp_path / "elsewhere" / "seg-03"
        blueprint_file = bp_dir / "cdr.yaml"
        blueprint_file.write_text(
            textwrap.dedent(
                f"""\
                name: cdr
                description: test
                application: {APP_NAME}
                domains:
                  wio:
                    grid:
                      location: grids/wio_grid.nc
                    sources:
                      - location: ../runs/seg-01/output
                      - location: "{{{{output_dir: seg-02}}}}"
                      - location: {absolute}
                """
            )
        )

        bp = load_blueprint(blueprint_file, CdrMetricsBlueprint)

        domain = bp.domains["wio"]
        root = bp_dir.resolve()
        assert domain.grid.location == root / "grids" / "wio_grid.nc"
        assert [s.location for s in domain.sources] == [
            root.parent / "runs" / "seg-01" / "output",
            Path("{{output_dir: seg-02}}"),
            absolute,
        ]


class TestFindCdrOutput:
    """Tests for `find_cdr_output`."""

    def test_only_cdr_output_is_found(self, cdr_dirs: dict[str, Path]) -> None:
        """Verify the directory search skips sibling output kinds and the forcing file."""
        found = find_cdr_output(_locations(cdr_dirs["seg-01"]))

        assert [f.path.name for f in found] == [
            "x_cdr.20120101000000.nc",
            "x_cdr.20120101020000.nc",
        ]
        assert all(type(f) is CdrOutputFile for f in found)
        assert [f.timestamp.hour for f in found] == [0, 2]

    def test_sources_are_searched_recursively(self, cdr_dirs: dict[str, Path]) -> None:
        """Verify a source above the step directories finds the output beneath them."""
        found = find_cdr_output(_locations(cdr_dirs["seg-01"].parent))

        assert [f.path.name for f in found] == [
            "x_cdr.20120101000000.nc",
            "x_cdr.20120101020000.nc",
            "x_cdr.20120101040000.nc",
        ]

    def test_source_order_is_preserved(self, cdr_dirs: dict[str, Path]) -> None:
        """Verify files follow the order of the sources, not their names."""
        found = find_cdr_output(_locations(cdr_dirs["seg-02"], cdr_dirs["seg-01"]))

        assert [f.path.name for f in found] == [
            "x_cdr.20120101040000.nc",
            "x_cdr.20120101000000.nc",
            "x_cdr.20120101020000.nc",
        ]

    def test_a_file_can_be_a_source(self, cdr_dirs: dict[str, Path]) -> None:
        """Verify a single `_cdr` file is accepted as a source."""
        file = cdr_dirs["seg-02"] / "output" / "x_cdr.20120101040000.nc"

        found = find_cdr_output(_locations(file))

        assert [f.path for f in found] == [file.resolve()]

    def test_duplicates_are_removed(self, cdr_dirs: dict[str, Path]) -> None:
        """Verify a file reached through several sources is listed once, at its
        first occurrence.
        """
        seg1 = cdr_dirs["seg-01"]
        first = seg1 / "output" / "x_cdr.20120101000000.nc"

        found = find_cdr_output(
            _locations(first, seg1, cdr_dirs["seg-02"], seg1 / "output")
        )

        assert [f.path.name for f in found] == [
            "x_cdr.20120101000000.nc",
            "x_cdr.20120101020000.nc",
            "x_cdr.20120101040000.nc",
        ]

    def test_partitioned_piece_is_refused(self, tmp_path: Path) -> None:
        """Verify a partitioned piece is refused, naming it and asking to join."""
        piece = _touch(tmp_path / "part" / "x_cdr.20120101000000.003.nc")

        with pytest.raises(ValueError, match=r"x_cdr\.20120101000000\.003\.nc") as exc:
            find_cdr_output(_locations(piece.parent))

        assert "Join the pieces" in str(exc.value)

    def test_source_without_cdr_output_names_the_requirement(
        self, tmp_path: Path, cdr_dirs: dict[str, Path]
    ) -> None:
        """Verify a source without `_cdr` output is a not-found error that says
        how to get a run to write it, and names the source.
        """
        no_cdr = tmp_path / "no-cdr"
        _touch(no_cdr / "x_cdrgas.20120101000000.nc")
        _touch(no_cdr / "x_cdr.nc")

        with pytest.raises(FileNotFoundError, match="do_cdr_output") as exc:
            find_cdr_output(_locations(cdr_dirs["seg-01"], no_cdr))

        assert str(no_cdr) in str(exc.value)

    def test_missing_source_is_an_error(self, tmp_path: Path) -> None:
        """Verify a source that does not exist is refused, naming it."""
        with pytest.raises(ValueError, match="No directory or file found"):
            find_cdr_output(_locations(tmp_path / "absent"))


class TestRecordedCdrOutput:
    """Tests for `find_cdr_output` on a step's `output` directory, which reads the
    `_cdr` files the step's record lists.
    """

    @staticmethod
    def _write_record(step_root: Path, *paths: Path) -> None:
        """Write the record of a step that listed `paths` as `cdr_output` products."""
        record = StepRecord(
            step="producer",
            application="roms_marbl",
            blueprint=BlueprintIdentity(
                kind="Blueprint", application="roms_marbl", name="bp"
            ),
            outcome="completed",
            finished_at=datetime(2026, 10, 15, 12, tzinfo=UTC),
            products=[
                Product(
                    kind=ArtifactKind.cdr_output,
                    path=path.relative_to(step_root).as_posix(),
                )
                for path in paths
            ],
        )
        write_step_record(step_root, record)

    def test_recorded_files_are_read_and_unrecorded_ones_are_not(
        self, cdr_dirs: dict[str, Path]
    ) -> None:
        """Verify the files the record lists are read, not every `_cdr` file beside them."""
        seg1 = cdr_dirs["seg-01"]
        recorded = seg1 / "output" / "x_cdr.20120101000000.nc"
        self._write_record(seg1, recorded)

        found = find_cdr_output(_locations(seg1 / "output"))

        assert [f.path.name for f in found] == ["x_cdr.20120101000000.nc"]
        assert [f.path for f in found] == [recorded.resolve()]

    def test_a_symlinked_source_reads_the_record_of_the_real_step(
        self, tmp_path: Path, cdr_dirs: dict[str, Path]
    ) -> None:
        """Verify the source is resolved before the record beside it is looked up."""
        seg1 = cdr_dirs["seg-01"]
        recorded = seg1 / "output" / "x_cdr.20120101000000.nc"
        self._write_record(seg1, recorded)
        link = tmp_path / "link"
        link.symlink_to(seg1 / "output", target_is_directory=True)

        found = find_cdr_output(_locations(link))

        assert [f.path for f in found] == [recorded.resolve()]

    def test_a_missing_recorded_file_is_refused(
        self, cdr_dirs: dict[str, Path]
    ) -> None:
        """Verify a `_cdr` file the record lists but that is gone is refused, naming it
        and pointing to `cstar run check`, rather than leaving a gap in the series.
        """
        seg1 = cdr_dirs["seg-01"]
        self._write_record(seg1, seg1 / "output" / "x_cdr.20120101040000.nc")

        with pytest.raises(CstarError, match=r"x_cdr\.20120101040000\.nc") as exc:
            find_cdr_output(_locations(seg1 / "output"))

        assert "cstar run check" in str(exc.value)

    def test_a_missing_recorded_file_names_the_domain(
        self, tmp_path: Path, cdr_dirs: dict[str, Path]
    ) -> None:
        """Verify the refusal of a missing recorded file is prefixed with the domain."""
        seg1 = cdr_dirs["seg-01"]
        self._write_record(seg1, seg1 / "output" / "x_cdr.20120101040000.nc")
        domain = CdrDomain.model_validate(
            _domain(tmp_path / "grid.nc", seg1 / "output")
        )

        with pytest.raises(CstarError, match=r"x_cdr\.20120101040000\.nc") as exc:
            compute_domain_metrics("wio", domain)

        assert str(exc.value).startswith("Domain 'wio': ")

    def test_recorded_files_elsewhere_in_the_step_are_ignored(
        self, cdr_dirs: dict[str, Path]
    ) -> None:
        """Verify a record listing `_cdr` output outside the directory leaves the
        directory to be searched.
        """
        seg1 = cdr_dirs["seg-01"]
        elsewhere = _touch(seg1 / "elsewhere" / "x_cdr.20120101060000.nc")
        self._write_record(seg1, elsewhere)

        found = find_cdr_output(_locations(seg1 / "output"))

        assert [f.path.name for f in found] == [
            "x_cdr.20120101000000.nc",
            "x_cdr.20120101020000.nc",
        ]

    def test_recorded_files_not_named_like_cdr_output_are_skipped(
        self, cdr_dirs: dict[str, Path]
    ) -> None:
        """Verify a record listing only a file that is not named like `_cdr` output
        leaves the directory to be searched.
        """
        seg1 = cdr_dirs["seg-01"]
        self._write_record(seg1, seg1 / "output" / "x_cdr.nc")

        found = find_cdr_output(_locations(seg1 / "output"))

        assert [f.path.name for f in found] == [
            "x_cdr.20120101000000.nc",
            "x_cdr.20120101020000.nc",
        ]

    def test_a_recorded_partitioned_piece_is_refused(
        self, cdr_dirs: dict[str, Path]
    ) -> None:
        """Verify a partitioned piece the record lists is refused, asking to join it."""
        seg1 = cdr_dirs["seg-01"]
        piece = _touch(seg1 / "output" / "x_cdr.20120101000000.003.nc")
        # unrecorded, and fails a directory search with a different error
        _touch(seg1 / "output" / "x_cdr.20120101000000.abc.nc")
        self._write_record(seg1, piece)

        with pytest.raises(ValueError, match="Join the pieces"):
            find_cdr_output(_locations(seg1 / "output"))

    def test_duplicates_across_routes_are_removed(
        self, cdr_dirs: dict[str, Path]
    ) -> None:
        """Verify a file reached as itself and through a recorded directory is listed
        once, at its first occurrence.
        """
        seg1 = cdr_dirs["seg-01"]
        first = seg1 / "output" / "x_cdr.20120101020000.nc"
        self._write_record(seg1, seg1 / "output" / "x_cdr.20120101000000.nc", first)
        _write_cdr_file(seg1 / "output" / "x_cdr.20120101010000.nc")  # unrecorded

        found = find_cdr_output(_locations(first, seg1 / "output"))

        assert [f.path.name for f in found] == [
            "x_cdr.20120101020000.nc",
            "x_cdr.20120101000000.nc",
        ]

    @pytest.mark.parametrize("record", [False, True], ids=["no record", "no products"])
    def test_a_directory_without_recorded_output_is_searched(
        self, cdr_dirs: dict[str, Path], record: bool
    ) -> None:
        """Verify a directory whose step has no record, or a record listing no
        `_cdr` output, is searched for the files.
        """
        seg1 = cdr_dirs["seg-01"]
        if record:
            self._write_record(seg1)
        assert (seg1 / STEP_RECORD_NAME).exists() is record

        found = find_cdr_output(_locations(seg1 / "output"))

        assert [f.path.name for f in found] == [
            "x_cdr.20120101000000.nc",
            "x_cdr.20120101020000.nc",
        ]


class TestCheckContiguous:
    """Tests for `check_contiguous`."""

    def test_contiguous_windows_pass(self) -> None:
        """Verify windows meeting end to start are accepted."""
        check_contiguous(_window_ds([0, 10, 20], [10, 20, 30]))

    def test_single_record_passes(self) -> None:
        """Verify a lone record has nothing to be contiguous with."""
        check_contiguous(_window_ds([0], [10]))

    def test_gap_names_a_missing_segment(self) -> None:
        """Verify a gap is an error that points at the sources."""
        ds = _window_ds([0, 10, 50], [10, 20, 60])

        with pytest.raises(ValueError, match="gaps") as exc:
            check_contiguous(ds)

        message = str(exc.value)
        assert "missing from `sources`" in message
        assert "overlap" not in message
        assert "2012-01-01T01:30:00" in message
        assert "2012-01-01T02:30:00" in message

    def test_overlap_is_an_error(self) -> None:
        """Verify overlapping windows are an error that points at the sources."""
        ds = _window_ds([0, 5], [10, 15])

        with pytest.raises(ValueError, match="overlap") as exc:
            check_contiguous(ds)

        assert "listed twice" in str(exc.value)
        assert "gaps" not in str(exc.value)

    def test_exact_duplicate_window_is_an_overlap(self) -> None:
        """Verify a record repeated verbatim is an overlap."""
        with pytest.raises(ValueError, match="overlap"):
            check_contiguous(_window_ds([0, 0], [10, 10]))

    def test_every_problem_is_reported_in_one_error(self) -> None:
        """Verify overlaps and gaps are all reported together."""
        ds = _window_ds([0, 10, 15, 100, 160], [10, 20, 25, 110, 170])

        with pytest.raises(ValueError, match="overlap") as exc:
            check_contiguous(ds)

        message = str(exc.value)
        assert "gaps" in message
        assert "2012-01-01T01:30:00" in message  # 10 s record -> overlap with next
        assert "2012-01-01T02:30:00" in message  # 15 s record -> gap to the next
        assert "2012-01-01T03:30:00" in message  # 100 s record -> gap to the next
        assert "2012-01-01T04:30:00" in message

    def test_sub_second_jitter_is_tolerated(self) -> None:
        """Verify a fraction of a second between windows is not a gap or overlap."""
        check_contiguous(_window_ds([0, 10.4, 20.0], [10.0, 20.5, 30.0]))

    def test_whole_seconds_beyond_the_tolerance_are_not(self) -> None:
        """Verify the tolerance is a second."""
        with pytest.raises(ValueError, match="gaps"):
            check_contiguous(_window_ds([0, 12], [10, 22]))

    @pytest.mark.parametrize("missing", ["avg_begin_time", "avg_end_time"])
    def test_missing_window_times_are_an_error(self, missing: str) -> None:
        """Verify output without the averaging window times says it must be averaged."""
        ds = _window_ds([0, 10], [10, 20]).drop_vars(missing)

        with pytest.raises(ValueError, match="do_avg") as exc:
            check_contiguous(ds)

        assert missing in str(exc.value)

    def test_windows_of_different_lengths_warn(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Verify contiguous windows of unequal length are accepted with a warning
        naming the lengths.
        """
        caplog.set_level(logging.WARNING, logger=cdr_metrics.log.name)

        check_contiguous(_window_ds([0, 900], [900, 2700]))

        warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
        assert len(warnings) == 1
        assert "900 s" in warnings[0].getMessage()
        assert "1800 s" in warnings[0].getMessage()

    def test_equal_windows_do_not_warn(self, caplog: pytest.LogCaptureFixture) -> None:
        """Verify windows of one length log nothing at warning level."""
        caplog.set_level(logging.WARNING, logger=cdr_metrics.log.name)

        check_contiguous(_window_ds([0, 900, 1800], [900, 1800, 2700]))

        assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []


class TestCheckRequiredVariables:
    """Tests for `check_required_variables`."""

    def test_complete_files_pass(self, tmp_path: Path) -> None:
        """Verify files holding every variable are accepted."""
        files = [
            CdrOutputFile(path=_write_cdr_file(tmp_path / f"x_cdr.2012010100000{i}.nc"))
            for i in range(2)
        ]

        check_required_variables(files)

    def test_missing_variables_are_reported_together(self, tmp_path: Path) -> None:
        """Verify every missing variable is reported once, with the count of files
        lacking it, the first file affected and the ROMS settings that write it.
        """
        complete = _write_cdr_file(tmp_path / "x_cdr.20120101000000.nc")
        lacking = _write_cdr_file(
            tmp_path / "x_cdr.20120101020000.nc", omit=["ALK_source", "avg_end_time"]
        )
        files = [CdrOutputFile(path=complete), CdrOutputFile(path=lacking)]

        with pytest.raises(ValueError, match="lacks variables") as exc:
            check_required_variables(files)

        message = str(exc.value)
        assert "`ALK_source` (1 of 2 files)" in message
        assert "`avg_end_time` (1 of 2 files)" in message
        assert str(lacking) in message
        assert str(complete) not in message
        assert "cdr_frc.cdr_source" in message
        assert "cdr_output.do_avg" in message
        # variables that are present are not reported
        assert "DIC_source" not in message
        assert "FG_CO2" not in message

    def test_the_first_file_affected_is_named(self, tmp_path: Path) -> None:
        """Verify the file named is the first (by path) of those lacking a variable."""
        paths = [
            _write_cdr_file(tmp_path / f"x_cdr.2012010100000{i}.nc", omit=["hDIC"])
            for i in range(2)
        ]

        with pytest.raises(ValueError, match="2 of 2 files") as exc:
            check_required_variables([CdrOutputFile(path=path) for path in paths])

        assert f"first file affected: {paths[0]}" in str(exc.value)


class TestSourceSignReport:
    """Tests for `source_sign_report`."""

    def test_wrong_sign_cells_are_described(self) -> None:
        """Verify wrong-sign alkalinity cells are counted by cell and by record,
        with the worst value and the share of the integrated source.
        """
        ds = _cdr_output_ds(n=4).compute()
        ds["ALK_source"].values[1, 1, 1, 1] = -2.0
        ds["ALK_source"].values[2, 1, 2, 3] = -0.5

        report = source_sign_report(ds.chunk({"time": 1}))

        lines = report.splitlines()
        assert len(lines) == 2
        alk = next(line for line in lines if line.startswith("ALK_source"))
        assert "2 cells in 2 of 4 records" in alk
        assert "2012-01-01T01:30:00 .. 2012-01-01T02:30:00" in alk
        assert "worst cell -2 " in alk
        # (2 + 0.5) wrong over 4 records of the 1 right, in windows of 3600 s
        assert "62.500% of the integrated ALK source" in alk
        assert "DIC_source: no sign violations" in lines

    def test_clean_sources_report_no_violations(self) -> None:
        """Verify sources of the right signs give a line of no violations each."""
        report = source_sign_report(_cdr_output_ds())

        assert report.splitlines() == [
            "ALK_source: no sign violations",
            "DIC_source: no sign violations",
        ]

    def test_wrong_sign_dic_is_described(self) -> None:
        """Verify positive DIC cells are reported too."""
        ds = _cdr_output_ds().compute()
        ds["DIC_source"].values[3, 0, 1, 1] = 0.25

        report = source_sign_report(ds.chunk({"time": 1}))

        lines = report.splitlines()
        dic = next(line for line in lines if line.startswith("DIC_source"))
        assert "positive values" in dic
        assert "1 cells in 1 of 4 records" in dic
        assert "ALK_source: no sign violations" in lines


class TestComputeDomainMetrics:
    """Tests for `compute_domain_metrics`, with the sign checks of roms-tools."""

    _SIGN_ERROR = (
        "'ALK_source' contains negative values, which violates release constraints."
    )

    @pytest.fixture
    def wrong_sign_ds(self, fake_roms_tools: _FakeRomsTools) -> xr.Dataset:
        """Serve CDR output with negative alkalinity cells, as a forcing error or a
        parent receiving a perturbation gives.
        """
        ds = _cdr_output_ds().compute()
        ds["ALK_source"].values[1, 1, 1, 1] = -2.0
        ds["ALK_source"].values[2, 1, 2, 3] = -0.5
        fake_roms_tools.ds = ds.chunk({"time": 1})
        return fake_roms_tools.ds

    @staticmethod
    def _make_domain(
        tmp_path: Path, cdr_dirs: dict[str, Path], source_role: str
    ) -> CdrDomain:
        return CdrDomain.model_validate(
            _domain(tmp_path / "grid.nc", cdr_dirs["seg-01"], source_role=source_role)
        )

    @staticmethod
    def _raising_metrics(
        monkeypatch: pytest.MonkeyPatch, error: ValueError
    ) -> mock.Mock:
        """Patch roms-tools' metrics to raise *error*, returning the mock."""
        metrics = mock.Mock(side_effect=error)
        monkeypatch.setattr(
            cdr_metrics.roms_tools.analysis.cdr_analysis, "compute_cdr_metrics", metrics
        )
        return metrics

    @pytest.mark.usefixtures("wrong_sign_ds")
    def test_release_sign_failure_is_explained(
        self,
        tmp_path: Path,
        cdr_dirs: dict[str, Path],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify a wrong-sign release source adds where the violations are and the
        hint to use a `transfer` domain to the error of roms-tools.
        """
        metrics = self._raising_metrics(monkeypatch, ValueError(self._SIGN_ERROR))
        domain = self._make_domain(tmp_path, cdr_dirs, "release")

        with pytest.raises(ValueError, match="violates release constraints") as exc:
            compute_domain_metrics("wio", domain)

        message = str(exc.value)
        assert message.startswith("Domain 'wio': ")
        assert self._SIGN_ERROR in message
        assert "ALK_source has negative values" in message
        assert "2 cells in 2 of 4 records" in message
        assert "DIC_source: no sign violations" in message
        assert "'transfer' domain" in message
        assert metrics.call_args.kwargs["source_role"] == "release"

    @pytest.mark.usefixtures("wrong_sign_ds")
    def test_transfer_failure_is_not_explained(
        self,
        tmp_path: Path,
        cdr_dirs: dict[str, Path],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify an error of roms-tools for a transfer domain is not explained, and
        the sources are not scanned for it.
        """
        metrics = self._raising_metrics(monkeypatch, ValueError(self._SIGN_ERROR))
        report = mock.Mock()
        monkeypatch.setattr(cdr_metrics, "source_sign_report", report)
        domain = self._make_domain(tmp_path, cdr_dirs, "transfer")

        with pytest.raises(ValueError, match="violates release constraints") as exc:
            compute_domain_metrics("wio", domain)

        assert str(exc.value) == f"Domain 'wio': {self._SIGN_ERROR}"
        assert isinstance(exc.value.__cause__, ValueError)
        report.assert_not_called()
        assert metrics.call_args.kwargs["source_role"] == "transfer"

    @pytest.mark.usefixtures("wrong_sign_ds")
    def test_unrelated_error_is_only_prefixed(
        self,
        tmp_path: Path,
        cdr_dirs: dict[str, Path],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify other errors of roms-tools get the domain prefix and nothing else."""
        self._raising_metrics(monkeypatch, ValueError("something else"))
        report = mock.Mock()
        monkeypatch.setattr(cdr_metrics, "source_sign_report", report)
        domain = self._make_domain(tmp_path, cdr_dirs, "release")

        with pytest.raises(ValueError, match="something else") as exc:
            compute_domain_metrics("wio", domain)

        assert str(exc.value) == "Domain 'wio': something else"
        assert isinstance(exc.value.__cause__, ValueError)
        report.assert_not_called()

    @pytest.mark.usefixtures("wrong_sign_ds")
    def test_real_sign_check_is_still_recognised(
        self, tmp_path: Path, cdr_dirs: dict[str, Path]
    ) -> None:
        """Verify the installed roms-tools' own sign check gets the explanation,
        and a transfer domain computes from the same output.
        """
        release = self._make_domain(tmp_path, cdr_dirs, "release")
        with pytest.raises(ValueError, match="'transfer' domain"):
            compute_domain_metrics("wio", release)

        transfer = self._make_domain(tmp_path, cdr_dirs, "transfer")
        ds_cdr, n_files = compute_domain_metrics("wio", transfer)

        assert n_files == 2
        assert ds_cdr.attrs["cdr_source_role"] == "transfer"

    def test_errors_name_the_domain(
        self,
        tmp_path: Path,
        cdr_dirs: dict[str, Path],
        fake_roms_tools: _FakeRomsTools,
    ) -> None:
        """Verify failures to find or load the output are prefixed with the domain."""
        fake_roms_tools.ds = _cdr_output_ds(n=4).isel(time=[0, 1, 3])
        domain = self._make_domain(tmp_path, cdr_dirs, "release")

        with pytest.raises(ValueError, match=r"Domain 'wio': CDR output is not contig"):
            compute_domain_metrics("wio", domain)

        empty = tmp_path / "empty"
        empty.mkdir()
        absent = CdrDomain.model_validate(_domain(tmp_path / "grid.nc", empty))
        with pytest.raises(FileNotFoundError, match=r"Domain 'wio': .*do_cdr_output"):
            compute_domain_metrics("wio", absent)


class TestLoadCdrOutput:
    """Tests for `load_cdr_output`."""

    def _files(self, tmp_path: Path) -> list[CdrOutputFile]:
        return [
            CdrOutputFile(path=tmp_path / name)
            for name in ("x_cdr.20120101000000.nc", "x_cdr.20120101040000.nc")
        ]

    def test_reads_the_grid_and_files_lazily(
        self, tmp_path: Path, fake_roms_tools: _FakeRomsTools
    ) -> None:
        """Verify the grid and the files, in order, are handed to roms-tools."""
        files = self._files(tmp_path)

        ds, grid_ds = load_cdr_output(tmp_path / "grid.nc", files)

        assert fake_roms_tools.grid_paths == [tmp_path / "grid.nc"]
        assert fake_roms_tools.output_paths == [[f.path for f in files]]
        assert ds is fake_roms_tools.ds
        assert grid_ds is fake_roms_tools.grid_ds

    def test_records_are_sorted_by_time(
        self, tmp_path: Path, fake_roms_tools: _FakeRomsTools
    ) -> None:
        """Verify records concatenated out of order are sorted, and so pass the
        contiguity check.
        """
        fake_roms_tools.ds = _cdr_output_ds(n=4).isel(time=[2, 3, 0, 1])
        assert not fake_roms_tools.ds["time"].to_index().is_monotonic_increasing

        ds, _ = load_cdr_output(tmp_path / "grid.nc", self._files(tmp_path))

        assert ds["time"].to_index().is_monotonic_increasing
        assert ds["avg_begin_time"].values.tolist() == [0.0, 3600.0, 7200.0, 10800.0]

    def test_sorted_records_are_left_alone(
        self, tmp_path: Path, fake_roms_tools: _FakeRomsTools
    ) -> None:
        """Verify records already in order are returned as loaded."""
        ds, _ = load_cdr_output(tmp_path / "grid.nc", self._files(tmp_path))

        assert ds is fake_roms_tools.ds

    def test_a_gap_after_sorting_is_an_error(
        self, tmp_path: Path, fake_roms_tools: _FakeRomsTools
    ) -> None:
        """Verify a missing segment is detected even when the records arrive shuffled."""
        fake_roms_tools.ds = _cdr_output_ds(n=4).isel(time=[3, 0, 1])

        with pytest.raises(ValueError, match="missing from `sources`"):
            load_cdr_output(tmp_path / "grid.nc", self._files(tmp_path))

    def test_an_overlap_after_sorting_is_an_error(
        self, tmp_path: Path, fake_roms_tools: _FakeRomsTools
    ) -> None:
        """Verify a segment listed twice, under different names, is detected."""
        fake_roms_tools.ds = _cdr_output_ds(n=3).isel(time=[0, 1, 1, 2])

        with pytest.raises(ValueError, match="overlap"):
            load_cdr_output(tmp_path / "grid.nc", self._files(tmp_path))


class TestMetricSeries:
    """Tests for `metric_series`."""

    @pytest.fixture
    def ds_cdr(self) -> xr.Dataset:
        """Build a metrics dataset like `compute_cdr_metrics` returns, with a
        cumulative variable a newer roms-tools adds.
        """
        n, nz, ny, nx = 3, 2, 3, 4
        lateral = {
            "lat_rho": (("eta_rho", "xi_rho"), np.zeros((ny, nx))),
            "lon_rho": (("eta_rho", "xi_rho"), np.zeros((ny, nx))),
        }
        ds = xr.Dataset(
            {
                "cdr_efficiency_from_flux": (
                    "time",
                    np.linspace(0, 1, n),
                    {"units": "nondimensional"},
                ),
                "cdr_cumulative_source": ("time", np.arange(n, dtype=float)),
                "window_length": ("time", np.full(n, WINDOW)),
                "area": (("eta_rho", "xi_rho"), np.ones((ny, nx))),
                "FG_CO2": (("time", "eta_rho", "xi_rho"), np.zeros((n, ny, nx))),
                "hDIC": (
                    ("time", "s_rho", "eta_rho", "xi_rho"),
                    np.zeros((n, nz, ny, nx)),
                ),
            },
            coords={"time": pd.date_range("2012-01-01", periods=n, freq="h")} | lateral,
            attrs={"title": "cdr"},
        )
        return ds.chunk({"time": 1})

    def test_keeps_only_the_series_over_time(self, ds_cdr: xr.Dataset) -> None:
        """Verify every variable over `time` alone is kept, and nothing else."""
        series = metric_series(ds_cdr)

        kept = {
            "cdr_efficiency_from_flux",
            "cdr_cumulative_source",
            "window_length",
        }
        assert kept <= set(series.data_vars)
        assert {"area", "FG_CO2", "hDIC"}.isdisjoint(series.data_vars)
        assert all(var.dims == ("time",) for var in series.data_vars.values())

    def test_lateral_coordinates_are_dropped(self, ds_cdr: xr.Dataset) -> None:
        """Verify coordinates that are not over `time` do not come along."""
        series = metric_series(ds_cdr)

        assert {"lat_rho", "lon_rho"}.isdisjoint(series.coords)
        assert "time" in series.coords

    def test_attributes_are_kept(self, ds_cdr: xr.Dataset) -> None:
        """Verify variable and dataset attributes survive."""
        series = metric_series(ds_cdr)

        assert series["cdr_efficiency_from_flux"].attrs["units"] == "nondimensional"
        assert series.attrs["title"] == "cdr"

    def test_result_is_in_memory(self, ds_cdr: xr.Dataset) -> None:
        """Verify the result no longer holds lazy arrays."""
        assert ds_cdr["window_length"].chunks is not None

        series = metric_series(ds_cdr)

        assert all(var.chunks is None for var in series.data_vars.values())
        assert series["cdr_cumulative_source"].values.tolist() == [0.0, 1.0, 2.0]


class TestCdrMetricsRunner:
    """Tests for `CdrMetricsRunner.run`, with the real metrics and plotting."""

    async def test_writes_the_series_and_figure(
        self,
        blueprint_kwargs: dict[str, Any],
        tmp_path: Path,
        cdr_dirs: dict[str, Path],
        fake_roms_tools: _FakeRomsTools,
    ) -> None:
        """Verify a run completes and writes the metrics file and the figure."""
        bp = CdrMetricsBlueprint(**blueprint_kwargs)
        runner = _make_runner(bp)

        await runner.run()

        assert runner.state.status == ExecutionStatus.COMPLETED
        out_dir = bp.effective_working_dir / "output"
        assert fake_roms_tools.grid_paths == [tmp_path / "grid.nc"]
        assert [p.name for p in fake_roms_tools.output_paths[0]] == [
            "x_cdr.20120101000000.nc",
            "x_cdr.20120101020000.nc",
            "x_cdr.20120101040000.nc",
        ]

        with xr.open_dataset(out_dir / METRICS_FILENAME) as series:
            expected = {
                "cdr_efficiency_from_flux",
                "cdr_efficiency_from_DIC_difference",
                "cdr_carbon_uptake_from_flux",
                "cdr_carbon_uptake_from_DIC_difference",
            }
            assert expected <= set(series.data_vars)
            assert series.sizes["time"] == 4
            assert all(var.dims == ("time",) for var in series.data_vars.values())
            assert {"hDIC", "area", "lat_rho"}.isdisjoint(series.variables)
            assert np.isfinite(series["cdr_efficiency_from_flux"]).all()
            assert (series["cdr_carbon_uptake_from_flux"] > 0).all()

        figure = out_dir / FIGURE_FILENAME
        assert figure.read_bytes().startswith(b"\x89PNG")

    async def test_a_single_domain_writes_no_domains_figure(
        self,
        blueprint_kwargs: dict[str, Any],
        fake_roms_tools: _FakeRomsTools,
    ) -> None:
        """Verify the map of domain outlines is only written for nested domains."""
        bp = CdrMetricsBlueprint(**blueprint_kwargs)

        await _make_runner(bp).run()

        out_dir = bp.effective_working_dir / "output"
        assert (out_dir / FIGURE_FILENAME).exists()
        assert not (out_dir / DOMAINS_FIGURE_FILENAME).exists()

    async def test_the_declared_products_are_the_files_written(
        self,
        blueprint_kwargs: dict[str, Any],
        fake_roms_tools: _FakeRomsTools,
    ) -> None:
        """Verify the products the application declares expand to the files the run wrote."""
        bp = CdrMetricsBlueprint(**blueprint_kwargs)

        await _make_runner(bp).run()

        root = bp.effective_working_dir
        declared = expand_artifacts(root, CdrMetricsApplication().artifacts(bp))
        written = {
            p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()
        }
        assert {p.path for p in declared} == written
        assert written == {"output/cdr_metrics.nc", "output/cdr_metrics.png"}

    async def test_provenance_is_recorded(
        self,
        blueprint_kwargs: dict[str, Any],
        tmp_path: Path,
        fake_roms_tools: _FakeRomsTools,
    ) -> None:
        """Verify the metrics file records the domains, the number of source files,
        the grids and the roms-tools version.
        """
        bp = CdrMetricsBlueprint(**blueprint_kwargs)

        await _make_runner(bp).run()

        with xr.open_dataset(
            bp.effective_working_dir / "output" / METRICS_FILENAME
        ) as series:
            assert series.attrs["domains"] == "wio:release"
            assert series.attrs["cdr_source_files"] == 3
            assert series.attrs["cdr_grid_files"] == (tmp_path / "grid.nc").as_posix()
            assert isinstance(series.attrs["roms_tools_version"], str)
            assert series.attrs["roms_tools_version"]

    async def test_the_domain_name_is_recorded(
        self,
        tmp_path: Path,
        cdr_dirs: dict[str, Path],
        fake_roms_tools: _FakeRomsTools,
    ) -> None:
        """Verify the key of `domains` is what the metrics file records."""
        bp = CdrMetricsBlueprint(
            name="named",
            description="A test CDR metrics blueprint.",
            working_dir=tmp_path / "work",
            domains={"child": _domain(tmp_path / "grid.nc", cdr_dirs["seg-01"])},
        )

        await _make_runner(bp).run()

        with xr.open_dataset(
            bp.effective_working_dir / "output" / METRICS_FILENAME
        ) as series:
            assert series.attrs["domains"] == "child:release"

    async def test_a_gap_fails_the_run_before_anything_is_written(
        self,
        blueprint_kwargs: dict[str, Any],
        fake_roms_tools: _FakeRomsTools,
    ) -> None:
        """Verify a missing segment stops the run without writing outputs."""
        fake_roms_tools.ds = _cdr_output_ds(n=4).isel(time=[0, 1, 3])
        bp = CdrMetricsBlueprint(**blueprint_kwargs)
        runner = _make_runner(bp)

        with pytest.raises(ValueError, match="missing from `sources`"):
            await runner.run()

        assert runner.state.status != ExecutionStatus.COMPLETED
        assert not (bp.effective_working_dir / "output" / METRICS_FILENAME).exists()

    async def test_missing_output_fails_before_roms_tools_is_used(
        self,
        tmp_path: Path,
        blueprint_kwargs: dict[str, Any],
        fake_roms_tools: _FakeRomsTools,
    ) -> None:
        """Verify a source without `_cdr` output stops the run at discovery."""
        empty = tmp_path / "empty"
        empty.mkdir()
        blueprint_kwargs["domains"] = {"wio": _domain(tmp_path / "grid.nc", empty)}
        runner = _make_runner(CdrMetricsBlueprint(**blueprint_kwargs))

        with pytest.raises(FileNotFoundError, match="do_cdr_output"):
            await runner.run()

        assert fake_roms_tools.grid_paths == []


def _save_blank_figure(
    self: Any, margin: float = 10.0, save_path: str | None = None
) -> None:
    """Stand in for `UpscaledCDR.plot_domains`, saving an empty figure."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.figure()
    plt.savefig(save_path)
    plt.close("all")


class TestNestedCdrMetricsRunner:
    """Tests for `CdrMetricsRunner.run` on nested domains, with the real
    `UpscaledCDR`, metrics and plotting.
    """

    @pytest.fixture
    def nested_bp(
        self,
        tmp_path: Path,
        cdr_dirs: dict[str, Path],
        fake_roms_tools: _FakeRomsTools,
        monkeypatch: pytest.MonkeyPatch,
    ) -> CdrMetricsBlueprint:
        """Nested domains: a child holding the release, inside a parent receiving a
        transfer, each with its own grid and `_cdr` files.

        The domain map is replaced by a blank figure: roms-tools draws its
        coastlines with cartopy, which downloads Natural Earth data, and unit
        tests must not use the network.
        """
        monkeypatch.setattr(
            cdr_metrics.roms_tools.UpscaledCDR, "plot_domains", _save_blank_figure
        )
        # four rows, so the child's interior (its cells without the outermost rows
        # and columns) is an area rather than a line
        fake_roms_tools.grid_ds = _grid_ds(ny=4)
        parent_dir = tmp_path / "parent" / "output"
        for name in ("x_cdr.20120101000000.nc", "x_cdr.20120101020000.nc"):
            _write_cdr_file(parent_dir / name)
        child_grid, parent_grid = tmp_path / "child.nc", tmp_path / "parent.nc"
        fake_roms_tools.ds_by_grid = {
            # the parent's cells 10 and 11 degrees east, 20 and 21 north, are in
            # the child's interior
            child_grid: _cdr_output_ds(
                lon_range=(9.4, 11.6), lat_range=(19.4, 21.6), ny=4
            ),
            parent_grid: _cdr_output_ds(
                lon_range=(9.0, 12.0), lat_range=(19.0, 22.0), transfer=True, ny=4
            ),
        }
        return CdrMetricsBlueprint(
            name="nested",
            description="A test nested CDR metrics blueprint.",
            working_dir=tmp_path / "work",
            domains={
                "child": _domain(child_grid, cdr_dirs["seg-01"]),
                "parent": _domain(parent_grid, parent_dir, source_role="transfer"),
            },
        )

    async def test_writes_the_combined_series_and_figures(
        self, nested_bp: CdrMetricsBlueprint
    ) -> None:
        """Verify nested domains are combined into one series with both figures."""
        runner = _make_runner(nested_bp)

        await runner.run()

        assert runner.state.status == ExecutionStatus.COMPLETED
        out_dir = nested_bp.effective_working_dir / "output"
        with xr.open_dataset(out_dir / METRICS_FILENAME) as series:
            expected = {
                "cdr_efficiency_from_flux",
                "cdr_efficiency_from_DIC_difference",
                "cdr_carbon_uptake_from_flux",
                "cdr_carbon_uptake_from_DIC_difference",
                "cdr_cumulative_source",
                "child_carbon_uptake_from_flux",
                "parent_carbon_uptake_from_flux",
                "closure_residual",
                "parent_DIC_difference_inside_child",
            }
            assert expected <= set(series.data_vars)
            assert all(var.dims == ("time",) for var in series.data_vars.values())
            assert series.sizes["time"] == 4
            # only the release counts towards the source and the efficiency
            assert np.isfinite(series["cdr_efficiency_from_flux"]).all()
            assert (series["cdr_cumulative_source"] > 0).all()
            # the parent's cells inside the child's footprint carry a DIC perturbation
            assert (series["parent_DIC_difference_inside_child"] > 0).all()

        for name in (FIGURE_FILENAME, DOMAINS_FIGURE_FILENAME):
            assert (out_dir / name).read_bytes().startswith(b"\x89PNG"), name

    async def test_the_declared_products_are_the_files_written(
        self, nested_bp: CdrMetricsBlueprint
    ) -> None:
        """Verify the products the application declares expand to the files the run
        wrote, the map of the domains among them.
        """
        await _make_runner(nested_bp).run()

        root = nested_bp.effective_working_dir
        declared = expand_artifacts(root, CdrMetricsApplication().artifacts(nested_bp))
        written = {
            p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()
        }
        assert {p.path for p in declared} == written
        assert written == {
            "output/cdr_metrics.nc",
            "output/cdr_metrics.png",
            "output/cdr_domains.png",
        }

    async def test_provenance_is_recorded(
        self, nested_bp: CdrMetricsBlueprint, tmp_path: Path
    ) -> None:
        """Verify the metrics file records the domains with their roles, the number of
        source files of all domains, both grids and the roms-tools version.
        """
        await _make_runner(nested_bp).run()

        with xr.open_dataset(
            nested_bp.effective_working_dir / "output" / METRICS_FILENAME
        ) as series:
            assert series.attrs["domains"] == "child:release, parent:transfer"
            assert series.attrs["cdr_source_files"] == 4
            assert series.attrs["cdr_grid_files"] == ", ".join(
                (tmp_path / name).as_posix() for name in ("child.nc", "parent.nc")
            )
            assert isinstance(series.attrs["roms_tools_version"], str)

    async def test_a_domain_error_names_the_domain(
        self, nested_bp: CdrMetricsBlueprint, fake_roms_tools: _FakeRomsTools
    ) -> None:
        """Verify a problem in one domain's output is reported with its name, and
        stops the run before anything is written.
        """
        parent_grid = nested_bp.domains["parent"].grid.location
        fake_roms_tools.ds_by_grid[parent_grid] = _cdr_output_ds(n=4, ny=4).isel(
            time=[0, 1, 3]
        )
        runner = _make_runner(nested_bp)

        with pytest.raises(ValueError, match="Domain 'parent': .*missing from"):
            await runner.run()

        assert runner.state.status != ExecutionStatus.COMPLETED
        assert not (nested_bp.effective_working_dir / "output").exists()


_CDR_1_1_1_BLUEPRINT = """\
application: cdr_metrics
schema_version: 1.1.1
name: hash-cdr
description: A cdr_metrics blueprint written at 1.1.1.
domains:
  child:
    source_role: release
    grid:
      location: /data/child_grid.nc
    sources:
      - location: /data/runs/child/output
  parent:
    source_role: transfer
    grid:
      location: /data/parent_grid.nc
    sources:
      - location: /data/runs/parent/output
"""
"""A blueprint as 1.1.1 wrote it, before `boundary_sources` and `region_mask`."""

_CDR_1_1_1_WORKPLAN = """\
name: hash-cdr-wp
description: One cdr_metrics step.
steps:
  - name: metrics
    application: cdr_metrics
    blueprint: cdr.yaml
"""

_CDR_1_1_1_CONTENT_HASH = (
    "bp-v2:b98d6cd8f4f456f8b177df24cfe457949bab4b65d65f9feec9150c2d56d52139"
)
_CDR_1_1_1_DEFINITION_HASH = (
    "def-v2:47ca919e78e910fafcde5d0780fd810ac324c2f9dc92dc8fef8bbcc680eee848"
)
"""The hashes of the files above, taken with the code of schema 1.1.1. Locations
are absolute: a relative one is anchored to the file, which moves the hash."""


class TestBudgetBlueprint:
    """Tests for the budget fields of the blueprint."""

    def test_new_fields_default_to_no_budget(self, tmp_path: Path) -> None:
        """Verify a domain without the fields has no budget inputs."""
        domain = CdrDomain.model_validate(
            _domain(tmp_path / "grid.nc", tmp_path / "out")
        )

        assert domain.boundary_sources == []
        assert domain.region_mask is None
        assert domain.is_budget is False
        assert CdrMetricsBlueprint.model_fields["schema_version"].default == "1.2.0"

    @pytest.mark.parametrize(
        ("boundary", "mask", "expected"),
        [
            pytest.param(True, False, True, id="boundary"),
            pytest.param(False, True, True, id="mask"),
            pytest.param(True, True, True, id="both"),
            pytest.param(False, False, False, id="neither"),
        ],
    )
    def test_either_field_makes_a_budget_domain(
        self, tmp_path: Path, boundary: bool, mask: bool, expected: bool
    ) -> None:
        """Verify a domain asks for the budget when it sets either field."""
        domain = CdrDomain.model_validate(
            _domain(
                tmp_path / "grid.nc",
                tmp_path / "out",
                boundary_sources=[tmp_path / "bry"] if boundary else (),
                region_mask=tmp_path / "mask.nc" if mask else None,
            )
        )

        assert domain.is_budget is expected

    def test_the_fields_round_trip(
        self, blueprint_kwargs: dict[str, Any], tmp_path: Path
    ) -> None:
        """Verify a blueprint with the fields is written and read back with them."""
        blueprint_kwargs["domains"]["wio"].update(
            boundary_sources=[
                {"location": str(tmp_path / "bry-1")},
                {"location": str(tmp_path / "b2")},
            ],
            region_mask={"location": str(tmp_path / "mask.nc")},
        )
        bp = CdrMetricsBlueprint(**blueprint_kwargs)
        path = tmp_path / "bp.yaml"
        assert serialize(path, bp)

        loaded = load_blueprint(path, CdrMetricsBlueprint)

        domain = loaded.domains["wio"]
        assert [p.location for p in domain.boundary_sources] == [
            tmp_path / "bry-1",
            tmp_path / "b2",
        ]
        assert domain.region_mask is not None
        assert domain.region_mask.location == tmp_path / "mask.nc"
        assert loaded.content_hash() == bp.content_hash()

    def test_an_earlier_blueprint_hashes_as_it_did(self, tmp_path: Path) -> None:
        """Verify a 1.1.1 file loads unchanged, keeps its version and hashes, with
        the step that runs it, to the digests taken before the fields existed.
        """
        (tmp_path / "cdr.yaml").write_text(_CDR_1_1_1_BLUEPRINT)
        (tmp_path / "wp.yaml").write_text(_CDR_1_1_1_WORKPLAN)

        loaded = deserialize(tmp_path / "cdr.yaml", CdrMetricsBlueprint)

        assert loaded.schema_version == "1.1.1"
        assert all(not d.is_budget for d in loaded.domains.values())
        assert loaded.content_hash() == _CDR_1_1_1_CONTENT_HASH
        plan = deserialize(tmp_path / "wp.yaml", Workplan)
        facts = describe_steps(plan, tmp_path)
        assert facts["metrics"].definition_hash == _CDR_1_1_1_DEFINITION_HASH
        assert yaml.safe_load(_CDR_1_1_1_BLUEPRINT)["schema_version"] == "1.1.1"


def _write_step_record(step_root: Path, kind: ArtifactKind, *paths: Path) -> None:
    """Write the record of a step that listed `paths` as products of `kind`."""
    record = StepRecord(
        step="producer",
        application="roms_marbl",
        blueprint=BlueprintIdentity(
            kind="Blueprint", application="roms_marbl", name="bp"
        ),
        outcome="completed",
        finished_at=datetime(2026, 10, 15, 12, tzinfo=UTC),
        products=[
            Product(kind=kind, path=path.relative_to(step_root).as_posix())
            for path in paths
        ],
    )
    write_step_record(step_root, record)


@pytest.fixture
def uscl_dir(tmp_path: Path) -> Path:
    """A step directory whose `output` holds `_uscl` files, `_cdr` files and others."""
    step = tmp_path / "bry-step"
    out = step / "output"
    _write_uscl_file(out / "x_uscl.20120101010000.nc", [0, 1, 2])
    _write_uscl_file(out / "x_uscl.20120101030000.nc", [3, 4, 5])
    _write_cdr_file(out / "x_cdr.20120101000000.nc")
    _touch(out / "x_his.20120101000000.nc")
    return step


class TestFindUpscalingOutput:
    """Tests for `find_upscaling_output`, and the messages it shares with `find_cdr_output`."""

    def test_a_directory_is_searched_for_upscaling_files_only(
        self, uscl_dir: Path
    ) -> None:
        """Verify the search finds the `_uscl` files and skips the other streams."""
        found = find_upscaling_output(_locations(uscl_dir / "output"))

        assert [f.path.name for f in found] == [
            "x_uscl.20120101010000.nc",
            "x_uscl.20120101030000.nc",
        ]
        assert all(type(f) is UpscalingFile for f in found)

    def test_recorded_files_are_read_and_unrecorded_ones_are_not(
        self, uscl_dir: Path
    ) -> None:
        """Verify the files a record lists as `upscaling` products are the ones read."""
        recorded = uscl_dir / "output" / "x_uscl.20120101030000.nc"
        _write_step_record(uscl_dir, ArtifactKind.upscaling, recorded)

        found = find_upscaling_output(_locations(uscl_dir / "output"))

        assert [f.path for f in found] == [recorded.resolve()]

    def test_a_record_of_another_kind_leaves_the_directory_searched(
        self, uscl_dir: Path
    ) -> None:
        """Verify `cdr_output` products in the record are not taken for `_uscl` output."""
        _write_step_record(
            uscl_dir,
            ArtifactKind.cdr_output,
            uscl_dir / "output" / "x_cdr.20120101000000.nc",
        )

        found = find_upscaling_output(_locations(uscl_dir / "output"))

        assert len(found) == 2

    def test_a_missing_recorded_file_is_refused(self, uscl_dir: Path) -> None:
        """Verify a recorded `_uscl` file that is gone is refused, naming it."""
        _write_step_record(
            uscl_dir,
            ArtifactKind.upscaling,
            uscl_dir / "output" / "x_uscl.20120101050000.nc",
        )

        with pytest.raises(CstarError, match=r"x_uscl\.20120101050000\.nc") as exc:
            find_upscaling_output(_locations(uscl_dir / "output"))

        assert "cstar run check" in str(exc.value)

    def test_a_single_file_is_taken_as_it_is(self, uscl_dir: Path) -> None:
        """Verify a file source is read whatever its siblings are."""
        file = uscl_dir / "output" / "x_uscl.20120101030000.nc"

        found = find_upscaling_output(_locations(file))

        assert [f.path for f in found] == [file.resolve()]

    def test_a_partitioned_piece_is_refused_naming_its_kind(
        self, uscl_dir: Path
    ) -> None:
        """Verify a partitioned `_uscl` piece is refused as `_cdr` ones are."""
        piece = _touch(uscl_dir / "output" / "x_uscl.20120101050000.003.nc")
        _write_step_record(uscl_dir, ArtifactKind.upscaling, piece)

        with pytest.raises(ValueError, match="partitioned piece of upscaling output"):
            find_upscaling_output(_locations(uscl_dir / "output"))

    def test_a_partitioned_cdr_piece_keeps_its_message(
        self, cdr_dirs: dict[str, Path]
    ) -> None:
        """Verify the refusal of a partitioned `_cdr` piece reads as before."""
        piece = _touch(cdr_dirs["seg-01"] / "output" / "x_cdr.20120101090000.003.nc")
        _write_step_record(cdr_dirs["seg-01"], ArtifactKind.cdr_output, piece)

        with pytest.raises(ValueError) as exc:
            find_cdr_output(_locations(cdr_dirs["seg-01"] / "output"))

        assert str(exc.value) == (
            f"{piece.resolve()} is a partitioned piece of CDR output, not a whole "
            "file. Join the pieces first (C-Star steps leave whole files in "
            "`<step>/output/`), or point the source at the step's `output/`."
        )

    def test_not_found_carries_the_hint_of_its_kind(self, tmp_path: Path) -> None:
        """Verify each kind of output says what the producing run must set."""
        empty = tmp_path / "empty"
        empty.mkdir()

        with pytest.raises(FileNotFoundError) as uscl:
            find_upscaling_output(_locations(empty))
        with pytest.raises(FileNotFoundError) as cdr:
            find_cdr_output(_locations(empty))

        assert "No upscaling output files located" in str(uscl.value)
        assert "`upscale_settings.do_upscale`" in str(uscl.value)
        assert "do_cdr_output" not in str(uscl.value)
        assert "No CDR output files located" in str(cdr.value)
        assert "`cdr_output.do_cdr_output`" in str(cdr.value)
        assert "do_upscale" not in str(cdr.value)


class TestLoadUpscalingOutput:
    """Tests for `load_upscaling_output`."""

    def test_files_are_joined_in_time_order_with_raw_times(
        self, uscl_dir: Path
    ) -> None:
        """Verify files given latest first are concatenated along `time`, sorted by
        window start, and the window times stay seconds.
        """
        files = find_upscaling_output(_locations(uscl_dir / "output"))

        joined = load_upscaling_output(files[::-1])

        # lazy: a long hourly run's strips are gigabytes per domain
        assert joined["ALK_add_south"].chunks is not None
        begin = WINDOW + _USCL_WINDOW * np.arange(6)
        assert joined["avg_begin_time"].values.tolist() == begin.tolist()
        assert joined["avg_end_time"].values.tolist() == (begin + _USCL_WINDOW).tolist()
        assert joined["avg_begin_time"].dtype.kind == "f"
        # ucla-roms' layout: north and south over s_rho and xi_rho, east and west
        # over s_rho and eta_rho
        assert joined["ALK_add_south"].dims == ("time", "s_rho", "xi_rho")
        assert joined["DIC_add_west"].dims == ("time", "s_rho", "eta_rho")
        assert joined["ALK_add_north"].attrs["units"] == "meq/m^3 * m3/s"
        assert joined["DIC_add_north"].attrs["units"] == "mmol/m^3 * m3/s"
        np.testing.assert_allclose(
            joined["ALK_add_south"].sum(["s_rho", "xi_rho"]) * 1e-3,
            _uscl_transport("ALK", "south", range(6)),
        )

    def test_a_file_that_cannot_be_read_is_named(self, tmp_path: Path) -> None:
        """Verify a truncated file is refused with its path, not a bare HDF error."""
        good = _write_uscl_file(tmp_path / "x_uscl.20120101010000.nc", [0])
        bad = tmp_path / "x_uscl.20120101030000.nc"
        bad.write_bytes(good.read_bytes()[:60])
        files = find_upscaling_output(_locations(good, bad))

        with pytest.raises(CstarError, match="Cannot read") as exc:
            load_upscaling_output(files)

        assert str(bad.resolve()) in str(exc.value)
        assert isinstance(exc.value.__cause__, OSError)


class TestBudgetCapability:
    """Tests for the check that the installed roms-tools computes the budget."""

    @staticmethod
    def _legacy_metrics(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
        """Replace `compute_cdr_metrics` with one without `boundary`, and remove the
        input check, as in roms-tools 5.6.0; return the keyword arguments of its
        calls.
        """
        module = cdr_metrics.roms_tools.analysis.cdr_analysis
        monkeypatch.delattr(module, "check_cdr_metrics_inputs", raising=False)
        real = module.compute_cdr_metrics
        calls: list[dict[str, Any]] = []

        def legacy(
            ds: xr.Dataset, grid_ds: xr.Dataset, source_role: str = "release"
        ) -> xr.Dataset:
            calls.append({"source_role": source_role})
            return real(ds, grid_ds, source_role=source_role)

        monkeypatch.setattr(module, "compute_cdr_metrics", legacy)
        return calls

    def test_supports_budget_follows_the_input_check(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify the budget is supported when roms-tools has its input check."""
        module = cdr_metrics.roms_tools.analysis.cdr_analysis
        monkeypatch.setattr(
            module, "check_cdr_metrics_inputs", lambda *a, **k: None, raising=False
        )
        assert supports_budget() is True

        self._legacy_metrics(monkeypatch)
        assert supports_budget() is False

    async def test_a_budget_blueprint_fails_before_anything_is_loaded(
        self,
        tmp_path: Path,
        blueprint_kwargs: dict[str, Any],
        fake_roms_tools: _FakeRomsTools,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify a domain asking for a budget stops the run, naming the domain, the
        installed roms-tools version and what is needed, before any file is read
        (the `boundary_sources` here do not exist).
        """
        self._legacy_metrics(monkeypatch)
        blueprint_kwargs["domains"]["wio"]["boundary_sources"] = [
            {"location": str(tmp_path / "absent")}
        ]
        runner = _make_runner(CdrMetricsBlueprint(**blueprint_kwargs))

        with pytest.raises(CstarError) as exc:
            await runner.run()

        message = str(exc.value)
        assert "'wio'" in message
        assert f"roms-tools {cdr_metrics.roms_tools.__version__}" in message
        assert "`boundary` and `region_masks`" in message
        assert fake_roms_tools.grid_paths == []
        assert fake_roms_tools.output_paths == []

    def test_only_budget_domains_are_named(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify the domains not asking for a budget are left out of the message."""
        self._legacy_metrics(monkeypatch)
        domains = {
            "child": CdrDomain.model_validate(_domain(tmp_path / "g.nc", tmp_path)),
            "parent": CdrDomain.model_validate(
                _domain(tmp_path / "g.nc", tmp_path, region_mask=tmp_path / "m.nc")
            ),
        }

        with pytest.raises(CstarError) as exc:
            check_budget_support(domains)

        assert "'parent'" in str(exc.value)
        assert "'child'" not in str(exc.value)

    async def test_a_domain_without_a_budget_runs_with_an_older_roms_tools(
        self,
        blueprint_kwargs: dict[str, Any],
        fake_roms_tools: _FakeRomsTools,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify nothing is refused, and no new argument passed, when no domain
        asks for a budget.
        """
        calls = self._legacy_metrics(monkeypatch)
        runner = _make_runner(CdrMetricsBlueprint(**blueprint_kwargs))

        await runner.run()

        assert runner.state.status == ExecutionStatus.COMPLETED
        assert calls == [{"source_role": "release"}]


class TestBudgetInputs:
    """Tests for what `compute_domain_metrics` passes to roms-tools for a budget."""

    @staticmethod
    def _spy(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
        """Replace `compute_cdr_metrics` with a stub recording its keyword arguments.

        The input check of roms-tools is replaced by one that accepts anything, as
        the fake `_cdr` output does not hold the budget variables.
        """
        calls: list[dict[str, Any]] = []
        monkeypatch.setattr(
            cdr_metrics.roms_tools.analysis.cdr_analysis,
            "check_cdr_metrics_inputs",
            lambda *a, **k: None,
            raising=False,
        )

        def stub(ds: Any, grid_ds: Any, **kwargs: Any) -> xr.Dataset:
            calls.append(kwargs)
            return xr.Dataset()

        monkeypatch.setattr(
            cdr_metrics.roms_tools.analysis.cdr_analysis, "compute_cdr_metrics", stub
        )
        return calls

    @pytest.fixture
    def budget_cdr(self, tmp_path: Path) -> Path:
        """A `_cdr` directory whose files hold the budget variables."""
        for i in range(2):
            _write_cdr_file(
                tmp_path / "cdr" / f"x_cdr.2012010100{i}000.nc", budget=True
            )
        return tmp_path / "cdr"

    @pytest.mark.usefixtures("fake_roms_tools")
    def test_a_domain_without_a_budget_passes_no_new_arguments(
        self,
        tmp_path: Path,
        cdr_dirs: dict[str, Path],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify `compute_cdr_metrics` is called as before for a plain domain."""
        calls = self._spy(monkeypatch)
        domain = CdrDomain.model_validate(
            _domain(tmp_path / "g.nc", cdr_dirs["seg-01"])
        )

        compute_domain_metrics("wio", domain)

        assert calls == [{"source_role": "release"}]

    @pytest.mark.usefixtures("fake_roms_tools")
    def test_boundary_and_masks_are_loaded_and_passed(
        self,
        tmp_path: Path,
        budget_cdr: Path,
        uscl_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify the `_uscl` files (given latest first) arrive joined and sorted,
        and the mask file arrives with its variables.
        """
        calls = self._spy(monkeypatch)
        late = uscl_dir / "output" / "x_uscl.20120101030000.nc"
        early = uscl_dir / "output" / "x_uscl.20120101010000.nc"
        domain = CdrDomain.model_validate(
            _domain(
                tmp_path / "g.nc",
                budget_cdr,
                boundary_sources=[late, early],
                region_mask=_write_region_mask(tmp_path / "regions.nc"),
            )
        )

        compute_domain_metrics("wio", domain)

        (kwargs,) = calls
        assert set(kwargs) == {"source_role", "boundary", "region_masks"}
        assert (
            kwargs["boundary"]["avg_begin_time"].values.tolist()
            == (WINDOW + _USCL_WINDOW * np.arange(6)).tolist()
        )
        assert list(kwargs["region_masks"].data_vars) == ["shelf", "offshore"]

    @pytest.mark.usefixtures("fake_roms_tools")
    def test_each_input_is_passed_alone(
        self,
        tmp_path: Path,
        budget_cdr: Path,
        uscl_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify a domain with only one of the inputs passes only that one."""
        calls = self._spy(monkeypatch)
        only_boundary = CdrDomain.model_validate(
            _domain(
                tmp_path / "g.nc", budget_cdr, boundary_sources=[uscl_dir / "output"]
            )
        )
        only_masks = CdrDomain.model_validate(
            _domain(
                tmp_path / "g.nc",
                budget_cdr,
                region_mask=_write_region_mask(tmp_path / "regions.nc"),
            )
        )

        compute_domain_metrics("a", only_boundary)
        compute_domain_metrics("b", only_masks)

        assert [set(kwargs) for kwargs in calls] == [
            {"source_role", "boundary"},
            {"source_role", "region_masks"},
        ]

    @pytest.mark.usefixtures("fake_roms_tools")
    def test_budget_variables_are_checked_only_for_a_budget_domain(
        self,
        tmp_path: Path,
        uscl_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify `_cdr` files lacking the budget variables are refused, with the
        ROMS setting that writes them, when a budget is asked for, and accepted
        when it is not.
        """
        calls = self._spy(monkeypatch)
        plain = tmp_path / "cdr"
        _write_cdr_file(
            plain / "x_cdr.20120101000000.nc",
            omit=["hALK", "DIC_ALT_source"],
            budget=True,
        )
        budget = CdrDomain.model_validate(
            _domain(tmp_path / "g.nc", plain, boundary_sources=[uscl_dir / "output"])
        )
        without = CdrDomain.model_validate(_domain(tmp_path / "g.nc", plain))

        with pytest.raises(ValueError, match="CDR output lacks variables") as exc:
            compute_domain_metrics("wio", budget)

        message = str(exc.value)
        assert message.startswith("Domain 'wio': ")
        assert "`hALK` (1 of 1 files)" in message
        assert "`DIC_ALT_source` (1 of 1 files)" in message
        assert "cdr_frc.cdr_source" in message
        assert "hALK_ALT_CO2" not in message
        assert calls == []

        compute_domain_metrics("wio", without)

        assert calls == [{"source_role": "release"}]

    def test_the_budget_table_leaves_the_metric_variables_alone(self) -> None:
        """Verify the budget needs are separate from the variables of the metrics."""
        assert "ALK_ALT_source" in _BUDGET_VARIABLES
        assert "ALK_ALT_source" not in _REQUIRED_VARIABLES
        assert "hALK" not in _REQUIRED_VARIABLES

    @pytest.mark.usefixtures("fake_roms_tools")
    def test_input_errors_name_the_domain(
        self, tmp_path: Path, budget_cdr: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a missing `_uscl` output is reported with the domain and its hint."""
        self._spy(monkeypatch)
        empty = tmp_path / "empty"
        empty.mkdir()
        domain = CdrDomain.model_validate(
            _domain(tmp_path / "g.nc", budget_cdr, boundary_sources=[empty])
        )

        with pytest.raises(
            FileNotFoundError, match=r"Domain 'wio': .*upscale_settings\.do_upscale"
        ):
            compute_domain_metrics("wio", domain)

    @pytest.mark.usefixtures("fake_roms_tools")
    def test_the_required_variable_report_still_lists_the_dic_inventory(
        self, tmp_path: Path, uscl_dir: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify `hDIC` and `hDIC_ALT_CO2`, required of every domain, are reported
        once for a budget domain that lacks them.
        """
        self._spy(monkeypatch)
        cdr = tmp_path / "cdr"
        _write_cdr_file(
            cdr / "x_cdr.20120101000000.nc",
            omit=["hDIC", "hDIC_ALT_CO2"],
            budget=True,
        )
        domain = CdrDomain.model_validate(
            _domain(tmp_path / "g.nc", cdr, boundary_sources=[uscl_dir / "output"])
        )

        with pytest.raises(ValueError, match="CDR output lacks variables") as exc:
            compute_domain_metrics("wio", domain)

        message = str(exc.value)
        assert message.count("`hDIC` (1 of 1 files)") == 1
        assert message.count("`hDIC_ALT_CO2` (1 of 1 files)") == 1

    @pytest.mark.usefixtures("fake_roms_tools")
    def test_every_error_of_roms_tools_names_the_domain(
        self, tmp_path: Path, budget_cdr: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a budget error of roms-tools is prefixed with the domain, and the
        original is kept as the cause.
        """

        def refuse(ds: Any, grid_ds: Any, **kwargs: Any) -> xr.Dataset:
            raise ValueError("the _cdr period must be a whole multiple")

        monkeypatch.setattr(
            cdr_metrics.roms_tools.analysis.cdr_analysis,
            "check_cdr_metrics_inputs",
            lambda *a, **k: None,
            raising=False,
        )

        monkeypatch.setattr(
            cdr_metrics.roms_tools.analysis.cdr_analysis, "compute_cdr_metrics", refuse
        )
        domain = CdrDomain.model_validate(
            _domain(
                tmp_path / "g.nc",
                budget_cdr,
                region_mask=_write_region_mask(tmp_path / "regions.nc"),
            )
        )

        with pytest.raises(ValueError) as exc:
            compute_domain_metrics("wio", domain)

        assert (
            str(exc.value) == "Domain 'wio': the _cdr period must be a whole multiple"
        )
        assert isinstance(exc.value.__cause__, ValueError)

    @pytest.mark.usefixtures("fake_roms_tools")
    def test_an_unreadable_mask_file_is_named(
        self, tmp_path: Path, budget_cdr: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a truncated mask file is reported with the domain and the file."""
        calls = self._spy(monkeypatch)
        good = _write_region_mask(tmp_path / "good.nc")
        bad = tmp_path / "regions.nc"
        bad.write_bytes(good.read_bytes()[:60])
        domain = CdrDomain.model_validate(
            _domain(tmp_path / "g.nc", budget_cdr, region_mask=bad)
        )

        with pytest.raises(CstarError, match=r"Domain 'wio': Cannot read") as exc:
            compute_domain_metrics("wio", domain)

        assert str(bad) in str(exc.value)
        assert calls == []

    @pytest.mark.usefixtures("fake_roms_tools")
    def test_an_unreadable_upscaling_file_is_named(
        self, tmp_path: Path, budget_cdr: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a truncated `_uscl` file is reported with the domain and the file."""
        self._spy(monkeypatch)
        good = _write_uscl_file(tmp_path / "good" / "x_uscl.20120101010000.nc", [0])
        bad = tmp_path / "x_uscl.20120101030000.nc"
        bad.write_bytes(good.read_bytes()[:60])
        domain = CdrDomain.model_validate(
            _domain(tmp_path / "g.nc", budget_cdr, boundary_sources=[bad])
        )

        with pytest.raises(CstarError, match=r"Domain 'wio': Cannot read") as exc:
            compute_domain_metrics("wio", domain)

        assert str(bad) in str(exc.value)

    @pytest.mark.usefixtures("fake_roms_tools")
    @pytest.mark.parametrize("kind", ["mask", "upscaling"])
    def test_an_empty_file_is_named(
        self,
        tmp_path: Path,
        budget_cdr: Path,
        monkeypatch: pytest.MonkeyPatch,
        kind: str,
    ) -> None:
        """Verify a zero-byte file, which xarray rejects with a `ValueError`, is
        reported with the domain and the path.
        """
        self._spy(monkeypatch)
        bad = tmp_path / (
            "regions.nc" if kind == "mask" else "x_uscl.20120101010000.nc"
        )
        bad.write_bytes(b"")
        domain = CdrDomain.model_validate(
            _domain(
                tmp_path / "g.nc",
                budget_cdr,
                boundary_sources=[bad] if kind == "upscaling" else (),
                region_mask=bad if kind == "mask" else None,
            )
        )

        with pytest.raises(CstarError, match=r"Domain 'wio': Cannot read") as exc:
            compute_domain_metrics("wio", domain)

        assert str(bad) in str(exc.value)

    @pytest.mark.usefixtures("fake_roms_tools")
    async def test_every_domain_is_checked_before_any_is_computed(
        self,
        tmp_path: Path,
        cdr_dirs: dict[str, Path],
        budget_cdr: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify a problem in the second domain stops the run before the first
        domain's metrics are computed.
        """
        calls: list[str] = []

        def stub(
            ds: Any,
            grid_ds: Any,
            source_role: str = "release",
            boundary: Any = None,
            region_masks: Any = None,
        ) -> xr.Dataset:
            calls.append(source_role)
            return xr.Dataset()

        monkeypatch.setattr(
            cdr_metrics.roms_tools.analysis.cdr_analysis, "compute_cdr_metrics", stub
        )
        monkeypatch.setattr(
            cdr_metrics.roms_tools.analysis.cdr_analysis,
            "check_cdr_metrics_inputs",
            lambda *a, **k: None,
            raising=False,
        )
        empty = tmp_path / "empty"
        empty.mkdir()
        bp = CdrMetricsBlueprint(
            name="two",
            description="A test blueprint whose second domain lacks `_uscl` files.",
            working_dir=tmp_path / "work",
            domains={
                "first": _domain(tmp_path / "g1.nc", cdr_dirs["seg-01"]),
                "second": _domain(
                    tmp_path / "g2.nc", budget_cdr, boundary_sources=[empty]
                ),
            },
        )
        runner = _make_runner(bp)

        with pytest.raises(FileNotFoundError, match="Domain 'second': "):
            await runner.run()

        assert calls == []

    @pytest.mark.usefixtures("fake_roms_tools")
    @pytest.mark.parametrize("error_type", [ValueError, KeyError])
    async def test_the_input_check_of_roms_tools_runs_before_any_compute(
        self,
        tmp_path: Path,
        cdr_dirs: dict[str, Path],
        budget_cdr: Path,
        uscl_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
        error_type: type[Exception],
    ) -> None:
        """Verify the budget domain's inputs go to roms-tools' check, once, before
        any domain is computed, and its refusal names the domain.
        """
        computed = self._spy(monkeypatch)
        checks: list[dict[str, Any]] = []

        def refuse(ds: Any, grid_ds: Any, **kwargs: Any) -> None:
            checks.append(kwargs)
            raise error_type("refused by the stub")

        monkeypatch.setattr(
            cdr_metrics.roms_tools.analysis.cdr_analysis,
            "check_cdr_metrics_inputs",
            refuse,
            raising=False,
        )
        bp = CdrMetricsBlueprint(
            name="two",
            description="A test blueprint whose second domain asks for a budget.",
            working_dir=tmp_path / "work",
            domains={
                "first": _domain(tmp_path / "g1.nc", cdr_dirs["seg-01"]),
                "second": _domain(
                    tmp_path / "g2.nc",
                    budget_cdr,
                    boundary_sources=[uscl_dir / "output"],
                    region_mask=_write_region_mask(tmp_path / "regions.nc"),
                ),
            },
        )
        runner = _make_runner(bp)

        with pytest.raises(error_type, match=r"Domain 'second': .*refused by the stub"):
            await runner.run()

        assert computed == []
        (kwargs,) = checks
        assert kwargs["source_role"] == "release"
        assert isinstance(kwargs["boundary"], xr.Dataset)
        assert isinstance(kwargs["region_masks"], xr.Dataset)


@needs_budget
class TestBudgetRunner:
    """Tests for `CdrMetricsRunner.run` on one domain with a budget, with the real
    roms-tools budget.
    """

    @pytest.fixture
    def budget_bp(
        self,
        tmp_path: Path,
        fake_roms_tools: _FakeRomsTools,
        uscl_dir: Path,
    ) -> CdrMetricsBlueprint:
        """One domain with budget output, `_uscl` files given latest first, and masks."""
        fake_roms_tools.ds = _cdr_output_ds(budget=True)
        cdr = tmp_path / "cdr"
        for i in range(2):
            _write_cdr_file(cdr / f"x_cdr.2012010100{i}000.nc", budget=True)
        late = uscl_dir / "output" / "x_uscl.20120101030000.nc"
        early = uscl_dir / "output" / "x_uscl.20120101010000.nc"
        return CdrMetricsBlueprint(
            name="budget",
            description="A test budget blueprint.",
            working_dir=tmp_path / "work",
            domains={
                "wio": _domain(
                    tmp_path / "grid.nc",
                    cdr,
                    boundary_sources=[late, early],
                    region_mask=_write_region_mask(tmp_path / "regions.nc"),
                )
            },
        )

    async def test_the_budget_reaches_the_metrics_file(
        self, budget_bp: CdrMetricsBlueprint
    ) -> None:
        """Verify the export through each open side, its totals and the residuals
        are written with their `boundary` coordinate, with the values of the
        `_uscl` files whatever order they were given in.
        """
        runner = _make_runner(budget_bp)

        await runner.run()

        assert runner.state.status == ExecutionStatus.COMPLETED
        path = budget_bp.effective_working_dir / "output" / METRICS_FILENAME
        with xr.open_dataset(path) as series:
            export = series["cdr_ALK_export"]
            assert export.dims == ("time", "boundary")
            assert series["boundary"].values.tolist() == list(_OPEN_SIDES)
            assert np.isnan(export.values[0]).all()
            cumulative = series["cdr_cumulative_ALK_export"]
            for i, side in enumerate(_OPEN_SIDES):
                expected = _cdr_export("ALK", 4, [side])
                np.testing.assert_allclose(cumulative.values[:, i], expected)
                np.testing.assert_allclose(export.values[1:, i], np.diff(expected))
            total = series["cdr_cumulative_DIC_export_total"]
            np.testing.assert_allclose(total.values, _cdr_export("DIC", 4))
            assert total.values[-1] > 0
            assert {"cdr_ALK_budget_residual", "cdr_DIC_budget_residual"} <= set(
                series.data_vars
            )
            assert {"hALK", "hDIC", "area", "lat_rho"}.isdisjoint(series.variables)

    async def test_the_budget_closes(self, budget_bp: CdrMetricsBlueprint) -> None:
        """Verify the inventory change equals the release (and uptake) less the
        export, to 0.1% of the release, for alkalinity and DIC.
        """
        await _make_runner(budget_bp).run()

        path = budget_bp.effective_working_dir / "output" / METRICS_FILENAME
        with xr.open_dataset(path) as series:
            for tracer in ("ALK", "DIC"):
                fraction = series[f"cdr_{tracer}_budget_residual_fraction"]
                assert fraction.dims == ("time",)
                assert np.abs(fraction.values[1:]).max() < 1e-3, tracer
            # a budget that closes only trivially would not show the export
            assert np.abs(series["cdr_cumulative_ALK_export_total"].values[-1]) > 1.0
            assert series["cdr_ALK_inventory"].values[-1] != 0.0

    async def test_a_misaligned_upscaling_period_is_refused_with_the_domain(
        self, budget_bp: CdrMetricsBlueprint, tmp_path: Path
    ) -> None:
        """Verify roms-tools' complaint that no `_uscl` window starts where the
        first `_cdr` window ends is prefixed with the domain.
        """
        # windows beginning half a period late
        late = _write_uscl_file(
            tmp_path / "late" / "x_uscl.20120101010000.nc", [1, 2, 3]
        )
        domain = budget_bp.domains["wio"].model_copy(
            update={"boundary_sources": _locations(late)}
        )
        bp = budget_bp.model_copy(update={"domains": {"wio": domain}})

        runner = _make_runner(bp)

        with pytest.raises(ValueError, match=r"Domain 'wio': .*whole multiple"):
            await runner.run()

    async def test_a_budget_check_of_roms_tools_stops_the_run_before_any_compute(
        self,
        budget_bp: CdrMetricsBlueprint,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify a mask that fails roms-tools' check in the second domain is
        reported with that domain, before the first domain is computed.
        """
        calls: list[str] = []
        real = cdr_metrics.roms_tools.analysis.cdr_analysis.compute_cdr_metrics

        def spy(*args: Any, **kwargs: Any) -> xr.Dataset:
            calls.append("computed")
            return real(*args, **kwargs)

        monkeypatch.setattr(
            cdr_metrics.roms_tools.analysis.cdr_analysis, "compute_cdr_metrics", spy
        )
        mask = tmp_path / "half.nc"
        xr.Dataset({"shelf": (("eta_rho", "xi_rho"), np.full((3, 4), 0.5))}).to_netcdf(
            mask
        )
        first = budget_bp.domains["wio"].model_copy(
            update={"boundary_sources": [], "region_mask": None}
        )
        second = budget_bp.domains["wio"].model_copy(
            update={"region_mask": PathLocation(location=mask)}
        )
        bp = budget_bp.model_copy(
            update={"domains": {"first": first, "second": second}}
        )
        runner = _make_runner(bp)

        with pytest.raises(ValueError, match=r"Domain 'second': .*0 and 1"):
            await runner.run()

        assert calls == []

    async def test_region_budgets_are_written_with_their_labels(
        self, budget_bp: CdrMetricsBlueprint
    ) -> None:
        """Verify the budget per region carries the mask names as the `region` coordinate."""
        await _make_runner(budget_bp).run()

        path = budget_bp.effective_working_dir / "output" / METRICS_FILENAME
        with xr.open_dataset(path) as series:
            release = series["cdr_cumulative_ALK_region_release"]
            assert release.dims == ("time", "region")
            assert series["region"].values.tolist() == ["shelf", "offshore"]
            # 1 mmol/s from the cell in the shelf mask, over 3600 s per window
            expected = 3.6 * np.arange(4)
            np.testing.assert_allclose(release.values[:, 0], expected)
            np.testing.assert_allclose(release.values[:, 1], 0.0)
            np.testing.assert_allclose(series["cdr_cumulative_ALK_release"], expected)

    async def test_the_existing_variables_and_attributes_are_unchanged(
        self, budget_bp: CdrMetricsBlueprint, tmp_path: Path
    ) -> None:
        """Verify the metrics, attributes and figure are those of the same run
        without a budget.
        """
        plain_domain = budget_bp.domains["wio"].model_copy(
            update={"boundary_sources": [], "region_mask": None}
        )
        plain_bp = budget_bp.model_copy(
            update={
                "domains": {"wio": plain_domain},
                "working_dir": tmp_path / "plain-work",
            }
        )

        await _make_runner(budget_bp).run()
        await _make_runner(plain_bp).run()

        out = "output"
        with (
            xr.open_dataset(
                budget_bp.effective_working_dir / out / METRICS_FILENAME
            ) as b,
            xr.open_dataset(
                plain_bp.effective_working_dir / out / METRICS_FILENAME
            ) as p,
        ):
            assert set(p.data_vars) < set(b.data_vars)
            for name in p.data_vars:
                xr.testing.assert_equal(b[name], p[name])
                assert b[name].attrs == p[name].attrs, name
            assert b.attrs == p.attrs
        assert (budget_bp.effective_working_dir / out / FIGURE_FILENAME).exists()


@needs_budget
class TestNestedBudgetRunner:
    """Tests for the budget of a nested run, through the real `UpscaledCDR`."""

    @pytest.fixture
    def nested_budget_bp(
        self,
        tmp_path: Path,
        cdr_dirs: dict[str, Path],
        fake_roms_tools: _FakeRomsTools,
        uscl_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> CdrMetricsBlueprint:
        """A child holding the release and a parent receiving a transfer, the parent
        with `boundary_sources`.
        """
        monkeypatch.setattr(
            cdr_metrics.roms_tools.UpscaledCDR, "plot_domains", _save_blank_figure
        )
        fake_roms_tools.grid_ds = _grid_ds(ny=4)
        parent_dir = tmp_path / "parent" / "output"
        for name in ("x_cdr.20120101000000.nc", "x_cdr.20120101020000.nc"):
            _write_cdr_file(parent_dir / name, budget=True)
        child_grid, parent_grid = tmp_path / "child.nc", tmp_path / "parent.nc"
        fake_roms_tools.ds_by_grid = {
            child_grid: _cdr_output_ds(
                lon_range=(9.4, 11.6), lat_range=(19.4, 21.6), ny=4
            ),
            parent_grid: _cdr_output_ds(
                lon_range=(9.0, 12.0),
                lat_range=(19.0, 22.0),
                transfer=True,
                ny=4,
                budget=True,
            ),
        }
        return CdrMetricsBlueprint(
            name="nested-budget",
            description="A test nested budget blueprint.",
            working_dir=tmp_path / "work",
            domains={
                "child": _domain(child_grid, cdr_dirs["seg-01"]),
                "parent": _domain(
                    parent_grid,
                    parent_dir,
                    source_role="transfer",
                    boundary_sources=[uscl_dir / "output"],
                ),
            },
        )

    async def test_the_parent_budget_is_written_per_domain(
        self, nested_budget_bp: CdrMetricsBlueprint
    ) -> None:
        """Verify the parent's budget variables carry its name and its own boundary
        coordinate, and the child, which asked for none, has none.
        """
        runner = _make_runner(nested_budget_bp)

        await runner.run()

        assert runner.state.status == ExecutionStatus.COMPLETED
        path = nested_budget_bp.effective_working_dir / "output" / METRICS_FILENAME
        with xr.open_dataset(path) as series:
            export = series["parent_ALK_export"]
            assert export.dims == ("time", "parent_boundary")
            assert series["parent_boundary"].values.tolist() == list(_OPEN_SIDES)
            np.testing.assert_allclose(
                export.values[1:, 0], np.diff(_cdr_export("ALK", 4, ["south"]))
            )
            for tracer in ("ALK", "DIC"):
                fraction = series[f"parent_{tracer}_budget_residual_fraction"]
                assert np.abs(fraction.values[1:]).max() < 1e-3, tracer
            assert not [
                name for name in series.variables if name.startswith("child_ALK")
            ]
            assert {"cdr_carbon_uptake_from_flux", "closure_residual"} <= set(
                series.data_vars
            )
