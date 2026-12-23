"""The tiles roms-marbl-gpu cuts a grid into, and the size of a tile's restart record.

The expected cuts are worked out by hand from the model's rule (``tile_balance.F90``).
"""

import dataclasses
from pathlib import Path
from typing import Any

import numpy as np
import pytest
import xarray as xr

from cstar.roms.gpu_tiles import (
    GPU_STAGING_LIMIT,
    CutSettings,
    RestartLayout,
    RestartRecord,
    TileCuts,
    TilesUnknownError,
    WetGrid,
    judge_restart,
    read_wet_grid,
    tile_cuts,
    uniform_cuts,
    written_widths,
)
from cstar.roms.namelist import GpuTileSettings


def _settings(**values: Any) -> CutSettings:
    """`wet` cuts with land at half a wet cell and tiles that need no memory."""
    defaults: dict[str, Any] = {
        "balance": "wet",
        "land_weight": 0.5,
        "max_cells_ratio": 0.0,
        "max_memory_gb": 0.0,
        "cell_kb": 0.0,
        "wet_kb": 0.0,
    }
    return CutSettings(**(defaults | values))


def _layout(
    size: tuple[int, int], tiles: tuple[int, int], **values: Any
) -> RestartLayout:
    """A closed grid of 5,000 levels and 120 tracers: 630,025 numbers a point, so that
    a tile of 3,408 points fits and one of 3,409 does not.
    """
    fields: dict[str, Any] = {
        "periodic_x": False,
        "periodic_y": False,
        "record": RestartRecord(levels=5000, tracers=120, pressure_fluxes=False),
        "cuts": _settings(),
    }
    return RestartLayout(
        nx=size[0],
        ny=size[1],
        tiles_x=tiles[0],
        tiles_y=tiles[1],
        **(fields | values),
    )


def _east_wet(nx: int = 24, ny: int = 6) -> np.ndarray:
    """A grid whose western half is land."""
    wet = np.zeros((nx, ny), dtype=bool)
    wet[nx // 2 :] = True
    return wet


def _grid_file(path: Path, wet: np.ndarray, margin: tuple[int, int] = (1, 1)) -> str:
    """Write a grid file with the interior mask `wet` (by x, then y), and `margin`
    boundary points at each end of x and of y.
    """
    mask = np.pad(wet.astype(float), [(margin[0],) * 2, (margin[1],) * 2])
    xr.Dataset({"mask_rho": (("eta_rho", "xi_rho"), mask.T)}).to_netcdf(path)
    return str(path)


def test_uniform_cuts_spread_the_remainder_over_the_first_tiles() -> None:
    """23 cells in 3 tiles are 8, 8, and 7."""
    assert uniform_cuts(23, 3) == (0, 8, 16, 23)


def test_wet_cuts_along_one_axis() -> None:
    """Twelve land columns cost 3 each and twelve wet ones 6: 54 on either side of 15."""
    cuts = WetGrid(_east_wet()).cuts(2, 1, _settings())

    assert cuts == TileCuts((0, 15, 24), (0, 6))


def test_wet_cuts_along_two_axes() -> None:
    """Water in one quarter of 24 x 24 cells, land at a quarter of a wet cell. From the
    quantiles (16, 16), whose largest tile costs 76, x moves to 15: with y at 16 the
    largest costs 72 (9 x 8 wet cells), and no other cut of either axis does better.
    """
    wet = np.zeros((24, 24), dtype=bool)
    wet[12:, 12:] = True

    cuts = WetGrid(wet).cuts(2, 2, _settings(land_weight=0.25))

    assert cuts == TileCuts((0, 15, 24), (0, 16, 24))


def test_wet_cuts_keep_the_least_width() -> None:
    """All the water is in two columns, which no cut can divide: the first tile is as
    wide as leaves six cells for each of the others.
    """
    wet = np.zeros((24, 6), dtype=bool)
    wet[:2] = True

    cuts = WetGrid(wet).cuts(3, 1, _settings(land_weight=0.0))

    assert cuts.x == (0, 12, 18, 24)


@pytest.mark.parametrize(
    "limit",
    [
        {"max_cells_ratio": 1.2},
        # 90 cells need 0.90 GB, 84 need 0.84
        {"max_memory_gb": 0.85, "cell_kb": 1e4},
    ],
    ids=["area", "memory"],
)
def test_land_weight_is_raised_to_meet_a_limit(limit: dict[str, float]) -> None:
    """At 0.5 the largest tile has 15 of 24 columns, 1.25 times the mean; at 0.75 land
    columns cost 4.5, and 14 columns (54 + 12 = 66) are the best.
    """
    assert WetGrid(_east_wet()).cuts(2, 1, _settings(**limit)).x == (0, 14, 24)


def test_wet_cuts_equal_those_of_the_model(tmp_path: Path) -> None:
    """The cuts the model's own routine gives (roms-marbl-gpu 0.3.1, compiled with
    gfortran) for a sea with a slanted coast and rows of islands, where the weight is
    raised and the cuts move more than once.
    """
    x, y = np.meshgrid(np.arange(60), np.arange(48), indexing="ij")
    wet = (4 * y > 3 * x) & ((x + 2 * y) % 11 > 1)

    read = read_wet_grid(Path(_grid_file(tmp_path / "grid.nc", wet)), 60, 48)

    assert read is not None
    cuts = read.cuts(3, 4, _settings(land_weight=0.1, max_cells_ratio=1.5))
    assert cuts == TileCuts((0, 18, 39, 60), (0, 14, 26, 37, 48))


def test_the_mask_is_read_without_the_boundary_points(tmp_path: Path) -> None:
    """Every interior cell is at its own place, by x, then y."""
    wet = np.random.default_rng(1).random((20, 13)) < 0.5

    read = read_wet_grid(Path(_grid_file(tmp_path / "grid.nc", wet)), 20, 13)

    assert read is not None
    np.testing.assert_array_equal(read._count, WetGrid(wet)._count)


def test_a_limit_no_cuts_meet_ends_with_equal_cells() -> None:
    """The model stops raising the weight at 1, where land costs what water does."""
    cuts = WetGrid(_east_wet()).cuts(2, 1, _settings(max_memory_gb=1e-9, cell_kb=1.0))

    assert cuts.x == (0, 12, 24)


@pytest.mark.parametrize(
    ("values", "why"),
    [
        # 90 cells need 36.9 GB
        ({"cell_kb": 4.1e5}, "it estimates 36.9 GB .* the smallest GPU allows 36.8"),
        ({"land_weight": 0.0, "max_cells_ratio": 1.2}, "does not end its search"),
    ],
    ids=["gpu-memory", "no-land-weight"],
)
def test_cuts_that_cannot_be_told(values: dict[str, float], why: str) -> None:
    """Cuts that depend on an unknown GPU, or that the model never settles on."""
    with pytest.raises(TilesUnknownError, match=why):
        WetGrid(_east_wet()).cuts(2, 1, _settings(**values))


def test_a_tile_the_smallest_gpu_holds_does_not_depend_on_the_gpu() -> None:
    """90 cells of 4.0e5 kB need 36.0 GB, under 0.92 x 40."""
    assert WetGrid(_east_wet()).cuts(2, 1, _settings(cell_kb=4.0e5)).x == (0, 15, 24)


def test_equal_weights_do_not_depend_on_the_gpu() -> None:
    """With land at its full cost there is nothing left to raise."""
    settings = _settings(cell_kb=1e9, land_weight=1.0)

    assert WetGrid(_east_wet()).cuts(2, 1, settings).x == (0, 12, 24)


def test_the_memory_model_defaults() -> None:
    """0.532 kB a cell and level, and three times the tracers' storage a wet cell, of
    8 bytes a number with MARBL and 4 without (``tile_mem_model``).
    """
    lite = CutSettings.of_run(GpuTileSettings(), levels=100, tracers=50, marbl=False)
    marbl = CutSettings.of_run(GpuTileSettings(), levels=100, tracers=50, marbl=True)
    given = CutSettings.of_run(
        GpuTileSettings(tile_mem_cell_kb=7.0, tile_mem_wet_kb=8.0),
        levels=100,
        tracers=50,
        marbl=True,
    )

    assert (lite.cell_kb, lite.wet_kb) == (pytest.approx(53.2), 60.0)
    assert marbl.wet_kb == 120.0
    assert (given.cell_kb, given.wet_kb) == (7.0, 8.0)


def test_explicit_cuts_are_the_first_the_tiles_need() -> None:
    """The model reads as many cuts as there are tiles less one."""
    cuts = _settings(balance="explicit", xcut=(10, 18), ycut=(7,))

    assert tile_cuts(_layout((24, 14), (2, 2), cuts=cuts), None) == TileCuts(
        (0, 10, 24), (0, 7, 14)
    )


@pytest.mark.parametrize("xcut", [(), (10,), (10, 15), (10, 20), (18, 10)])
def test_explicit_cuts_the_model_stops_on_are_not_judged(xcut: tuple[int, ...]) -> None:
    """Too few cuts, or a tile narrower than six cells."""
    layout = _layout((24, 6), (3, 1), cuts=_settings(balance="explicit", xcut=xcut))

    with pytest.raises(TilesUnknownError, match="tile_xcut .* stops the model"):
        tile_cuts(layout, None)


def test_a_grid_file_without_a_mask_is_cut_evenly(tmp_path: Path) -> None:
    """As the model does, `wet` falls back to equal widths."""
    path = tmp_path / "grid.nc"
    xr.Dataset({"h": (("eta_rho", "xi_rho"), np.ones((8, 26)))}).to_netcdf(path)

    wet = read_wet_grid(path, 24, 6)

    assert wet is None
    assert tile_cuts(_layout((24, 6), (2, 1)), wet).x == (0, 12, 24)


@pytest.mark.parametrize("margin", [(1, 1), (0, 1), (1, 0), (0, 0)])
def test_periodic_grid_files_may_lack_boundary_points(
    tmp_path: Path, margin: tuple[int, int]
) -> None:
    """Either file layout of a periodic axis gives the same interior, and cuts."""
    path = Path(_grid_file(tmp_path / "grid.nc", _east_wet(), margin))

    wet = read_wet_grid(path, 24, 6)

    assert wet is not None
    assert wet.cuts(2, 1, _settings()).x == (0, 15, 24)


def test_a_grid_file_of_another_size_is_not_judged(tmp_path: Path) -> None:
    """The mask must be the run's."""
    path = Path(_grid_file(tmp_path / "grid.nc", _east_wet()))

    with pytest.raises(TilesUnknownError, match=r"26 x 8 points.*30 x 6 cells"):
        read_wet_grid(path, 30, 6)


def test_an_unreadable_grid_file_is_not_judged(tmp_path: Path) -> None:
    """A file that is no netCDF says nothing of the cuts."""
    path = tmp_path / "grid.nc"
    path.write_text("not a grid")

    with pytest.raises(TilesUnknownError, match="cannot be read"):
        read_wet_grid(path, 24, 6)


def test_a_tile_writes_the_boundary_points_at_the_edges_of_the_grid() -> None:
    """One more at an edge, none in the middle, both for one tile, and none on a
    periodic axis (``set_write_bounds``).
    """
    assert written_widths((0, 8, 16, 24), periodic=False) == [9, 8, 9]
    assert written_widths((0, 24), periodic=False) == [26]
    assert written_widths((0, 8, 16, 24), periodic=True) == [8, 8, 8]


@pytest.mark.parametrize(("pflx", "numbers"), [(False, 2392), (True, 2992)])
def test_the_restart_record_is_counted_as_the_model_does(
    pflx: bool, numbers: int
) -> None:
    """5 x 4 points, 10 levels, 3 tracers: 25 x 20 + 9 x 200 + 4 x 7 + 64, and three
    more 3-D fields with ``calc_pflx``.
    """
    record = RestartRecord(levels=10, tracers=3, pressure_fluxes=pflx)

    assert record.numbers(5, 4) == numbers


def test_the_largest_tile_may_be_in_the_middle() -> None:
    """The widest strip counts, whatever its edges add to the others."""
    layout = _layout((30, 6), (3, 1))

    assert layout.largest(TileCuts((0, 8, 22, 30), (0, 6)))[:2] == (1, 0)
    # 14 x 8 points in the middle, against 9 x 8 at either edge
    assert layout.largest(TileCuts((0, 8, 22, 30), (0, 6)))[2] == (
        630_025 * 14 * 8 + 4 * 16 + 64
    )


@pytest.mark.parametrize(
    ("nx", "fits"),
    # tiles of 70 and 71 columns: 71 x 48 = 3,408 points, and 72 x 48 = 3,456
    [(140, True), (142, False)],
)
def test_the_limit_is_exact(nx: int, fits: bool) -> None:
    """A tile just under the limit passes and one just over does not."""
    layout = _layout((nx, 46), (2, 1), cuts=_settings(balance="uniform"))
    *_, numbers = layout.largest(tile_cuts(layout, None))

    verdict = judge_restart(layout, nodes=1, grid=None)

    assert (numbers <= GPU_STAGING_LIMIT) is fits
    assert (verdict.problem == "") is fits
    assert verdict.unknown == ""


def test_the_verdict_follows_the_grid_file(tmp_path: Path) -> None:
    """The same tiles fit where all is water, and not where half is land; a file that
    is written again is read again.
    """
    layout = _layout((120, 46), (2, 1), cuts=_settings(land_weight=0.1))
    path = tmp_path / "grid.nc"

    grid = _grid_file(path, np.ones((120, 46), dtype=bool))
    even = judge_restart(layout, nodes=1, grid=grid)
    grid = _grid_file(path, _east_wet(120, 46), margin=(0, 0))
    uneven = judge_restart(layout, nodes=1, grid=f"file://{grid}")

    assert even.problem == even.unknown == uneven.unknown == ""
    # 60 land columns at 0.1 and 60 wet ones are 66 in all: 27 wet ones on the left
    assert "2 x 1 tiles (cells 1 to 87 along x and 1 to 46 along y)" in uneven.problem


def test_the_problem_proposes_what_fits(tmp_path: Path) -> None:
    """More tiles along either axis, by the model's own cuts, and equal cells for the
    tiles at hand, ready to paste.
    """
    layout = _layout((120, 46), (2, 1), cuts=_settings(land_weight=0.1))
    grid = _grid_file(tmp_path / "grid.nc", _east_wet(120, 46))

    problem = judge_restart(layout, nodes=1, grid=grid).problem

    # 66 to share: with three and four tiles the left one keeps 76 and 71 columns, and
    # with five 68 (6 + 8 = 14, which leaves 13 for each of the others)
    assert (
        "fit: 5 x 1 on 5 GPUs (0.972 of the limit) or 2 x 2 on 4 GPUs (0.620 of the "
        "limit). Raise the nodes"
    ) in problem
    assert (
        "namelist_overrides: {tile_settings: {tile_balance: explicit, tile_xcut: [60]}}"
    ) in problem


def test_proposed_tiles_spread_over_the_nodes() -> None:
    """Three tiles would fit and cannot be spread over two nodes."""
    layout = _layout((200, 46), (2, 1), cuts=_settings(balance="uniform"))

    alone = judge_restart(layout, nodes=1, grid=None).problem
    shared = judge_restart(layout, nodes=2, grid=None).problem

    assert "3 x 1 on 3 GPUs (" in alone
    assert "4 x 1 on 4 GPUs (" in shared
    assert "3 x 1 on" not in shared


@pytest.mark.parametrize("grid", [None, "/away/grid.nc", "https://example.com/grid.nc"])
def test_an_absent_grid_file_leaves_only_what_holds_for_any_cuts(
    grid: str | None,
) -> None:
    """Without the mask, tiles that may fit are not judged; those that no cuts make
    small enough are refused, and small grids pass.
    """
    may_fit = judge_restart(_layout((120, 46), (2, 1)), nodes=1, grid=grid)
    never_fits = judge_restart(_layout((200, 46), (2, 1)), nodes=1, grid=grid)
    always_fits = judge_restart(_layout((60, 46), (2, 1)), nodes=1, grid=grid)

    assert may_fit.problem == ""
    assert (grid or "yet to be made") in may_fit.unknown
    assert "wherever the grid is cut" in never_fits.problem
    assert always_fits.problem == always_fits.unknown == ""


def test_a_grid_file_that_may_not_be_read_is_not_judged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A folder of someone else's is a reason, not a crash."""

    def refuse(self: Path, **_: Any) -> None:
        raise PermissionError(13, "Permission denied", str(self))

    monkeypatch.setattr(Path, "stat", refuse)

    verdict = judge_restart(_layout((120, 46), (2, 1)), nodes=1, grid="/theirs/g.nc")

    assert "/theirs/g.nc, which is not on this machine or cannot be" in verdict.unknown


def test_an_absent_grid_file_does_not_matter_to_other_cuts() -> None:
    """`uniform`, `explicit`, and one tile need only the size of the grid."""
    uniform = _layout((120, 46), (2, 1), cuts=_settings(balance="uniform"))
    explicit = dataclasses.replace(
        uniform, cuts=_settings(balance="explicit", xcut=(80,))
    )
    alone = _layout((120, 46), (1, 1))

    assert judge_restart(uniform, nodes=1, grid=None).unknown == ""
    assert judge_restart(uniform, nodes=1, grid=None).problem == ""
    assert "cells 1 to 80" in judge_restart(explicit, nodes=1, grid=None).problem
    assert "cells 1 to 120" in judge_restart(alone, nodes=1, grid=None).problem
