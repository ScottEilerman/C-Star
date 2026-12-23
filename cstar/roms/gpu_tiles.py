"""How roms-marbl-gpu cuts a grid into tiles, and whether each tile can write its restart.

The GPU model cuts the grid into ``np_xi`` x ``np_eta`` tiles with one set of cuts along
x and one along y (``tile_cuts`` in ``src/host/case_io.F90``). ``&TILE_SETTINGS
tile_balance`` says how: ``uniform`` gives equal widths, ``explicit`` takes the cuts from
the namelist, and ``wet`` (the default) balances the wet cells of the grid file's
``mask_rho`` (``src/shared/tile_balance.F90``), so that a tile with much land is larger
than the others. :func:`tile_cuts` gives the cuts the model will make.

A tile stages its restart record in one buffer whose size is a default (32-bit) integer
(``init_staging`` in ``src/host/his_io.F90``). A larger record wraps the integer, and the
model stops when it writes the first restart, after every step before it:
``io_stage8: record exceeds the double staging capacity``. :func:`judge_restart` tells
whether the largest tile's record fits.

The code mirrored is the same in roms-marbl-gpu 0.2.0, 0.3.0, and 0.3.1.
"""

from __future__ import annotations

import math
from bisect import bisect_right
from dataclasses import dataclass, replace
from functools import lru_cache
from itertools import pairwise
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

from cstar.roms.namelist import GPU_MAX_TILE_CUTS, TileBalance

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from cstar.roms.namelist import GpuTileSettings

GPU_STAGING_LIMIT: Final = 2**31 - 1
"""Most numbers one tile stages for a restart record: the largest 32-bit integer
(``cap_record`` of ``io_init8``, ``src/host/io_server.F90``)."""

GPU_MIN_TILE_WIDTH: Final = 6
"""Fewest cells of a tile along either axis: ``minw``, twice the halo of 2 plus 2
(``tile_cuts`` in ``src/host/case_io.F90``)."""

GPU_MEMORY_FRACTION: Final = 0.92
"""The part of a GPU's memory the ``wet`` cuts may fill by the model's estimate, when
``tile_max_mem_gb`` does not give the limit (``tile_mem_model`` in
``src/host/case_io.F90``)."""

GPU_SMALLEST_MEMORY_GB: Final = 40.0
"""Memory of the smallest GPU C-Star launches the model on, in GB (1e9 bytes), as the
model counts it. Of the systems with a ``gpu`` toolchain, Perlmutter has A100s of 40 GB
(on most of its GPU nodes) and of 80 GB, and Stampede3 has H100s of 96 GB. CUDA reports
a little over 40e9 bytes for the 40 GB card, so what fits here fits there. A job does not
say which GPU it will get, so a tile above this is not judged."""

_WEIGHT_STEP: Final = 1.5
"""What the model multiplies the land weight by while a tile is too large."""

_SWEEPS: Final = 20
"""Most times the model goes over the cuts of both axes."""


class TilesUnknownError(ValueError):
    """The tiles of a run cannot be told; the message says why."""


@dataclass(frozen=True)
class TileCuts:
    """Where the grid is cut: along each axis 0, the last cell of every tile, and so the
    grid's size at the end (``xcut(0:npx)`` and ``ycut(0:npy)`` in the model).
    """

    x: tuple[int, ...]
    y: tuple[int, ...]


@dataclass(frozen=True)
class CutSettings:
    """``&TILE_SETTINGS``, with the memory model's defaults filled in."""

    balance: TileBalance
    land_weight: float
    """Cost of a land cell relative to a wet one."""
    max_cells_ratio: float
    """Largest tile area, as a multiple of the mean; 0 for no limit."""
    max_memory_gb: float
    """Largest estimated memory of a tile; 0 when the model asks the GPU."""
    cell_kb: float
    """Estimated memory of a cell."""
    wet_kb: float
    """Estimated memory a wet cell needs besides."""
    xcut: tuple[int, ...] = ()
    ycut: tuple[int, ...] = ()

    @classmethod
    def of_run(
        cls, tiles: GpuTileSettings, *, levels: int, tracers: int, marbl: bool
    ) -> CutSettings:
        """Read a run's ``&TILE_SETTINGS`` as the model does (``tile_mem_model``).

        Parameters
        ----------
        tiles : GpuTileSettings
            The namelist group.
        levels : int
            The vertical levels.
        tracers : int
            The tracers but temperature and salinity.
        marbl : bool
            Whether the run has MARBL tracers: C-Star then builds the model with
            tracers of 8 bytes instead of 4.

        Returns
        -------
        CutSettings
        """
        wet_kb = 3 * tracers * levels * (8 if marbl else 4) / 1000
        return cls(
            balance=tiles.tile_balance,
            land_weight=tiles.tile_land_weight,
            max_cells_ratio=max(tiles.tile_max_cells_ratio, 0.0),
            max_memory_gb=max(tiles.tile_max_mem_gb, 0.0),
            cell_kb=tiles.tile_mem_cell_kb
            if tiles.tile_mem_cell_kb > 0
            else 0.532 * levels,
            wet_kb=tiles.tile_mem_wet_kb if tiles.tile_mem_wet_kb > 0 else wet_kb,
            xcut=tuple(tiles.tile_xcut or ()),
            ycut=tuple(tiles.tile_ycut or ()),
        )


@dataclass(frozen=True)
class RestartRecord:
    """What sets the size of the restart record of one tile, besides its cells."""

    levels: int
    tracers: int
    """Tracers but temperature and salinity (``ntp``)."""
    pressure_fluxes: bool
    """Whether ``calc_pflx`` is on, which adds three 3-D fields."""

    def numbers(self, nxi: int, neta: int) -> int:
        """Count what a tile that writes `nxi` x `neta` points stages, term by term as
        ``init_staging`` in ``src/host/his_io.F90``: the 2-D fields, the 3-D fields,
        and the lines and values of features that may be on.
        """
        points = nxi * neta
        fields_3d = 4 + self.tracers + 2 + (3 if self.pressure_fluxes else 0)
        return (
            (15 + 2 + 8) * points
            + fields_3d * points * self.levels
            + 4 * (max(nxi, neta) + 2)
            + 64
        )


@dataclass(frozen=True)
class RestartLayout:
    """A run's grid, its tiles, and what a tile writes to a restart.

    The largest tile is the widest strip along x by the widest along y, since every row
    of tiles has the same cuts.
    """

    nx: int
    ny: int
    periodic_x: bool
    periodic_y: bool
    tiles_x: int
    tiles_y: int
    record: RestartRecord
    cuts: CutSettings

    @property
    def follows_mask(self) -> bool:
        """Whether the cuts depend on the land mask of the grid file."""
        return self.cuts.balance == "wet" and self.tiles_x * self.tiles_y > 1

    @property
    def fits_with_any_cuts(self) -> bool:
        """Whether even one tile with the whole grid could write its restart."""
        nxi = self.nx + (0 if self.periodic_x else 2)
        neta = self.ny + (0 if self.periodic_y else 2)
        return self.record.numbers(nxi, neta) <= GPU_STAGING_LIMIT

    @property
    def least_numbers(self) -> int:
        """The size the largest record has at least, wherever the cuts are: the widest
        strip is never narrower than the mean.
        """
        nxi = self.nx + (0 if self.periodic_x else 2)
        neta = self.ny + (0 if self.periodic_y else 2)
        return self.record.numbers(
            math.ceil(nxi / self.tiles_x), math.ceil(neta / self.tiles_y)
        )

    def largest(self, cuts: TileCuts) -> tuple[int, int, int]:
        """Find the tile with the largest restart record.

        Parameters
        ----------
        cuts : TileCuts
            The cuts of the grid.

        Returns
        -------
        tuple[int, int, int]
            Its place along x and along y, from 0, and the numbers it stages.
        """
        nxi = written_widths(cuts.x, periodic=self.periodic_x)
        neta = written_widths(cuts.y, periodic=self.periodic_y)
        i, j = nxi.index(max(nxi)), neta.index(max(neta))
        return i, j, self.record.numbers(nxi[i], neta[j])


@dataclass(frozen=True)
class RestartVerdict:
    """Whether every tile of a run can write its restart: yes when both are empty."""

    problem: str = ""
    """Why the model would stop, and what fits."""
    unknown: str = ""
    """Why it cannot be told."""


def written_widths(cut: Sequence[int], *, periodic: bool) -> list[int]:
    """Count the points each strip of tiles writes along one axis: its cells, and the
    boundary point at each end of the grid (``set_write_bounds`` in
    ``src/host/his_io.F90``), which a periodic axis does not have.

    Parameters
    ----------
    cut : Sequence[int]
        The cuts along the axis, as in :class:`TileCuts`.
    periodic : bool
        Whether the grid is periodic along the axis.

    Returns
    -------
    list[int]
    """
    widths = [end - start for start, end in pairwise(cut)]
    if not periodic:
        widths[0] += 1
        widths[-1] += 1
    return widths


def uniform_cuts(cells: int, tiles: int) -> tuple[int, ...]:
    """Cut an axis into equal widths, the remainder spread over the first tiles
    (``uniform_cuts`` in the model).
    """
    width, rest = divmod(cells, tiles)
    return tuple(k * width + min(k, rest) for k in range(tiles + 1))


def _explicit_cuts(
    cells: int, tiles: int, given: tuple[int, ...], key: str
) -> tuple[int, ...]:
    """Take an axis' cuts from the namelist. The model reads the first ``tiles - 1``,
    and stops at start-up on one that is missing or makes a tile too narrow.
    """
    cut = (0, *given[: tiles - 1], cells)
    if len(cut) != tiles + 1 or any(
        end - start < GPU_MIN_TILE_WIDTH for start, end in pairwise(cut)
    ):
        msg = (
            f"tile_settings {key} {list(cut[1:-1])} does not cut {cells} cells into "
            f"{tiles} tiles of at least {GPU_MIN_TILE_WIDTH}, which stops the model at "
            "start-up"
        )
        raise TilesUnknownError(msg)
    return cut


class WetGrid:
    """The wet cells of a grid, and the ``wet`` cuts that balance them."""

    def __init__(self, wet: Any) -> None:
        """Sum up the wet cells.

        Parameters
        ----------
        wet : numpy.ndarray
            Whether each interior cell is wet, by x, then y.
        """
        import numpy as np

        self.nx, self.ny = wet.shape
        self._weighed: tuple[float, Any] | None = None
        # `_count[i, j]`: the wet cells of the first i columns and j rows, so that four
        # lookups give the cells of any tile
        self._count = np.zeros((self.nx + 1, self.ny + 1), dtype=np.int64)
        self._count[1:, 1:] = wet
        np.cumsum(self._count, axis=0, out=self._count)
        np.cumsum(self._count, axis=1, out=self._count)

    def cuts(self, tiles_x: int, tiles_y: int, settings: CutSettings) -> TileCuts:
        """Cut the grid as the model does with ``tile_balance = 'wet'``.

        The model balances the wet cells plus a weight for every land cell, and raises
        the weight while the largest tile has too many cells or, by its estimate, needs
        too much memory. When only the GPU sets the memory limit, the weight is the
        namelist's as long as the smallest GPU would do.

        Parameters
        ----------
        tiles_x, tiles_y : int
            The number of tiles along each axis.
        settings : CutSettings
            The run's ``&TILE_SETTINGS``.

        Returns
        -------
        TileCuts

        Raises
        ------
        TilesUnknownError
            If the grid is too small for the tiles, or the cuts depend on the GPU's
            memory, which is not known.
        """
        for cells, tiles in ((self.nx, tiles_x), (self.ny, tiles_y)):
            if tiles * GPU_MIN_TILE_WIDTH > cells:
                msg = (
                    f"{cells} cells are too few for {tiles} tiles of at least "
                    f"{GPU_MIN_TILE_WIDTH}, which stops the model at start-up"
                )
                raise TilesUnknownError(msg)
        weight = settings.land_weight
        # as the model reads it: a limit below the mean cannot be met
        most_cells = max(settings.max_cells_ratio, 1.0)
        smallest_gpu = GPU_MEMORY_FRACTION * GPU_SMALLEST_MEMORY_GB
        while True:
            cuts = self._balanced(tiles_x, tiles_y, weight)
            ratio, memory = self._largest(cuts, settings)
            if settings.max_cells_ratio <= 0 or ratio <= most_cells:
                if memory <= (settings.max_memory_gb or smallest_gpu):
                    return cuts
                if not settings.max_memory_gb and weight < 1:
                    msg = (
                        "the model may move its cuts to fit the memory of the GPU, "
                        "which C-Star does not know: it estimates "
                        f"{memory:.1f} GB for the largest tile, and the smallest GPU "
                        f"allows {smallest_gpu:.1f}; tile_settings tile_max_mem_gb "
                        "sets the limit"
                    )
                    raise TilesUnknownError(msg)
            if weight >= 1:
                return cuts
            if weight <= 0:
                msg = (
                    f"with tile_settings tile_land_weight {weight:g} the model does "
                    "not end its search for cuts that fit the limits"
                )
                raise TilesUnknownError(msg)
            weight = min(1.0, weight * _WEIGHT_STEP)

    def _largest(self, cuts: TileCuts, settings: CutSettings) -> tuple[float, float]:
        """Return the largest tile's area, as a multiple of the mean, and the largest
        memory estimate (``tile_mem_model``), in GB.
        """
        import numpy as np

        cells = np.outer(np.diff(cuts.x), np.diff(cuts.y))
        corners = self._count[np.ix_(cuts.x, cuts.y)]
        wet = np.diff(np.diff(corners, axis=0), axis=1)
        memory = (settings.cell_kb * cells + settings.wet_kb * wet) * 1e-6
        ratio = cells.max() * cells.size / (self.nx * self.ny)
        return float(ratio), float(memory.max())

    def _balanced(self, tiles_x: int, tiles_y: int, weight: float) -> TileCuts:
        """Balance the cost of the tiles (``balance_cuts``): from the quantiles of
        each axis, place the cuts of one axis with the other's fixed, in turn, until
        none moves.
        """
        cost = self._cost(max(weight, 0.0))
        x = _seed(cost[:, -1], tiles_x)
        y = _seed(cost[-1, :], tiles_y)
        for _ in range(_SWEEPS):
            before = (x, y)
            x = _best(cost, tiles_x, y)
            y = _best(cost.T, tiles_y, x)
            if (x, y) == before:
                break
        return TileCuts(x, y)

    def _cost(self, weight: float) -> Any:
        """Return the cost of the first i columns and j rows, with land at `weight`.
        The last one is kept: every tiling that is tried starts from the same weight.

        The model adds the cost up cell by cell, so that where two cuts cost the same,
        its rounding can choose the other one. Of 11,000 random masks 4 were cut
        differently, all on grids of a few dozen cells.
        """
        import numpy as np

        if self._weighed is None or self._weighed[0] != weight:
            cells = np.multiply.outer(np.arange(self.nx + 1), np.arange(self.ny + 1))
            cost = weight * cells + (1 - weight) * self._count
            self._weighed = (weight, cost)
        return self._weighed[1]


def _seed(cumulative: Any, tiles: int) -> tuple[int, ...]:
    """Cut an axis at the quantiles of its cumulative cost, then give every tile the
    least width (``seed_cuts`` and ``enforce_width``).
    """
    import numpy as np

    cells = len(cumulative) - 1
    targets = [cumulative[-1] * k / tiles for k in range(1, tiles)]
    found = np.searchsorted(cumulative[1:], targets) + 1
    cut = [0, *(min(int(i), cells) for i in found), cells]
    for k in range(1, tiles):
        cut[k] = max(cut[k], cut[k - 1] + GPU_MIN_TILE_WIDTH)
    for k in range(tiles - 1, 0, -1):
        cut[k] = min(cut[k], cut[k + 1] - GPU_MIN_TILE_WIDTH)
    return tuple(cut)


def _best(cost: Any, tiles: int, fixed: tuple[int, ...]) -> tuple[int, ...]:
    """Place the cuts of the first axis of `cost` so that the largest tile costs least,
    with the cuts of the other axis fixed (``best_cuts``): a binary search on the cost,
    where each try makes every strip as wide as the cost allows.
    """
    cells = cost.shape[0] - 1
    strips = cost[:, fixed[1:]] - cost[:, fixed[:-1]]

    def largest(start: int, end: int) -> float:
        return max(0.0, float((strips[end] - strips[start]).max()))

    def within(bound: float) -> tuple[int, ...] | None:
        cut = [0]
        for k in range(1, tiles):
            start = cut[-1]
            first = start + GPU_MIN_TILE_WIDTH
            last = cells - (tiles - k) * GPU_MIN_TILE_WIDTH
            if first > last or largest(start, first) > bound:
                return None
            ends = range(first, last + 1)
            wide = bisect_right(ends, bound, key=lambda end: largest(start, end))
            cut.append(ends[wide - 1])
        start = cut[-1]
        if cells - start < GPU_MIN_TILE_WIDTH or largest(start, cells) > bound:
            return None
        return (*cut, cells)

    total = float(cost[-1, -1])
    low, high = 0.0, total
    for _ in range(64):
        middle = 0.5 * (low + high)
        if within(middle):
            high = middle
        else:
            low = middle
        if high - low <= 1e-9 * max(total, 1.0):
            break
    return within(high) or _seed(cost[:, -1], tiles)


def read_wet_grid(path: Path, nx: int, ny: int) -> WetGrid | None:
    """Read the land mask of a grid file.

    Parameters
    ----------
    path : Path
        The grid file.
    nx, ny : int
        The interior cells of the run's grid (``llm`` and ``mmm``). An axis of the file
        has two points more, at the boundaries, or as many when it is periodic.

    Returns
    -------
    WetGrid or None
        `None` when the file has no ``mask_rho``; the model then cuts evenly.

    Raises
    ------
    TilesUnknownError
        If the file cannot be read, or its size is not the run's.
    """
    # Lazy import: only needed when a grid is too large for one tile
    import xarray as xr

    try:
        with xr.open_dataset(
            path, decode_cf=False, decode_times=False, create_default_indexes=False
        ) as ds:
            if "mask_rho" not in ds.variables:
                return None
            mask = ds["mask_rho"].values
    except (OSError, ValueError, RuntimeError) as err:
        msg = f"its grid file {path} cannot be read: {err}"
        raise TilesUnknownError(msg) from err
    margins = [
        {cells + 2: 1, cells: 0}.get(size)
        for size, cells in zip(mask.shape, (ny, nx), strict=False)
    ]
    if mask.ndim != 2 or None in margins:
        shape = " x ".join(str(size) for size in reversed(mask.shape))
        msg = (
            f"the mask_rho of its grid file {path} has {shape} points, which does not "
            f"match the namelist's {nx} x {ny} cells"
        )
        raise TilesUnknownError(msg)
    south, west = (margin or 0 for margin in margins)
    return WetGrid(mask[south : south + ny, west : west + nx].T > 0.5)


def tile_cuts(layout: RestartLayout, wet: WetGrid | None) -> TileCuts:
    """Cut the grid as the model will (``tile_cuts`` in ``src/host/case_io.F90``).

    Parameters
    ----------
    layout : RestartLayout
        The run's grid and tiles.
    wet : WetGrid | None
        The wet cells, which only ``wet`` cuts need; `None` when the grid file has no
        ``mask_rho``.

    Returns
    -------
    TileCuts

    Raises
    ------
    TilesUnknownError
        If the model would stop on the cuts, or they cannot be told.
    """
    nx, ny, tiles_x, tiles_y = layout.nx, layout.ny, layout.tiles_x, layout.tiles_y
    settings = layout.cuts
    if tiles_x * tiles_y == 1:
        return TileCuts((0, nx), (0, ny))
    if settings.balance == "explicit":
        return TileCuts(
            _explicit_cuts(nx, tiles_x, settings.xcut, "tile_xcut"),
            _explicit_cuts(ny, tiles_y, settings.ycut, "tile_ycut"),
        )
    if settings.balance == "wet" and wet is not None:
        return wet.cuts(tiles_x, tiles_y, settings)
    return TileCuts(uniform_cuts(nx, tiles_x), uniform_cuts(ny, tiles_y))


def _share(numbers: int) -> str:
    """Word a record's size as a part of the limit."""
    return f"{numbers / GPU_STAGING_LIMIT:.3f}"


def _with_more_tiles(
    layout: RestartLayout, wet: WetGrid | None, nodes: int
) -> Iterator[str]:
    """Name, along each axis, the fewest tiles that fit and spread over the nodes, with
    the GPUs they take. Whether a node has as many is not known here.
    """

    def more_than(tiles: int, cells: int) -> range:
        most = min(GPU_MAX_TILE_CUTS, cells // GPU_MIN_TILE_WIDTH)
        return range(tiles + 1, most + 1)

    for candidates in (
        [replace(layout, tiles_x=n) for n in more_than(layout.tiles_x, layout.nx)],
        [replace(layout, tiles_y=n) for n in more_than(layout.tiles_y, layout.ny)],
    ):
        for more in candidates:
            if (
                more.tiles_x * more.tiles_y % nodes
                or more.least_numbers > GPU_STAGING_LIMIT
            ):
                continue
            try:
                *_, numbers = more.largest(tile_cuts(more, wet))
            except TilesUnknownError:
                continue
            if numbers <= GPU_STAGING_LIMIT:
                yield (
                    f"{more.tiles_x} x {more.tiles_y} on "
                    f"{more.tiles_x * more.tiles_y} GPUs ({_share(numbers)} of the "
                    "limit)"
                )
                break


def _problem(
    layout: RestartLayout, cuts: TileCuts | None, wet: WetGrid | None, nodes: int
) -> str:
    """Say which tile is too large, and what fits.

    Parameters
    ----------
    layout : RestartLayout
        The run's grid and tiles.
    cuts : TileCuts | None
        The cuts of the grid; `None` when no cuts would do.
    wet : WetGrid | None
        The wet cells, if the model cuts by them and they are known; more tiles are
        cut evenly otherwise.
    nodes : int
        The nodes of the run, over which the tiles must spread evenly.

    Returns
    -------
    str
    """
    tiles = f"{layout.tiles_x} x {layout.tiles_y}"
    if cuts is None:
        numbers = layout.least_numbers
        largest = (
            f"wherever the grid is cut, the largest of its {tiles} tiles needs at least"
        )
    else:
        i, j, numbers = layout.largest(cuts)
        largest = (
            f"the largest of its {tiles} tiles (cells {cuts.x[i] + 1} to "
            f"{cuts.x[i + 1]} along x and {cuts.y[j] + 1} to {cuts.y[j + 1]} along y) "
            "needs"
        )
    lines = [
        "The GPU model would stop when it writes its first restart, after every step "
        "before it: a tile stages its restart record in one buffer of at most "
        f"{GPU_STAGING_LIMIT:,} numbers (a 32-bit integer), and {largest} {numbers:,}, "
        f"{_share(numbers)} of the limit."
    ]

    even = replace(layout, cuts=replace(layout.cuts, balance="uniform"))
    if more := " or ".join(_with_more_tiles(layout if wet else even, wet, nodes)):
        how = "" if wet else ", with tile_settings tile_balance: uniform"
        lines.append(
            f"More tiles (tiling n_procs_x x n_procs_y) fit: {more}{how}. Raise the "
            "nodes if a node has fewer GPUs than its share."
        )
    even_cuts = tile_cuts(even, None)
    *_, numbers = even.largest(even_cuts)
    if numbers <= GPU_STAGING_LIMIT and even_cuts != cuts:
        given = "".join(
            f", {key}: {list(cut[1:-1])}"
            for key, cut in (("tile_xcut", even_cuts.x), ("tile_ycut", even_cuts.y))
            if len(cut) > 2
        )
        lines.append(
            f"So do {tiles} tiles of equal cells ({_share(numbers)} of the limit), "
            "though the GPU with the most wet cells then sets the pace: "
            f"namelist_overrides: {{tile_settings: {{tile_balance: explicit{given}}}}}"
        )
    lines.append(
        "Or run fewer tracers, or set basic_output_settings wrt_file_rst: false for a "
        "run nothing continues from."
    )
    return "\n".join(lines)


@lru_cache(maxsize=256)
def _judged(
    layout: RestartLayout,
    nodes: int,
    grid: Path | None,
    _version: tuple[int, int],
    no_mask: str,
) -> RestartVerdict:
    """Judge a layout with the grid file, once for a file of one time and size: a
    chain's steps share a grid, and each is checked more than once. `no_mask` says why
    there is no `grid`.
    """
    wet = None
    try:
        if grid is not None:
            wet = read_wet_grid(grid, layout.nx, layout.ny)
    except TilesUnknownError as err:
        no_mask = str(err)
    if no_mask and layout.follows_mask:
        return _without_cuts(layout, nodes, no_mask)
    try:
        cuts = tile_cuts(layout, wet)
    except TilesUnknownError as err:
        return _without_cuts(layout, nodes, str(err))
    if layout.largest(cuts)[2] <= GPU_STAGING_LIMIT:
        return RestartVerdict()
    return RestartVerdict(problem=_problem(layout, cuts, wet, nodes))


def _without_cuts(layout: RestartLayout, nodes: int, why: str) -> RestartVerdict:
    """Judge a layout whose cuts cannot be told: only that no cuts would do is sure."""
    if layout.least_numbers <= GPU_STAGING_LIMIT:
        return RestartVerdict(unknown=why)
    return RestartVerdict(problem=_problem(layout, None, None, nodes))


def judge_restart(
    layout: RestartLayout, *, nodes: int, grid: str | None
) -> RestartVerdict:
    """Tell whether the largest tile's restart record fits the model's buffer.

    The grid file is read only when the answer depends on its land mask.

    Parameters
    ----------
    layout : RestartLayout
        The run's grid and tiles.
    nodes : int
        The nodes of the run, for the layouts to propose.
    grid : str | None
        The location of the grid file; `None` when it is yet to be made.

    Returns
    -------
    RestartVerdict
    """
    if layout.fits_with_any_cuts:
        return RestartVerdict()
    path, version, no_mask = None, (0, 0), ""
    if layout.cuts.balance == "wet" and grid is None:
        no_mask = "its tiles follow the land mask of a grid file that is yet to be made"
    elif layout.cuts.balance == "wet" and grid is not None:
        file = Path(grid.removeprefix("file://")).expanduser()
        try:
            stat = file.stat()
        except OSError:
            no_mask = (
                f"its tiles follow the land mask of {grid}, which is not on this "
                "machine or cannot be read"
            )
        else:
            path, version = file, (stat.st_mtime_ns, stat.st_size)
    return _judged(layout, nodes, path, version, no_mask)
