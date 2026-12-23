"""Describe the run a Forge blueprint will emit, before Forge generates its inputs.

A workplan's GPU steps usually take their blueprint from a Forge step
(``blueprint: {from_step: ...}``), so what they will run with is visible only in
the Forge blueprint. :func:`emitted_run` gives the part of it the Forge blueprint
decides: the namelist values that say what the run writes, the run dates and
tiling, and which forcing sources get files.
"""

from __future__ import annotations

import copy
import warnings
from collections.abc import Iterator, Mapping
from typing import TYPE_CHECKING, Any, Final

from cstar.applications.core import EmittedRun, GeneratedForcing
from cstar.applications.forge.engine import known_derived_values
from cstar.applications.forge.namelist_model import (
    GPU_PRECHECK_SECTIONS,
    canonical_output_sections_for_precheck,
    namelist_ref_for_application,
    namelist_schema_for,
    run_time_settings_for_ref,
)
from cstar.applications.ucla_roms_gpu.models import APP_NAME as GPU_APP_NAME
from cstar.roms.namelist import (
    RomsNamelistBase,
    gpu_namelist_schema_for_ref,
    namelist_schema_for_ref,
    release_ref_for_remote,
)

if TYPE_CHECKING:
    from cstar.applications.forge.blueprint import ForgeBlueprint, SourceSpec

EMITTED_RUN_SECTIONS: Final[tuple[str, ...]] = (
    *GPU_PRECHECK_SECTIONS,
    "ts_output",
    "extract_data",
    "implicit_fs",
    "calc_pflx",
    "sponge_tune",
    "random_output",
    "cdr_frc",
    "cdr_lite",
    "upscale_output",
    "time_stepping",
)
"""The Forge sections that decide what a run writes and which files it needs:
those the GPU model's start-up checks read, and those behind the size of its
output records, its boundary extraction and export, its carbonate sensitivities,
and its time step."""

_MONTHLY_SOURCES: Final = frozenset({"ERA5", "GLORYS"})
"""Sources whose records are daily or closer, which roms-tools writes as one file
per calendar month; it decides the others' grouping from their record spacing."""


def _tracer_counts(releases: list[Any]) -> dict[str, int]:
    """Count the CDR-LiTE tracers roms-tools gives a set of releases.

    Each ``cdr_lite`` release gets its own: an alkalinity/DIC pair when it adds
    alkalinity, else one DIC tracer (``CDRForcing`` in roms-tools).
    """
    lite = [
        release.get("tracer_fluxes") or {}
        for release in releases
        if isinstance(release, Mapping) and release.get("tracer_set") == "cdr_lite"
    ]
    pairs = sum("ALK" in fluxes for fluxes in lite)
    return {"nt_cdr_oae": pairs, "nt_cdr_dor": len(lite) - pairs}


def _settings_after_generation(cfg: ForgeBlueprint) -> tuple[dict[str, Any], str]:
    """Return the stored settings with the values generation will write, as far as
    the blueprint fixes them, and why the CDR tracers cannot be counted (or "").
    """
    settings = copy.deepcopy({"cppdefs": {}, **cfg.model_settings})
    derived = known_derived_values(cfg)
    if cfg.domain.is_parent:
        derived["extract_data"]["do_extract"] = True
    derived["river_frc"] = {"river_source": bool(cfg.forcing.river)}
    uncounted = ""
    if cfg.cdr.mode != "none":
        derived["cdr_frc"] = {"cdr_source": True}
    if cfg.cdr.mode in ("simple", "yaml"):
        releases = (cfg.cdr.cdr_forcing or {}).get("releases") or []
        derived["param"].update(_tracer_counts(releases))
    elif cfg.cdr.mode == "netcdf" and settings["cppdefs"].get("cdr_lite"):
        uncounted = "the CDR tracers are read off the CDR forcing file"
    if settings["cppdefs"].get("cdr_lite"):
        # Forge switches the stream on: nothing else holds the tracers' results
        derived["cdr_lite_output"] = {"do_cdr_lite_output": True}
    for section, values in derived.items():
        if values:
            settings.setdefault(section, {}).update(values)
    return settings, uncounted


def _written_settings(
    settings: Mapping[str, Mapping[str, Any]], schema: type[RomsNamelistBase]
) -> dict[str, dict[str, Any]]:
    """Add the keys Forge does not model at the values its namelist gives them.

    Forge writes every key of the schema, so a key it leaves alone reaches the
    model at the schema's default, which is not always the model's own.
    """
    written: dict[str, dict[str, Any]] = {}
    for group, field in schema.model_fields.items():
        fields = getattr(field.annotation, "model_fields", {})
        written[group] = {
            key: info.get_default(call_default_factory=True)
            for key, info in fields.items()
            if not info.is_required()
        } | dict(settings.get(group) or {})
    return written


def _generated_forcing(cfg: ForgeBlueprint) -> Iterator[GeneratedForcing]:
    """Name the forcing sources Forge writes files for, one entry per source."""

    def grouping(source: SourceSpec) -> bool | None:
        if source.climatology:
            return False
        if source.path is None and source.name in _MONTHLY_SOURCES:
            # a restoring source is averaged to monthly means unless told not to be
            return None if source.time_resolution == "monthly" else True
        return None

    for item in cfg.forcing.surface:
        yield GeneratedForcing("surface", grouping(item.source))
    if (boundary := cfg.forcing.boundary) is not None:
        yield GeneratedForcing("boundary", grouping(boundary.source))
        for bgc in boundary.bgc_sources:
            yield GeneratedForcing("boundary", grouping(bgc.source))
    for _ in cfg.forcing.tidal:
        yield GeneratedForcing("tidal", False)
    for _ in cfg.forcing.river:
        yield GeneratedForcing("river", None)


def emitted_run(cfg: ForgeBlueprint) -> EmittedRun:
    """Describe the run of the blueprint Forge emits for ``cfg``.

    Reads only the blueprint. A commit-hash ``code.roms`` pin is resolved to its
    release tag, as Forge resolves it.

    Parameters
    ----------
    cfg : ForgeBlueprint
        The Forge blueprint, its overrides applied.

    Returns
    -------
    EmittedRun

    Raises
    ------
    ValueError
        If a settings section is invalid for the pinned release, or the release
        is one Forge does not emit for.
    """
    pin = cfg.code.roms.commit or cfg.code.roms.branch
    if pin:
        pin = release_ref_for_remote(cfg.code.roms.location, pin)
    is_gpu = cfg.emitted_application == GPU_APP_NAME
    with warnings.catch_warnings():
        # `blueprint_problems` warned about a pin that is not a release tag
        warnings.simplefilter("ignore", UserWarning)
        tier = run_time_settings_for_ref(
            namelist_ref_for_application(cfg.emitted_application, pin)
        )
        schema = (gpu_namelist_schema_for_ref if is_gpu else namelist_schema_for_ref)(
            pin
        )
    settings, uncounted = _settings_after_generation(cfg)
    blueprint: dict[str, Any] = {
        "runtime_params": {
            "start_date": cfg.run.start_date,
            "end_date": cfg.run.end_date,
        }
    }
    if cfg.tiling is not None:
        blueprint["tiling"] = cfg.tiling.model_dump()
    if (grid := cfg.domain.grid_file) is not None:
        # the run gets Forge's copy of it, with the same land mask
        blueprint["grid"] = {"data": [{"location": grid.location}]}
    if (sensitivity := cfg.carbonate_sensitivity) is not None:
        blueprint["forcing"] = {
            "carbonate_sensitivity": {
                "data": [{"location": f.location} for f in sensitivity.files]
            }
        }
    return EmittedRun(
        blueprint=blueprint,
        settings=_written_settings(
            canonical_output_sections_for_precheck(
                settings,
                tier,
                sections=EMITTED_RUN_SECTIONS,
                cppdefs=settings["cppdefs"],
                application=cfg.emitted_application,
            ),
            namelist_schema_for(tier),
        ),
        namelist_schema=schema,
        forcing=tuple(_generated_forcing(cfg)),
        uncounted_tracers=uncounted,
    )
