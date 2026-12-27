"""The ``idealized_box`` application: write the input files of a flat, uniform box.

`roms_tools.IdealizedBox` owns the arguments, their defaults and their rules; this
application hands it the blueprint's ``box`` mapping.
"""

import typing as t
from collections.abc import Sequence
from pathlib import Path

from cstar.applications.core import (
    ApplicationDefinition,
    ArtifactKind,
    ArtifactSpec,
    RunnerResult,
    register_application,
)
from cstar.base.utils import lazy_import
from cstar.entrypoint.runner import BlueprintRunner
from cstar.execution.file_system import JobFileSystemManager
from cstar.execution.handler import ExecutionStatus
from cstar.orchestration.models import Blueprint

roms_tools = lazy_import("roms_tools")

APP_NAME: t.Final[str] = "idealized_box"
"""The unique identifier for the idealized_box application type."""
_APP_NAME_LONG: t.Final[str] = "Idealized Box Input Writer"
"""The long-form application name."""

GRID_FILE: t.Final[str] = "box_grid.nc"
"""The name of the grid file in the step's `output/` directory."""
INITIAL_CONDITIONS_FILE: t.Final[str] = "box_initial_conditions.nc"
"""The name of the initial conditions file in the step's `output/` directory."""
SURFACE_FORCING_FILE: t.Final[str] = "box_surface_forcing.nc"
"""The name of the surface forcing file in the step's `output/` directory."""


class IdealizedBoxBlueprint(Blueprint):
    """A blueprint for writing the input files of a flat, horizontally uniform box."""

    application: str = APP_NAME
    """The application identifier."""
    box: dict[str, t.Any]
    """The keyword arguments of `roms_tools.IdealizedBox`."""
    schema_version: str = "1.0.0"
    """The current schema version for this blueprint."""


def _make_box(arguments: dict[str, t.Any]) -> t.Any:
    """Build the `roms_tools.IdealizedBox` the arguments describe.

    Parameters
    ----------
    arguments : dict
        The blueprint's `box` mapping. roms-tools reads a date given as a string,
        a date or a datetime, so dates are not converted here.

    Returns
    -------
    roms_tools.IdealizedBox

    Raises
    ------
    ValueError
        If the installed roms-tools has no `IdealizedBox`, or it refuses a value.
    TypeError
        If it refuses the name of an argument, or one is missing.
    OverflowError
        If it cannot hold a number.
    """
    cls = getattr(roms_tools, "IdealizedBox", None)
    if cls is None:
        msg = (
            f"The {APP_NAME} application needs roms_tools.IdealizedBox, which the "
            f"installed roms-tools {roms_tools.__version__} does not have. Install "
            "a roms-tools release that has it."
        )
        raise ValueError(msg)
    return cls(**arguments)


class IdealizedBoxRunner(BlueprintRunner[IdealizedBoxBlueprint]):
    """Worker class that writes the three input files of a box."""

    application: str = APP_NAME
    """The application identifier."""

    @t.override
    async def run(self) -> RunnerResult[IdealizedBoxBlueprint]:
        """Write the grid, initial conditions and surface forcing files.

        Returns
        -------
        RunnerResult
            The result of the blueprint processing.
        """
        output_dir = JobFileSystemManager(
            self.blueprint.effective_working_dir
        ).output_dir
        paths = _make_box(self.blueprint.box).save(
            output_dir,
            grid_name=GRID_FILE,
            initial_conditions_name=INITIAL_CONDITIONS_FILE,
            surface_forcing_name=SURFACE_FORCING_FILE,
        )
        self.log.info("Wrote %s", ", ".join(str(path) for path in paths))
        self.add_state(ExecutionStatus.COMPLETED)
        return self.result


@register_application
class IdealizedBoxApplication(
    ApplicationDefinition[IdealizedBoxBlueprint, IdealizedBoxRunner],
):
    """Register the components that write the input files of a box."""

    name = APP_NAME
    long_name = _APP_NAME_LONG
    runner = IdealizedBoxRunner
    blueprint = IdealizedBoxBlueprint

    @t.override
    def blueprint_problems(self, blueprint: IdealizedBoxBlueprint) -> Sequence[str]:
        """Name what roms-tools refuses in the box, by building it.

        Parameters
        ----------
        blueprint : IdealizedBoxBlueprint
            The blueprint to check.

        Returns
        -------
        Sequence[str]
            roms-tools' message, or nothing when the box can be built.
        """
        try:
            _make_box(blueprint.box)
        except (TypeError, ValueError, OverflowError) as ex:
            return [f"box: {ex}"]
        return []

    @t.override
    def artifacts(self, blueprint: IdealizedBoxBlueprint) -> Sequence[ArtifactSpec]:
        """Declare the three files an idealized_box run leaves.

        Parameters
        ----------
        blueprint : IdealizedBoxBlueprint
            The blueprint of the idealized_box step.

        Returns
        -------
        Sequence[ArtifactSpec]
            The grid, initial conditions and surface forcing files.
        """
        # a manager on a placeholder root only spells the layout; it touches no disk
        fs = JobFileSystemManager(Path("/"))
        output = fs.output_dir.relative_to(fs.root_dir)
        return [
            ArtifactSpec(kind=kind, pattern=(output / name).as_posix())
            for kind, name in (
                (ArtifactKind.grid, GRID_FILE),
                (ArtifactKind.initial_conditions, INITIAL_CONDITIONS_FILE),
                (ArtifactKind.surface_forcing, SURFACE_FORCING_FILE),
            )
        ]
