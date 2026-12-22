import typing as t
from pathlib import Path
from typing import TYPE_CHECKING, override

from cstar.applications.core import (
    ApplicationDefinition,
    BuildSupport,
    register_application,
)
from cstar.applications.ucla_roms.app import (
    RomsSimulationRunner,
    roms_artifacts,
    roms_protected_variables,
)
from cstar.applications.ucla_roms.transforms import (
    CarbonateSensitivityDirective,
    ContinuanceDirective,
    NestingDirective,
)
from cstar.applications.ucla_roms_gpu.migration import UclaRomsGpuSchemaAdapterV1V2
from cstar.applications.ucla_roms_gpu.models import (
    APP_NAME,
    TOOLCHAIN,
    UclaRomsGpuBlueprint,
)
from cstar.applications.ucla_roms_gpu.resume import prepare_resume_blueprint
from cstar.roms.file_system import RomsFileSystemManager
from cstar.roms.gpu_external_codebase import CODEBASE_KEY

if TYPE_CHECKING:
    from collections.abc import Sequence

    from cstar.applications.core import ArtifactSpec, StepFindings
    from cstar.orchestration.orchestration import LiveWorkplan
    from cstar.roms.simulation import ROMSSimulation

_APP_NAME_LONG: t.Literal["UCLA-ROMS GPU simulation runner"] = (
    "UCLA-ROMS GPU simulation runner"
)


class UclaRomsGpuRunner(RomsSimulationRunner[UclaRomsGpuBlueprint]):
    """Worker class to run c-star simulations on GPUs."""

    @classmethod
    @override
    def _simulation_class(cls) -> "type[ROMSSimulation]":
        from cstar.roms.gpu_simulation import ROMSGpuSimulation

        return ROMSGpuSimulation

    @classmethod
    @override
    def _resume_blueprint(cls, blueprint_uri: str) -> str:
        return prepare_resume_blueprint(blueprint_uri)


@register_application
class UclaRomsGpuApplication(
    ApplicationDefinition[UclaRomsGpuBlueprint, UclaRomsGpuRunner]
):
    name: str = APP_NAME
    long_name: str = _APP_NAME_LONG
    runner = UclaRomsGpuRunner
    blueprint = UclaRomsGpuBlueprint
    directives = (
        ContinuanceDirective,
        NestingDirective,
        CarbonateSensitivityDirective,
    )
    resumable = True
    pre_runnable = True
    build_support = BuildSupport.IN_JOB
    toolchain = TOOLCHAIN
    migrations = (UclaRomsGpuSchemaAdapterV1V2,)

    @override
    def clobbered_dirs(self, root: Path) -> "Sequence[Path]":
        """Name the directory a clobbered GPU ROMS step empties.

        Parameters
        ----------
        root : Path
            The step's working directory.

        Returns
        -------
        Sequence[Path]
            The step's `output/` directory.
        """
        return (RomsFileSystemManager(root).output_dir,)

    @override
    def blueprint_problems(self, blueprint: UclaRomsGpuBlueprint) -> "Sequence[str]":
        """Name what in the blueprint's namelist the GPU model stops on.

        Parameters
        ----------
        blueprint : UclaRomsGpuBlueprint
            The blueprint to check.

        Returns
        -------
        Sequence[str]
            One message per limit broken; empty when the namelist is not a file on
            this machine, which `blueprint_warnings` says.
        """
        # deferred: the checks read the namelist and other steps' files
        from cstar.applications.ucla_roms_gpu.workplan_check import blueprint_findings

        return blueprint_findings(blueprint)[0]

    @override
    def blueprint_warnings(self, blueprint: UclaRomsGpuBlueprint) -> "Sequence[str]":
        """Name what in the blueprint's namelist is legal and probably unintended.

        Parameters
        ----------
        blueprint : UclaRomsGpuBlueprint
            A blueprint without problems.

        Returns
        -------
        Sequence[str]
            One message per warning, one of them for a namelist that could not be
            checked.
        """
        from cstar.applications.ucla_roms_gpu.workplan_check import blueprint_findings

        return blueprint_findings(blueprint)[1]

    @override
    def workplan_findings(self, workplan: "LiveWorkplan") -> "Sequence[StepFindings]":
        """Check the GPU steps' forcing files, carbonate sensitivities, and deferred
        blueprints against the GPU model's limits.

        Parameters
        ----------
        workplan : LiveWorkplan
            The transformed workplan.

        Returns
        -------
        Sequence[StepFindings]
            One entry per GPU step with a problem or a warning.
        """
        from cstar.applications.ucla_roms_gpu.workplan_check import workplan_findings

        return workplan_findings(workplan)

    @override
    def artifacts(self, blueprint: UclaRomsGpuBlueprint) -> "Sequence[ArtifactSpec]":
        """Declare the files a GPU UCLA-ROMS run leaves in its step root.

        Parameters
        ----------
        blueprint : UclaRomsGpuBlueprint
            The blueprint of the GPU UCLA-ROMS step.

        Returns
        -------
        Sequence[ArtifactSpec]
            The joined output files by stream (the streams other steps consume
            under their own kinds), the namelist and MARBL configuration the
            model read, the GPU executable and the run log. The model has no
            `cppdefs.opt`, so none is declared.
        """
        # resolved when asked, not at import, because `cstar.roms.gpu_simulation`
        # imports this package
        from cstar.roms.gpu_simulation import GPU_BUILD_DIR_NAME, GPU_EXECUTABLE_NAME

        # a manager on a placeholder root only spells the layout; it touches no disk
        fs = RomsFileSystemManager(Path("/"))
        return roms_artifacts(
            fs,
            executable=fs.codebase_subdir(CODEBASE_KEY)
            / GPU_BUILD_DIR_NAME
            / GPU_EXECUTABLE_NAME,
        )

    @override
    def protected_variables(self) -> "Sequence[str]":
        """Name the variables compression keeps exact: the same as for CPU UCLA-ROMS
        output, which the GPU model writes in the same streams.

        Returns
        -------
        Sequence[str]
            Variable names and glob patterns (`roms_protected_variables`).
        """
        return roms_protected_variables()
