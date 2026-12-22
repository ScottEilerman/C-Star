from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Final

from cstar.base.exceptions import CstarError
from cstar.base.external_codebase import ExternalCodeBase
from cstar.base.utils import _run_cmd
from cstar.io.source_data import SourceData

MARBL_SUBMODULE: Final = "MARBL"
"""The MARBL submodule's name in the repository, which is also its directory."""

MARBL_SOURCE_SENTINEL: Final = f"{MARBL_SUBMODULE}/src/marbl_interface.F90"
"""A file of the MARBL submodule's source that the GPU build compiles
(`marbl_interface` in the Makefile's `MARBL_NAMES`), relative to the clone's root.
A clone that has not fetched the submodule has the empty directory only."""

CODEBASE_KEY: Final = "roms"
"""The codebase's directory under a simulation's `input/codebases` (its `key`, as
`ExternalCodeBase` derives it from `ROMS_GPU_ROOT`). Spelled once here so the
application can declare the executable's path without building a codebase."""


class ROMSGpuExternalCodeBase(ExternalCodeBase):
    """An implementation of the ExternalCodeBase class for roms-marbl-gpu, the
    CUDA-Fortran port of UCLA ROMS.

    The repository holds MARBL as a git submodule, which the model's build
    compiles into the executable, so configuring this codebase fetches the
    submodule, through the repository cache like any other source. Nothing is
    compiled here: `ROMSGpuSimulation.build` compiles the model, once the
    namelist has fixed the build's constants.

    Methods:
    --------
    get()
        inherited from ExternalCodeBase.get() to clone the roms-marbl-gpu repository
    configure()
        overrides ExternalCodeBase.configure() to set the environment and fetch the MARBL submodule
    """

    @property
    def _default_source_repo(self) -> str:
        return "https://github.com/CWorthy-ocean/roms-marbl-gpu.git"

    @property
    def _default_checkout_target(self) -> str:
        return "0.2.0"

    @property
    def root_env_var(self) -> str:
        return "ROMS_GPU_ROOT"

    @property
    def key(self) -> str:
        """The codebase's directory under a simulation's `input/codebases`."""
        return CODEBASE_KEY

    def _configure(self) -> None:
        """Fetch the MARBL submodule the GPU build compiles, and MARBL's own submodules.

        A plain clone of the repository leaves the submodule's directory empty. The
        commit the repository records is staged there from the repository cache, and
        `git submodule update` then has nothing left to fetch. When the cache cannot
        supply that commit, `git submodule update` fetches it from the network.
        """
        self._export_env()
        assert self.working_copy is not None  # verified by ExternalCodeBase.configure()

        try:
            self._stage_marbl(self.working_copy.path)
        except (CstarError, RuntimeError, ValueError, OSError) as ex:
            self.log.warning(
                "Could not stage the MARBL submodule of roms-marbl-gpu from the "
                "repository cache; fetching it with git instead: %s",
                ex,
            )

        _run_cmd(
            "git submodule update --init --recursive",
            cwd=self.working_copy.path,
            msg_pre="Fetching the MARBL submodule of roms-marbl-gpu...",
            msg_post="Fetched the MARBL submodule",
            msg_err="Error when fetching the MARBL submodule of roms-marbl-gpu.",
            raise_on_error=True,
        )

    def _stage_marbl(self, root: Path) -> None:
        """Stage the MARBL commit that the clone at `root` records, unless its
        directory already holds something.

        Parameters
        ----------
        root : Path
            The clone of roms-marbl-gpu
        """
        marbl_dir = root / MARBL_SUBMODULE
        if marbl_dir.exists() and any(marbl_dir.iterdir()):
            return

        # `init` works out the address, which can be relative to the clone's remote
        _run_cmd(
            f"git submodule init -- {MARBL_SUBMODULE}", cwd=root, raise_on_error=True
        )
        url = _run_cmd(
            f"git config submodule.{MARBL_SUBMODULE}.url", cwd=root, raise_on_error=True
        )
        commit = _run_cmd(
            f"git rev-parse HEAD:{MARBL_SUBMODULE}", cwd=root, raise_on_error=True
        )
        # moved into place whole: git reports nothing wrong with a half-copied MARBL
        with TemporaryDirectory(dir=root / ".git", prefix="marbl-") as staging:
            staged = SourceData(url, commit).stage(Path(staging) / MARBL_SUBMODULE)
            staged.path.rename(marbl_dir)

    def _is_built_at(self, root: Path) -> bool:
        # Nothing is compiled by this codebase; what it must hold is the
        # submodule's source (the build itself is checked by the simulation)
        return (root / MARBL_SOURCE_SENTINEL).is_file()
