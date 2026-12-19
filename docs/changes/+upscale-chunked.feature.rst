``upscale_chain`` upscales a run split into time chunks: give it each level's list of steps from ``chunk_steps``, and it makes one upscaler step and a ``<parent>_up`` chain with the child's chunk end dates.
- ``up_blueprints`` names, for every parent level, the blueprint its ``<parent>_up`` steps run, such as one Forge made with the CDR mode ``upscaled``.
- ``up_starts`` names the step a ``<parent>_up`` chain continues from, for a parent that spins up before the child starts.
- A parent split into chunks must end them where the child's chunks end.
