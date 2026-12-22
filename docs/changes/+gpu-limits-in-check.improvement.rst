``cstar workplan check`` and ``cstar workplan submit`` refuse a ``ucla_roms_gpu`` step that the GPU model would stop on, before any job is queued.
- They refuse more than 128 passive tracers (MARBL's included), an output record of more than 256 variables, more than 64 forcing files in the step's window, a boundary export that does not fit the run, monthly averages or restarts, and carbonate sensitivities that do not span a CDR-LiTE step.
- A step whose blueprint a Forge step has yet to write is checked too, from the Forge blueprint and the step's overrides; what cannot be known yet is a warning.
- A gap in sensitivity files that a blueprint lists itself is only a warning, as are the tracer and record limits of ``v0.1.3-beta``, which C-Star cannot check.
- ``cstar blueprint check`` applies the same limits to one blueprint, over its own dates, when its namelist is a file on this machine, and the launch of the run applies them again.
