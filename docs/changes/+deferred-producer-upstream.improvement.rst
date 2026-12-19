More workplans now validate: the step that produces a deferred blueprint (``from_step``) may be any step upstream of the step that reads it, not only one in its own ``depends_on``.
- This holds for a step of another run (``<step>@<alias>``) too.
- A workplan that ``chunk_steps`` builds from a step with a deferred blueprint now passes ``cstar workplan check``.
- A chain submitted as one job array may list the producer on every segment, not only on the first.
