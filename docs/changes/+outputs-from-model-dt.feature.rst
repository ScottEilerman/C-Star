A suite step that reads a segment's output through ``outputs-from`` can now write ``{model_dt}``, the segment's time step in seconds, in a page's ``args``.
- the step stops with an error when the segments ran with different time steps, or when the suite sets ``model_dt`` itself
