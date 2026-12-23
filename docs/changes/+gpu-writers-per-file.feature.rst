``tiling.writers_per_file`` in a ``ucla_roms_gpu`` blueprint sets how many writer ranks write one output file together, so a restart too large for one node's memory can be shared by writers on several nodes.
- It must divide the run's writers (``writers_per_node`` times ``nodes``); another number is refused when the blueprint is read.
- Without it the launch command is unchanged: the model uses half of the writers, at most 4, or ``ROMS_GPU_IO_GROUP`` if the job's environment sets it.
- The ``ucla_roms_gpu`` blueprint schema moves to 2.1.0; older 2.x blueprints load and run as before.
