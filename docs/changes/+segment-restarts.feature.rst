``chunk_steps`` takes ``segment_restarts``, which restarts each chunk at its own end without ``monthly_restarts``, so ``ucla_roms_gpu`` runs can be chained in calendar months.
- Each chunk sets ``output_period_rst`` to its length and the records per file of each output stream you name, so that stream divides it.
- An output period that does not divide a chunk's length raises, as does giving ``restart_cadence`` too.
