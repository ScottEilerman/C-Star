Output files that do not divide the restart period (records per file times output period) are now refused before any job starts or any input is made.
- A Forge blueprint is refused by ``cstar blueprint check``, ``cstar workplan check``, ``submit`` and the Forge run for any such output stream; before, only the end of the make refused it. A run with ``--only-inputs`` or ``--no-configure`` warns and goes on.
- A ``ucla_roms_gpu`` step for roms-marbl-gpu 0.2.0 or later is now also refused for BGC (with MARBL), CDR, CDR-LiTE, gas exchange, random, sponge tuning and child extraction output.
