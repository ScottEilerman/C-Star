An experimental ``ocean_metrics`` check with a ``suite_file`` can read the segments' averaged output (``_avg``, ``_bgc_avg``, ``_cdr``), not only their restarts: ``streams`` names the ROMS stream each of the suite's ``refresh:`` sources reads.
- A link in an output directory whose target is gone counts as a missing file. The check says so instead of leaving the file out.
