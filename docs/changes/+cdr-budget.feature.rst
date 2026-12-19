``cdr_metrics`` can add a carbon budget with open-boundary export to ``cdr_metrics.nc``, from the ``_uscl`` output of the runs.
- A domain gives ``boundary_sources`` (its ``_uscl`` output) and, optionally, ``region_mask`` (a netCDF file of 0/1 region masks); the blueprint schema is now ``1.2.0``, and earlier blueprints load and hash as before.
- The ``_cdr`` output must also hold ``hALK``, ``hALK_ALT_CO2``, ``hDIC``, ``hDIC_ALT_CO2``, ``ALK_ALT_source`` and ``DIC_ALT_source``; a missing one is reported with the ROMS setting that writes it.
- It needs a roms-tools whose ``compute_cdr_metrics`` accepts ``boundary``; with an older one, a domain that asks for the budget stops the application before it loads any output.
