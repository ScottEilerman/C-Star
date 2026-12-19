``upscaled_cdr.nc`` now records the model reference date of the ``_uscl`` files it was made from, in a ``model_reference_date`` attribute and in the ``cdr_time`` units, which were always labelled 2000-01-01.
- The ``cdr_time`` values are unchanged; files that record different reference dates are refused, and files that record none keep the old units with a warning.
- A ``ucla_roms`` run whose namelist ``reference_date`` differs from the recorded date is now refused before ROMS starts, where before ROMS applied the release at shifted times.
