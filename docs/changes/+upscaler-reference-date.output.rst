``upscaled_cdr.nc`` now records the model reference date of the ``_uscl`` files it was made from, in a ``model_reference_date`` attribute and in the ``cdr_time`` units, which were always labelled 2000-01-01.
- The ``cdr_time`` values are unchanged; files that record different reference dates are refused, and files that record none keep the old units with a warning.
