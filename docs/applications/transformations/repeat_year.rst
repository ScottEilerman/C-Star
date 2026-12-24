.. _repeat-year:

Repeating a year of carbonate sensitivities
===========================================

A CDR-LiTE run reads its carbonate sensitivities, ``ddic_dco2`` and
``ddic_dalk``, from the ``_cdrgas`` files of an earlier run with MARBL. To run
it for longer than that earlier run, ``repeat_year`` copies one year of those
files to later years, with new dates.

What it does
------------

``repeat_year`` writes one file for each year you ask for, named like the
source files (for example ``output_cdrgas.20110101120000.nc``), in the step's
``output`` directory:

- Every record keeps its month, day and time of day. Its values are copied
  unchanged.
- A 29 February takes the records of 28 February when the source year is not a
  leap year, and is left out of a common year when it is.
- The source year runs from after 00:00 on 1 January up to and including 00:00
  on the next 1 January, so the copies of successive years join on.
- Where two files hold the same time, as the end of one segment of a run and
  the start of the next do, the first is copied, as the model reads it.

The application stops if the source year has a stretch without records, if the
files' times go back from one file to the next, or if its ``output`` folder
already holds ``_cdrgas`` files that it would not write.

If the last record of the source year is not at 00:00 on the next 1 January,
the copies end early too, with a warning, and a run that ends on 1 January is
refused at its start.

The blueprint
-------------

``sources``
   The folders or ``_cdrgas`` files that hold the source year, in time order,
   such as the ``output`` directories of the segments of a run.
``source_year``
   The year to copy.
``years``
   The later years to write.

Example
-------

In a workplan the step is written inline. Here ``control`` is the run with
MARBL that wrote the sensitivities up to the end of 2010, and ``release`` reads
them, and the copies, through ``carbonate-sensitivity-from``:

.. code-block:: yaml

   steps:
     - name: repeat
       application: repeat_year
       blueprint: inline
       depends_on:
         - control
       blueprint_overrides:
         sources:
           - "{{output_dir: control}}"
         source_year: 2010
         years: [2011, 2012]

     - name: release
       application: ucla_roms_gpu
       blueprint: release.yaml
       depends_on:
         - control
         - repeat
       directives:
         carbonate-sensitivity-from:
           step: control;repeat

``cstar workplan check`` cannot tell in advance what the copies will hold, and
says so in a warning; the ``release`` step checks that the files span its run
when it starts.

The application can also run on its own, from a blueprint file, when the
source files are already on disk:

.. code-block:: yaml

   name: repeat-2010
   description: The 2010 sensitivities again for 2011 and 2012
   application: repeat_year
   sources:
     - /data/control/output
   source_year: 2010
   years: [2011, 2012]

.. code-block:: console

   cstar blueprint run repeat_2010.yaml
