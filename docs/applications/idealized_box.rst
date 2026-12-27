.. _applications-idealized-box:

Idealized box inputs
====================

The ``idealized_box`` application writes the three input files of a flat box
that is uniform in the horizontal: a grid, initial conditions at rest, and
constant surface fluxes. A later ``ucla_roms_gpu`` step of the same workplan
can run them, for example to test the model's vertical mixing. It needs a
roms-tools release that has ``roms_tools.IdealizedBox``.

The blueprint has one field, ``box``, the arguments of
``roms_tools.IdealizedBox``; their meanings, units, signs and defaults are in
its documentation. The step is usually written inline in a :ref:`workplan
<workplans>`. This one makes a box and runs the model in it:

.. code-block:: yaml

   schema_version: 1.3.0
   name: cooled-box
   description: Free convection in a flat box
   state: draft
   steps:
   - name: box
     application: idealized_box
     blueprint: inline
     blueprint_overrides:
       box:
         nx: 6
         ny: 6
         dx: 9000.0
         depth: 4000.0
         latitude: 43.3
         N: 100
         theta_s: 5.0
         theta_b: 2.0
         hc: 300.0
         start_time: "2012-01-01"
         end_time: "2012-01-09"
         surface_temperature: 20.0
         temperature_gradient: 0.01
         constant_below: 500.0
         salinity: 35.0
         heat_flux: -75.0
   - name: model
     application: ucla_roms_gpu
     blueprint: box-model.yaml
     depends_on: [box]
     blueprint_overrides:
       grid:
         data:
         - location: "{{output_dir: box}}/box_grid.nc"
       initial_conditions:
         data:
         - location: "{{output_dir: box}}/box_initial_conditions.nc"
       forcing:
         surface:
           data:
           - location: "{{output_dir: box}}/box_surface_forcing.nc"

Check it, then submit it:

.. code-block:: console

   cstar workplan check cooled-box.yaml
   cstar workplan submit cooled-box.yaml

The check hands the arguments of the box to roms-tools, so a wrong name or value
is refused before a job is queued. The ``box`` step writes ``box_grid.nc``,
``box_initial_conditions.nc`` and ``box_surface_forcing.nc`` to its ``output/``
directory, where ``{{output_dir: box}}`` finds them (see
:ref:`workplan-references`).

The model step
--------------

``box-model.yaml`` is an ordinary blueprint of the model, with its code, tiling,
dates and namelist. Its entries for the three files can be any path, which the
workplan's overrides replace, and ``forcing.boundary.data`` is an empty list
(``[]``). Mind these, which ``cstar workplan check`` does not report:

- ``depends_on: [box]``: without it, the model step may start before the files
  exist.
- Placeholders belong in the workplan. C-Star does not fill one that stands in
  the model's blueprint file.
- The model wants at least 6 cells per tile in each direction, and stops with
  ``nx`` or ``ny`` below 6.
- The namelist's ``llm``, ``mmm`` (``nx``, ``ny``), ``nz`` (``N``) and vertical
  coordinate must be those of the box, and the start date the box's
  ``start_time``.

The namelist needs ``ew_periodic: true`` and ``ns_periodic: true`` in
``boundary_settings``, and ``surf_frc_type: flux`` in ``surf_frc_settings``. Its
reference date must be the box's ``model_reference_date`` (2000-01-01 by
default), or the step is refused when it starts.
