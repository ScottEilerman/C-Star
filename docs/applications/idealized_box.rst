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
its documentation. In a workplan the step is usually written inline:

.. code-block:: yaml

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

``cstar workplan check`` builds the box, so a wrong name or value is refused
before a job is queued.

The files are written to the step's ``output/`` directory as ``box_grid.nc``,
``box_initial_conditions.nc`` and ``box_surface_forcing.nc``. A following model
step names them with ``{{output_dir: box}}`` in its ``blueprint_overrides``:

.. code-block:: yaml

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

Write the placeholders in the workplan, not in the model's blueprint file:
C-Star fills them only in the workplan, and ``cstar workplan check`` does not
report one left in a blueprint file. The blueprint file names the three files by
any path, which the overrides replace, and has ``forcing.boundary.data: []``.

The model step needs ``depends_on: [box]``: without it, it may start before the
files exist, and ``cstar workplan check`` does not say so. The model also wants
at least 6 cells per tile in each direction, so ``nx`` or ``ny`` below 6 passes
the check and stops the model.

The model step's namelist must be periodic in both directions, with
``surf_frc_type: flux``. Its reference date must be the box's
``model_reference_date`` (2000-01-01 by default), or the step is refused when it
starts. Its ``llm``, ``mmm`` and vertical grid must also be those of the box,
and its start date the box's ``start_time``: C-Star does not compare these.
