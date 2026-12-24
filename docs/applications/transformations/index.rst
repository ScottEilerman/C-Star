.. _transformations-index:

Data transformations
====================

Small applications sit between model runs. Each takes files that one
UCLA-ROMS run wrote and turns them into an input for another, so that a
workplan can carry them across without any hand-editing in between.

.. toctree::
   :maxdepth: 1

   Creating initial conditions for a nest <nest_ic>
   Upscaling CDR tracers <upscaler>
   Repeating a year of carbonate sensitivities <repeat_year>

All have blueprints of only a few fields, so in a workplan they are written inline: the step says
``blueprint: inline`` and gives the fields under ``blueprint_overrides``,
using placeholders such as ``{{output_dir: parent}}`` to reach the other
steps' files. See :doc:`../../workplans/index` for inline blueprints and
:doc:`../../workplans/references` for the placeholders.

The :doc:`nesting and upscaling tutorial <../../tutorials/nesting_upscaling>`
runs ``nest_ic`` and ``upscaler`` in one workplan on a laptop-sized pair of grids.
