.. _blueprints-ocean-metrics:

Checking a run with ocean-metrics
=================================

An ``ocean_metrics`` step runs one `ocean-metrics
<https://github.com/CWorthy-ocean/ocean-metrics>`_ check suite on the restarts
of a run, or on the input files Forge wrote, and turns the result into the
step's outcome. You mostly use it between the segments of a long run, so that a
run that has gone wrong is found after one segment instead of after twenty.

.. note::

   The application is experimental. Its fields may change in any release
   without a deprecation period. Install ocean-metrics into the environment the
   steps run in, with ``pip install ocean-metrics`` or
   ``pip install 'cstar-ocean[ocean-metrics]'``. Without it, ``cstar workplan
   check`` refuses the check steps.

Add checks to a segmented run
-----------------------------

Start from a workplan that runs a simulation in segments (see
:ref:`workplan_extending_run`) and add a check step after each segment. This
one runs Forge and three segments, and ``mid-run-check``, ocean-metrics'
suite for a run in progress, after each:

.. literalinclude:: ocean_metrics/advisory_checks.yaml
   :language: yaml

``./forge_blueprint.yaml`` is your own Forge blueprint. The ``outputs-from``
directive tells a check step which segments to read: when the step starts, it
fills in the blueprint's ``outputs`` with the output directory of each step
named under ``steps``, and its ``grid`` with the grid the first of them ran
on. The named steps must be segments the check depends on, directly or through
other steps. The suite also gets a default ``model_dt``, the ``time_stepping.dt``
in seconds of the segments' generated namelist, so a page can write
``args: {dt: "{model_dt}"}``. It is left out when the segments' namelist
gives no time step, and the step stops if the segments ran with different time
steps. The long form, which you write if you need to point a check
at something else, is:

.. code-block:: yaml

   blueprint_overrides:
     suite: mid-run-check
     outputs:
       segment-02:
         location: "{{output_dir: segment-02}}"
     grid:
       location: "{{root_dir: forge}}/input_data/my_domain_grid.nc"

where ``my_domain`` is the ``name`` of your Forge blueprint, with any ``.``
written ``_``. See :ref:`workplan-references` for the ``{{...}}`` forms.

Check the workplan, then submit it:

.. code-block:: console

   $ cstar workplan check advisory_checks.yaml
   ... [WARNING] - ... - Step 'check-01': The ocean_metrics application is experimental and may change or be removed without notice.
   ...
   The workplan `om-advisory-checks` is valid
   Applications, blueprints, overrides and directives resolved for 7 step(s)
   $ cstar workplan submit advisory_checks.yaml

What a check writes
-------------------

A check step writes to ``output/<suite name>/`` under the step, for example
``output/mid-run-check/``. Open ``report.pdf`` there to read the report; its
figures and metric tables are beside it. ``checks.json`` lists each finding and
gives the check's verdict, the worst level of any finding: ``pass``, ``info``,
``report``, ``unevaluated`` or ``stop``. ``cstar run show <run-id>`` lists the
files and the step's status.

Which suites, what a page shows, and how a finding gets its level are
described by ocean-metrics: see its `suites guide
<https://ocean-metrics.readthedocs.io/en/latest/guide/suites.html>`_, and its
`checks and limits guide
<https://ocean-metrics.readthedocs.io/en/latest/guide/checks.html>`_ for the
limits files, the levels, and how to add a check of your own.

Advisory or in series
---------------------

Whether a check holds up the run depends on what depends on it. In this layout,
unlike the workplan above, ``check-02`` is in series:

.. code-block:: text

   forge -> segment-01 -> segment-02 -> check-02 -> segment-03 -> final-report
                |                                       |
             check-01                                check-03

``check-01`` and ``check-03`` are **advisory**: each waits for its segment and
nothing waits for it, so the run goes on while it checks. A check that fails
shows as ``Failed`` in ``cstar run status``, and the segments are not affected.
``check-02`` is **in series**: ``segment-03`` lists it in ``depends_on``. That
adds the check's queue wait and run time to the run, at every check in series,
and a check in series that fails for any reason, such as a missing path or an
error in a page, holds back ``segment-03`` and every step after it.

Use advisory checks by default. Put a check in series only when it is cheap (the
run-health pages, with no comparison with observations) and only every few
segments. An input check after Forge is the other case worth putting in series.

``gate`` decides whether what the checks find can fail the step. With ``gate: true``,
two things do: a ``stop`` verdict, and a check that could not be judged because files
are missing, empty, or unreadable, or because the check itself failed. A check in
series then stops the run there. To go on, fix what the log names (or,
for a ``stop``, change the limits file), or set ``gate: false``, and submit the
workplan again with ``cstar workplan submit --run-id <run-id>``: the check runs
again, and the segments that finished are not run again.

The files are those of every source and forcing entry under the suite's ``refresh:``,
and those its checks read by path. So name only output that exists by the time the
check runs: a later segment's directory, with nothing in it yet, fails a gated check.
A page that only draws is not a check: if the observations it compares with are
missing, or the data in its files cannot be read, the page is skipped with a warning
and the step goes on.

``gate: true`` needs an ocean-metrics release that reports verdicts and says why
a check gave none. With an older one, ``cstar workplan check`` and the step both
refuse it.

A check that is **not yet due**, because it needs more records, segments, or time
than exist so far, never stops the run. The log names each one and what it waits
for. A check that reads only its own segment may never have enough restarts, so
list enough segments under ``outputs-from``.

Any other check without a verdict (a value that is NaN, a check with no limit, a
log cut short, a file that some runs do not have) is only logged; add
``stop_on_unevaluated: true`` to ``gate: true`` to fail the step on those too, and on
a run that judged nothing.

For a check in series, write a suite file with only the run-health pages, which
download no observations. ``outputs-from`` fills its one ``refresh:`` source
with the segment's restarts and grid:

.. literalinclude:: ocean_metrics/health_check.yaml
   :language: yaml

A gated check in series every second segment, with that suite file and your own
limits file (the steps before it are as in the first workplan):

.. literalinclude:: ocean_metrics/gated_check.yaml
   :language: yaml
   :start-at: # In series:
   :end-before: - name: segment-04

An input check after Forge
--------------------------

The ``input-check`` suite reads the files Forge wrote, not model output, and it
does not use ``outputs-from``. Put it in series and gated, so that a bad input
stops the run before any compute is spent on it. It stops on any NetCDF file in the
folder that is empty or cut short, and on a missing one that Forge's step recorded. A
folder with no river file, no dated BGC boundary file or no surface physics file may be
right for the domain, so the check reports it as not evaluated: it stops the run only
with ``stop_on_unevaluated: true``. For a domain that has none of one kind, leave that
setting off, or keep a suite file of your own.

.. literalinclude:: ocean_metrics/input_check.yaml
   :language: yaml
   :start-at: # In series and gated

Checks of your own
------------------

A suite file of your own can add ``check:`` pages that call functions in your
project. ``check_paths`` names the directories of your check modules, and
``context`` names paths your checks read, which the suite's pages refer to as
``{logs}`` and so on:

.. literalinclude:: ocean_metrics/project_checks.yaml
   :language: yaml
   :start-at: - name: project-check

``cstar workplan check`` and ``cstar workplan submit`` refuse a suite file whose
``check:`` page calls a function that the installed ocean-metrics does not have, gives it
an argument it does not take, or leaves out one it needs. The function is not called.
Your own check modules are not looked at, nor is a ``call:`` or an ``args:`` that is a
placeholder. This needs an ocean-metrics release that has ``ocean-metrics-suite
check-calls``; with an older one, the page fails when the step runs. Run the check in the
environment that will run the step.

Checks on daily means
---------------------

A suite file of your own can read the segments' averaged output as well as
their restarts. ``streams`` maps each ``refresh:`` source of your suite file,
by the source's own name, to the ROMS output stream it reads: ``rst`` for the
restarts, ``avg``, ``bgc_avg`` and ``cdr`` for the averaged physics,
biogeochemistry and CDR output. Each source then reads that stream from every
segment, in order:

.. literalinclude:: ocean_metrics/daily_means.yaml
   :language: yaml
   :start-at: # Each key under streams

The suite file names the same sources, and C-Star fills in their files, their
references and the grid:

.. code-block:: yaml

   refresh:
     sources:
       - name: model
       - name: physics_avg
       - name: bgc_avg
   pages:
     - title: Run health of the restarts
       health: {source: model, draw: summary}
     - title: Run health of the daily means
       health: {source: physics_avg, draw: summary}

A segment writes the averaged streams its Forge blueprint's output settings
turn on (see :ref:`forge-specs`).

A report on the whole run
-------------------------

A ``final-report`` step reads every segment. Give ``outputs-from`` every
segment, in order, and make the step depend on the segments, not on the checks:

.. literalinclude:: ocean_metrics/final_report.yaml
   :language: yaml
   :start-at: # Waits for the segments

``/path/to/final-report.yaml`` is a copy of ocean-metrics' ``final-report``
suite. In the copy, remove ``run_info`` and ``catalog_search_paths`` from the
setup block and set the source's ``subchunk`` and the dates under ``defaults:``
for your run. ``catalogs`` names the folders of observation catalogs on the
cluster; without them the pages that compare with observations are skipped.

Blueprint fields
----------------

Besides the core fields every blueprint has, an ``ocean_metrics`` blueprint
takes:

``suite`` or ``suite_file``
   ``mid-run-check``, ``input-check``, or the ``location`` of a suite file of
   your own, such as a copy of ``final-report``.
``outputs`` and ``grid``
   The segments to read, keyed by name, and the grid they ran on. The
   ``outputs-from`` directive fills them in.
``streams``
   For a suite file: the ROMS output stream each of its ``refresh:`` sources
   reads, by source name.
``inputs``
   For ``input-check``, the directory of Forge's input files.
``limits``
   A limits file of your site, which decides what counts as ``report`` and
   what as ``stop``.
``gate``
   Whether a ``stop`` verdict, or a check that could not read its files or
   failed, fails the step. The default is ``false``.
``stop_on_unevaluated``
   With ``gate: true``, whether a check that could not be evaluated, or a run
   that judged nothing, also fails the step. A check that is not yet due never
   does; see above. The default is ``false``; ``true`` without ``gate: true`` is
   refused.
``catalogs``, ``check_paths``, ``context``
   Observation catalogs, project check modules, and named paths, each a
   mapping from a label of your choosing to a ``location``.

A check asks for 16 CPUs on one node. Change that with
``compute_overrides: {scheduler: {num_cpus: ...}}``. The published JSON schema
is listed under :doc:`../../schemas/index`.
