A new, experimental ``ocean_metrics`` application runs an ocean-metrics check suite as a workplan step and keeps the report in the step; it may change in any release without notice.
- A blueprint names a template (``suite: mid-run-check`` or ``input-check``) with the files it reads, or a suite file of one's own (``suite_file``).
- With ``gate: true``, a ``stop`` verdict, or a check that could not read its files or failed, fails the step and cancels the steps that depend on it; this needs an ocean-metrics release that reports verdicts and says why a check gave none.
- An ``input-check`` suite that ocean-metrics 0.1.1 or earlier wrote for inputs without a river or a dated BGC boundary file, used as ``suite_file`` with ``gate: true``, fails the step also with ``stop_on_unevaluated: false``, because it still lists their pages: write the suite again.
- With ``gate: true``, ``suite: input-check`` also fails the step when a file that the step which wrote the folder recorded is missing.
- ocean-metrics is optional: ``pip install ocean-metrics``, or C-Star's ``ocean-metrics`` extra. Without it, ``cstar workplan check`` refuses a workplan that uses the application.
