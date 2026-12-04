# Use results of another pipeline

Another pipeline may already have run a costly step that this pipeline needs too, e.g. the
preprocessing of the same subjects. With `reuse_from()`, a rule takes the results of its jobs
there, and runs here only the jobs that pipeline does not have:

```python
from rules.preprocessing import Qsiprep   # the same class as the other pipeline's

qsiprep = Qsiprep().set_input(dwi=...).reuse_from('/pipelines/preprocessing')
fod = DwiFod().set_input(dwi=qsiprep.get_output('dwi'))
```

The argument is the other pipeline's working directory: where its `logs/` and `results/` are.
Give `logs=` if its log folder is elsewhere, and `instance=` if it has several rules of this
class, e.g. `instance='qsiprep_lowres'`: the name of the rule there.

## Which jobs are reused

The other pipeline's jobs are found from its log files, which record the rule, the class, the
wildcards and the parameters of each job (see [Log files](../concepts/log-files.md)). Its
Snakefile is not needed. A job here takes the results of the job there with the same wildcards if
that job completed, with a `.log` file, and with the same parameters and [code version](../concepts/reruns.md#code-changes). Otherwise it runs here, as
usual, and the console says why:

```
Note: job sub-03_ses-1_qsiprep is not reused from /pipelines/preprocessing, because it has not completed there; it runs here
Note: job sub-01_ses-1_qsiprep is not reused from /pipelines/preprocessing, because its parameters differ: resolution 2.0 there, 1.25 here; it runs here
```

A job that failed there, was interrupted or is running, counts as not completed. The parameters
are those of this pipeline's job, from its presets, constructor, config and defaults, compared
with the ones logged there.

## Read-only

Nothing in the other pipeline is changed: its jobs are never run, marked or cleaned up from here,
and the jobs that run here write in this pipeline's folders. Keeping the other pipeline's results
up to date is up to that pipeline.

When a job there runs again, its log changes, and Snakemake reruns the jobs here that use it, as
for any input that changed. When the other pipeline completes a job that ran here before, the
jobs here switch to its results and run again.

In the [timeline](../concepts/targets.md#a-diagram-and-a-timeline), a reused job shows its run
in the other pipeline.

## Checked when the Snakefile is loaded

- the log folder must exist;
- the other pipeline must have one rule of this class, or `instance=` must say which;
- its jobs must have the same wildcards as this rule, or their results cannot be matched.
