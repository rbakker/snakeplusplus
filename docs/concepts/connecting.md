# Connecting rules

Rules are connected explicitly: you say which output of which rule goes to which input, and
Snake++ works out the file names. Mistakes are reported when the Snakefile is loaded, before
anything runs.

## `set_input()`

`set_input()` takes one keyword per field of the rule's `InputModel`, and returns the rule, so
that it can directly follow the constructor:

```python
--8<-- "examples/concepts/dwi.smk:graph"
```

A value can be:

| Value | The input gets |
|---|---|
| `fit.get_output('fa')` | output `fa` of the `fit` job with the same wildcards |
| `fit` (a rule) | the whole `JobResult` of that job: `input.x.fa`, `input.x.md` |
| `fit.foreach(...).get_output('fa')` | the outputs of many jobs, see [Loops and checkpoints](loops-and-checkpoints.md) |
| `fit.where(subject='template').get_output('fa')` | the output of one specific job |
| `'data/sub-{subject}/dwi.mif'` | a file name; the wildcards of the job are filled in |
| `['data/T1w.nii.gz', 'data/T2w.nii.gz']` | a list of file names, for a `list[Path]` or a `JobLoop[Path]` without keys |
| `JobLoop.from_pattern('data/{modality}.nii.gz')` | existing files with keys from their names: `input.scans.get(modality='T2w')`; or `JobLoop(paths, [dict(modality=...), ...])` |
| a function of the wildcards | file names, or a connection; see below |

A dict is refused for a list or `JobLoop` input, because it would become the list of its keys.

Every input of the `InputModel` without a default must be given; an input with a default, such as
`mask: Path | None = None`, can be left out. A wrong name is reported with the names that exist:

```
ValueError: Count.set_input(): unknown inputs: m; missing inputs: n. The inputs are: n
```

## Wildcards are passed on

A job receives the outputs of the jobs with the same wildcards: the `fit` job for subject 01 gets
the `denoise` output of subject 01. A rule may have fewer wildcards than the rule it receives
from, if a loop or `where()` provides the rest; every wildcard of the source must come from
somewhere, otherwise:

```
TypeError: Group.scans: Scan has wildcard(s) {session}, which neither the connection nor Group provides;
use .foreach(...) or .where(...) on Scan
```

## Types are checked

The type of an output must suit the type of the input it is connected to:

```
TypeError: Type mismatch: Denoise.denoised produces Path, but Count.n expects int
```

When a job starts, the inputs it actually receives are checked once more against the
`InputModel`; a mismatch then ends up in the job's `.error` file:

```
these inputs of Count have a wrong type:
  n: Input should be a valid integer, unable to parse string as an integer (got 'not a number')
```

## Parsers: converting an output

A parser converts an output before it is passed on, e.g. reads a number from a file:

```python
def read_float(path: Path) -> float:
    return float(open(path).read())

stats = Stats().set_input(snr=snr_rule.get_output('snr_file', parser=read_float))
```

The type hints of the parser are used to check the connection, so they are required. A parser
with a second argument also gets the wildcards of the job: `def tag(path: Path, wildcards) -> str`.

## Choosing an output per job

When the output to use depends on a wildcard of the receiving rule, give a pattern instead of a
name:

```python
--8<-- "examples/concepts/dwi.smk:pattern"
```

For the job with `hemi='L'`, `tck` is the output `DRT_L`. This is checked when the Snakefile is
loaded: `{hemi}` must be a wildcard of the receiving rule, at least one output must fit the
pattern, and all fitting outputs must suit the type of the input.

For choices that a pattern cannot express (a different rule per subject, or a hand-corrected
file when there is one), an input function can return a connection; see
[Choose an input per job](../how-to/inputs-per-job.md). Its type is then only checked when the
job runs.

## Keys work like wildcards

An output with several files from one job, e.g. `tracts: JobLoop[Path] = Field('tract_{hemi}.tck')`,
has keys (`hemi`) that name the files within the job. A key is a wildcard of the output instead of
the job, and it is filled in like one: a receiving rule with a wildcard `{hemi}` gets the one file
for its `hemi`; a rule without it gets all files.

```python
split = Split()                                                     # sub-{subject}, tract_{hemi}.tck
per_hemi = PerHemi().set_input(tract=split.get_output('tracts'))     # sub-{subject}/hemi-{hemi}: a Path
all_hemis = AllHemis().set_input(tracts=split.get_output('tracts'))  # sub-{subject}: a JobLoop[Path]
group = Group().set_input(tracts=split.foreach(subject=SUBJECTS).get_output('tracts'))
                                                                    # hemi-{hemi}: one file per subject
```

So the type of the input depends on the receiving rule: `Path` when all keys are its wildcards,
`JobLoop[Path]` otherwise. It is checked when the Snakefile is loaded. If the job did not produce
the file for a key value, the receiving job fails (or gets a `JobError`, if its input admits one):

```
Split did not produce 'tracts' for hemi=X (it made: L, R; log-file: logs/sub-01_split.log)
```

## Connections chosen by a parameter

An input can be a function of the parameters of the receiving job, `lambda params: ...`: it
returns the connection for that job, a file name, or `None` for no input. `params` is what
`run()` gets: the job's final parameters, from a preset, the constructor, the config or the
default. E.g. a preprocessing route, which a [preset](../how-to/variants.md) can set per
pipeline variant:

```python
slant = Slant()
slant.set_input(t1w=lambda params: {'qsiprep': qsiprep.get_output('t1w'),
                                    'legacy': t1_resample.get_output('t1w')}[params.route])
```

Or an input that is only needed for an alternative method that takes long to compute:

```python
class Fit(SnakeRule):
    class ParamModel:
        use_alt: bool = False
    class InputModel:
        extra: Path | None = None

fit = Fit()
fit.set_input(extra=lambda params: expensive.get_output('x') if params.use_alt else None)
```

Each job depends only on the connection it gets: for a job whose `use_alt` is `False`, the
`expensive` job is not run, and `input.extra` is `None`. Changing the parameter reruns the job,
as any parameter change does.

Several inputs that depend on the same choice can come from one function that returns a dict,
given to `set_input()` without a name; inputs that are the same for every choice can be given
as keywords next to it:

```python
def space_inputs(params):
    if params.route == 'qsiprep':
        return dict(t1w=qsiprep.get_output('t1w'), seg=slant.get_output('seg'))
    return dict(t1w=t1_resample.get_output('t1w'), seg=legacy_seg.get_output('seg'))

space = Space().set_input(space_inputs, info=info.get_output('json'))
```

An input that the dict leaves out is not connected, and gets its default; an input in both the
dict and the keywords is an error.

### Checked when the Snakefile is loaded

A function that takes only `params` is evaluated when the Snakefile is loaded: once, or with
[presets](../how-to/variants.md), once per variant of the config. What it returns there is
checked as any connection: its type against the input, the wildcards, and `None` only for an
input that admits it. So a mistake shows up at once, and says in which variant:

```
TypeError: Slant.t1w: <lambda>(params) in variant pre failed: KeyError: 'preprocessed'
```

Only the values in use are evaluated: a route that no variant takes needs no connection, and
the rules of other branches of an `if` need not even exist. The function must depend on its
`params` only (no files, no clock), because it is evaluated both when the Snakefile is loaded
and per job.

A function that also takes `wildcards`, `lambda params, wildcards: ...`, or only `wildcards`, is
an [input function](../how-to/inputs-per-job.md): evaluated per job, and checked only when the
job runs. The same holds when a parameter that the function reads is itself a function of the
wildcards, e.g. `Fit(use_alt=lambda wildcards: wildcards.subject == '02')`; snakeplusplus then
says so in one line when the Snakefile is loaded.

In the diagram, a connection that only some variants use is a dashed arrow, labelled with those
variants. Snakemake's own `branch()` chooses only when the job runs; given to `set_input()`, it
is refused with a pointer to a function of `params`.

## Loops over a parameter

The values of a loop can also be a function of the parameters of the receiving job, so that a
[preset](../how-to/variants.md) can change which jobs the loop covers, e.g. track only some
tracts in one variant:

```python
package = TractsPackage()
tract_loop = track.foreach(tract=lambda params: params.tracts)   # the tracts in package's parameter
package.set_input(definitions=tract_loop.get_output('definition'),
                  amplitudes=tract_loop.get_output('amplitudes'))
```

Each job of `package` loops over its own value of `tracts`; with a preset `{TractsPackage: {tracts:
[SLF2]}}`, that variant's package only asks for SLF2's jobs. `params` are always those of the rule
that gets the loop in its `set_input()`: the same loop given to another rule reads that rule's
parameters. When the Snakefile is loaded, snakeplusplus checks that the function returns a list of
wildcard values in each variant.

## What a job receives

In `run()`, `input` is an instance of the `InputModel`, with the values of this job:

- a connected output arrives as its type says: a `Path`, a number, a `JobResult`;
- a loop arrives as a `JobLoop`, or as a plain list if the input is annotated `list[...]`;
- if a job upstream failed, this job fails too, with the original error in its log; unless the
  type of the input admits `JobError`, e.g. `JobLoop[float | JobError]`. See
  [Continue when some jobs fail](../how-to/failed-inputs.md).
