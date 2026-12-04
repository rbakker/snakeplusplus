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

## Connections chosen per job: `switch_param()`

A rule's `switch_param()` chooses a connection for one of its inputs per job, by its own
parameter: a `.case()` per value, and optionally `.otherwise()` for all other values. Since it
names the rule, the rule is created first, and connected in a second statement. E.g. a
preprocessing route, which a [preset](../how-to/variants.md) can set per pipeline variant:

```python
slant = Slant()
slant.set_input(t1w=slant.switch_param('route')
                    .case('qsiprep', qsiprep.get_output('t1w'))
                    .case('legacy', t1_resample.get_output('t1w')))
```

Or an input that is only needed for an alternative method that takes long to compute:

```python
class Fit(SnakeRule):
    class ParamModel:
        use_alt: bool = False
    class InputModel:
        extra: Path | None = None

fit = Fit()
fit.set_input(extra=fit.switch_param('use_alt').case(True, expensive.get_output('x')))
```

Each job depends only on the case it uses: for a job whose `use_alt` is not `True`, the
`expensive` job is not run, and `input.extra` is `None`. A parameter's value is the job's final
one: from a preset, the constructor, the config or the default. Changing it reruns the job, as
any parameter change does. A case of `None`, or `.otherwise(None)`, means no input for those
jobs; the input must then admit `None`.

`switch_wildcard()` chooses by a wildcard of the rule instead, e.g. per hemisphere:
`fod.switch_wildcard('hemi').case('L', left.get_output('mask')).case('R', right.get_output('mask'))`.
Another rule's switch is refused: only this rule's jobs have its parameters and wildcards.

When the Snakefile is loaded, snakeplusplus checks:

- that the parameter or wildcard exists, and that the switch belongs to the rule it is an input of;
- that the cases are unique, and that `.otherwise()` comes last;
- the type of every case against the input, as for any connection;
- for a `bool` parameter (`True`, `False`) or one of type `Literal[...]`: that every case is a
  value it can have; and, without `.otherwise()`, that every value it can have in this
  configuration has a case, unless the input admits `None`, which a value without a case then
  gets. The values in this configuration are the parameter's value in each variant of the
  config, from the presets, or else from the constructor, the config's `params:` or the
  default; a value that every variant overrides needs no case. A wildcard's values are not
  known in advance, so they are not checked.

```
TypeError: Slant.t1w: Slant.switch_param('route'): no case for route='legacy'. Add them, or
annotate Slant.t1w as optional to get None for them
```

With `.otherwise()`, every value is covered by definition: a value added later, e.g. a third
route, then takes the `.otherwise()` connection without a word. In the diagram, each case is a
dashed arrow, labelled with its value, and `otherwise` for the rest. Snakemake's own `branch()`
chooses only when the job runs; given to `set_input()`, it is refused with a pointer to
`switch_param()`.

## Loops over a parameter: `get_param()`

A rule's `get_param()` gives its parameter per job, for a loop in its own inputs whose values come
from that parameter. Then a [preset](../how-to/variants.md) can change which jobs the loop covers,
e.g. track only some tracts in one variant:

```python
package = TractsPackage()
tract_loop = track.foreach(tract=package.get_param('tracts'))   # the tracts in package's parameter
package.set_input(definitions=tract_loop.get_output('definition'),
                  amplitudes=tract_loop.get_output('amplitudes'))
```

Each job of `package` loops over its own value of `tracts`; with a preset `{TractsPackage: {tracts:
[SLF2]}}`, that variant's package only asks for SLF2's jobs. All inputs that use `tract_loop`
cover the same tracts. When the Snakefile is loaded, snakeplusplus checks that the parameter
exists, that the loop is an input of that same rule, and that the parameter is a list of
wildcard values in each variant.

## What a job receives

In `run()`, `input` is an instance of the `InputModel`, with the values of this job:

- a connected output arrives as its type says: a `Path`, a number, a `JobResult`;
- a loop arrives as a `JobLoop`, or as a plain list if the input is annotated `list[...]`;
- if a job upstream failed, this job fails too, with the original error in its log; unless the
  type of the input admits `JobError`, e.g. `JobLoop[float | JobError]`. See
  [Continue when some jobs fail](../how-to/failed-inputs.md).
