# Compare pipeline variants

Run several variants of a pipeline side by side, e.g. two ways of preprocessing and two methods
for the fibre orientations, and compare their results in one run. A job that would be the same in
several variants runs once: a preprocessing step that a variant does not change is shared.

The examples on this page come from `examples/variants/`, which a test runs. For the ideas one at
a time, on a pipeline of four rules, see [Presets and variants by example](variants-by-example.md).

## Presets and variants

A **preset** is a named collection of settings: the parameters it sets, per rule or rule class. A
**variant** is a version of the pipeline to run: a combination of presets, or none for the **base
variant**, the pipeline as configured. Both are in the config:

```yaml title="config.yaml"
--8<-- "examples/variants/config.yaml:config"
```

```python
--8<-- "examples/variants/Snakefile:configure"
```

A preset names a rule class, e.g. `DwiFod`, for all rules of that class and of its subclasses,
or a rule by its name, e.g. `dwi_fod`, for that rule only. A variant is a preset, a list of
presets, e.g. `[ss3t, legacy]`, or `[]` for the base variant.

The rules need nothing for this: no wildcard for the variants in their result templates.

```python
--8<-- "examples/variants/Snakefile:rules"
```

## Which jobs run

A job carries the presets that change its rule, or a job it depends on; the other presets of
its variant make no difference to its result, so it is shared with the variants that differ only
in those. The presets it carries are in its name: `tckgen(ss3t)/`, `logs/sub-01_tckgen(ss3t).log`.
The base variant's jobs have the usual names, without a suffix. For subject `01`:

| rule | base variant | `ss3t` | `legacy` |
|---|---|---|---|
| `qsiprep` | `qsiprep` | the same job | |
| `t1_resample` | | | `t1_resample` |
| `slant` | `slant` | the same job | `slant(legacy)` |
| `dwi_fod`, `tckgen` | `dwi_fod`, `tckgen` | `dwi_fod(ss3t)`, `tckgen(ss3t)` | `dwi_fod(legacy)`, `tckgen(legacy)` |

`ss3t` changes `DwiFod` and `Tckgen` only, so it uses the base variant's `qsiprep` and `slant`.
`legacy` changes `Slant`, so `slant` and everything after it run again for it. The presets a job
carries are in the order of the config, joined with `+`, e.g. `tckgen(ss3t+legacy)`.

A target runs all variants of the config: `target(compare)` is enough.

## Different rules: an input chosen by a parameter

Where variants differ in rules, e.g. two preprocessing pipelines, an input is a function of the
receiving job's parameters, and a preset sets the parameter:

```python
--8<-- "examples/variants/Snakefile:connections"
```

`Slant`'s parameter `route` is `'qsiprep'` by default, and `'legacy'` in preset `legacy`. A job
of `slant(legacy)` takes its input from `t1_resample`; Snakemake only runs the rule that a job
uses. The function is evaluated when the Snakefile is loaded, once per variant, so only the
routes in use need a connection, and a mistake is reported with its variant; see
[Connections chosen by a parameter](../concepts/connecting.md#connections-chosen-by-a-parameter).

## A variant with fewer jobs

A preset can also change which jobs a loop covers, if the loop takes its values from a function
of the parameters of the rule that receives it; e.g. a variant that tracks only one tract:

```python
package = TractsPackage()
tract_loop = track.foreach(tract=lambda params: params.tracts)
package.set_input(amplitudes=tract_loop.get_output('amplitudes'))
```

```yaml
presets:
  finsler: {TrackRoute: {route: finsler}, TractsPackage: {tracts: [SLF2]}}
```

The `finsler` variant's package asks only for SLF2's jobs, so only those run with the Finsler
route; the other variants keep the full list. See [Loops over a
parameter](../concepts/connecting.md#loops-over-a-parameter).

## Comparing the variants

A rule that compares the variants loops over them with `foreach_variant()`, as `compare` above:
`tckgen.foreach(subject=SUBJECTS).foreach_variant()`. Its keys have `presets`, the presets of the
variant joined with `+`, or `_` for the base variant. The comparing rule's own job is the same for
all variants: it runs once.

## Which value a parameter gets

For each parameter of a job, the first of these that sets it:

1. a preset of the job's variant that names the rule, e.g. `tckgen: {cutoff: 0.05}`;
2. a preset that names its class, or a parent class, the nearest first;
3. the rule's constructor, e.g. `Tckgen(cutoff=0.1)`;
4. `params:` in the config, for its class or a parent class, the nearest first;
5. the default in the `ParamModel`.

A preset comes first, so that it always has an effect. Settings that should be tuned belong in
`params:` per class, rather than in the constructor; keep the constructor for what differs
between two rules of the same class.

## What a variant may change

A variant differs from the base variant only in the parameters of its presets. That is what makes
sharing jobs correct: a job is shared when no preset changes it or a job it depends on. So:

- `run()` and the code it calls must not look at the variant itself, only at the parameters;
- input functions, and parameters given as functions of the wildcards, must not look at it at
  all: a different input per variant is a function of `params`, and a parameter that a preset
  sets.

snakeplusplus cannot check this. To record which presets a result was made with, e.g. in a
package of results, use `job.presets` in `run()`: the presets that the job carries, with their
settings as in the config, or `{}` for the base variant.

## Checks when the Snakefile is loaded

| mistake | message |
|---|---|
| a preset names something that is neither a rule nor a rule class | `presets.ss3t sets parameters of DwiFood, which is neither a rule nor a rule class of this pipeline` |
| a parameter that the class does not have | `presets.ss3t sets DwiFod.metod, but DwiFod has no such parameter; its parameters are: method` |
| a value that the parameter cannot have | `presets.legacy: Slant.route='legcy' is not valid: …` |
| a variant with a preset that does not exist | `configure(): variant 'legasy': legasy is not a preset; the presets are: ss3t, legacy` |
| two presets of a variant that set the same parameter differently | `variant ss3t+fine: the presets ss3t, fine set tckgen.cutoff to different values (ss3t: 0.06, fine: 0.04)` |
| a function of `params` that fails for a variant's parameters | `Slant.t1w: <lambda>(params) in variant pre failed: KeyError: 'preprocessed'` |
| a function of `params` that gives None for a required input | `Slant.t1w: <lambda>(params) in variant pre gives None, but Slant.t1w does not admit None; …` |

## Reruns

Changing a preset's settings reruns the jobs that carry it, and only those. Adding presets to a
pipeline that already ran keeps its results: the base variant's jobs keep their names, and only
the jobs of the new presets run.
