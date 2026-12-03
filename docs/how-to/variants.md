# Compare pipeline variants

Run several variants of a pipeline side by side, e.g. two ways of preprocessing and two methods
for the fibre orientations, and compare their results in one run. Each job runs once per
combination of the variants it depends on: a preprocessing step runs once, whatever follows it.

The examples on this page come from `examples/variants/`, which a test runs. For the ideas one at
a time, on a pipeline of four rules, see [Variants and scenarios by example](variants-by-example.md).

## Variants are wildcards

A variant is the value of a wildcard, a **dimension**: `prep` (`qsiprep` or `legacy`) and `fod`
(`csd` or `ss3t`). A rule whose results depend on a dimension has it in its result template:

```python
--8<-- "examples/variants/Snakefile:rules"
```

`Slant` depends on the preprocessing only, so it has `{prep}`; `DwiFod` and `Tckgen` depend on
both. The folders and log files get names like `sub-01/tckgen(qsiprep,ss3t)/`. A rule that
takes input from a job with a dimension must have that dimension too, or loop over it; if it is
forgotten, the Snakefile does not load:

```
TypeError: Tckgen.fod: DwiFod has wildcard(s) {fod}, which neither the connection nor Tckgen
provides. If the results of Tckgen depend on it, add it to Tckgen's result_template, e.g.
'sub-{subject}/{rule}({fod})'; to combine the jobs of DwiFod, use .foreach(...) or .where(...) on it
```

So variants cannot be mixed up by accident: the result templates show which rules depend on
which variants.

## Parameters per variant

Where variants differ in parameters, the config says how, under `variants:`, per dimension,
variant and rule class:

```yaml title="config.yaml"
--8<-- "examples/variants/config.yaml:config"
```

```python
--8<-- "examples/variants/Snakefile:configure"
```

A job with `fod=ss3t` gets `method: ss3t` for `DwiFod` and `cutoff: 0.06` for `Tckgen`; with
`fod=csd`, the usual values. For each parameter, the order of priority is:

1. the value given to the constructor, e.g. `Tckgen(cutoff=0.1)`;
2. the job's variant;
3. `params:` in the config;
4. the default in the `ParamModel`.

When the Snakefile is loaded, snakeplusplus checks that every dimension is a wildcard of some
rule, that a variant only sets parameters of classes whose rules have its dimension, and the
names and values of those parameters:

```
ValueError: variants.fod.ss3t sets parameters of Slant, but no rule of class Slant has the
wildcard {fod}: add it to their result_template
```

A variant's parameters are part of its jobs' parameters: changing them reruns those jobs, and
only those. Renaming a variant renames its folders, so its jobs run again.

## Variants that are different rules: `switch()`

Where variants differ in rules, e.g. two preprocessing pipelines, `switch()` chooses the
connection by the job's wildcard:

```python
--8<-- "examples/variants/Snakefile:connections"
```

A job of `slant` with `prep=legacy` takes its input from `t1_resample`; Snakemake only runs the
rule that a job uses. Since `prep` is listed under `variants:`, even without parameters, a
missing case is an error when the Snakefile is loaded; see [Connections chosen per job](../concepts/connecting.md#connections-chosen-per-job-switch).

## Scenarios

The combinations to run are **scenarios**, a list in the config (see `scenarios:` above). A loop
runs over them with `foreach(..., partial=True)`: each scenario is reduced to the wildcards of
the rule, and duplicates are left out. In the example, `tckgen` runs for the three scenarios,
while `slant` runs once for `qsiprep` and once for `legacy`, and `qsiprep` once per subject:

```python
tckgen.foreach(subject=SUBJECTS).foreach(SCENARIOS, partial=True)
```

Without `partial=True`, keys that are not wildcards of the rule are an error, as for any loop. The
values of a dimension listed under `variants:` must be among its variants, so a misspelled variant
in a scenario stops the Snakefile from loading.

`Compare` gets all scenarios as a `JobLoop`, with the dimensions as wildcards (`wc.prep`, `wc.fod`),
and puts the results side by side.
