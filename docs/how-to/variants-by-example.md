# Presets and variants by example

Variants let one run compare several versions of a pipeline. This page builds them up in five
small cases, on the same four rules, so that each idea shows on its own. Each case is a runnable
Snakefile in `examples/variants-by-example/`, and a test checks the jobs and results shown here.
For a realistic pipeline, see [Compare pipeline variants](variants.md).

## Three words

| word | what it is | where it is written |
|---|---|---|
| **preset** | a named collection of settings: the parameters it sets, per rule or rule class | under `presets:` in the config |
| **variant** | a version of the pipeline: a combination of presets | a list under `variants:` in the config |
| **base variant** | the pipeline as configured, without presets | `[]` in that list |

A job carries the presets of its variant that change its rule, or a job it depends on. They are
in its name, e.g. `d(strong)`; the base variant's jobs have no suffix. A job that would be the
same in several variants is shared by them, and runs once.

## The pipeline

Four rules: `A → B`, and `C`; `D` takes its input from `B` or from `C`. Each step is a stand-in
that writes which steps made its result, with their `strength` parameter, e.g.
`a(1) > b(5) > d(1)`:

```python
--8<-- "examples/variants-by-example/steps.py:step"
```

## Case 1: one setting at a time

Without presets, the config's `params:` sets the parameters, and `D` chooses its input by its
parameter `route`:

```python
--8<-- "examples/variants-by-example/case1.smk:pipeline"
```

```yaml title="case1.yaml"
--8<-- "examples/variants-by-example/case1.yaml:config"
```

| jobs | result of `d` |
|---|---|
| `a`, `b`, `d` | `a(1) > b(1) > d(1)` |

With `route: c`, `c` and `d` run, and `d`'s result `c(1) > d(1)` replaces the previous one, in
the same folder `d/`. There is one result at a time: to keep both, run them as variants.

## Case 2: compare settings of one rule

A preset `strong` sets `D`'s strength, and the variants are the base variant and `strong`:

```python
--8<-- "examples/variants-by-example/case2.smk:pipeline"
```

```yaml title="case2.yaml"
--8<-- "examples/variants-by-example/case2.yaml:config"
```

| jobs | results of `d` |
|---|---|
| `a`, `b` once; `d` twice | `d`: `a(1) > b(1) > d(1)`, `d(strong)`: `a(1) > b(1) > d(5)` |

`strong` does not change `A` or `B`, so they run once, for both variants.

## Case 3: compare two routes

A preset `route_c` sets the parameter by which a function of `D`'s parameters chooses its input:

```python
--8<-- "examples/variants-by-example/case3.smk:pipeline"
```

```yaml title="case3.yaml"
--8<-- "examples/variants-by-example/case3.yaml:config"
```

| jobs | results of `d` |
|---|---|
| `a`, `b`, `c` once; `d` twice | `d`: `a(1) > b(1) > d(1)`, `d(route_c)`: `c(1) > d(1)` |

Each job of `d` only runs the rules of its own route.

## Case 4: presets that change earlier rules

Presets can change any rule, also early ones; nothing in the Snakefile changes for that:

```yaml title="case4.yaml"
--8<-- "examples/variants-by-example/case4.yaml:config"
```

| rule | jobs |
|---|---|
| `a` | 2: `a`, shared by the base variant and `b5`; and `a(a5)` (`route_c` does not use `A`) |
| `b` | 3: `b`, `b(a5)`, `b(b5)` |
| `c` | 1 |
| `d` | 4: `d`, `d(route_c)`, `d(a5)`, `d(b5)` |

`a5` changes `A`, so `b(a5)` runs too: `B` depends on `A`. `b5` changes `B` only, so it uses the
base variant's `a`. From the first rule a preset changes on, a variant has jobs of its own.

## Case 5: combinations of presets

A variant can combine presets, here `route_c` and `strong`:

```yaml title="case5.yaml"
--8<-- "examples/variants-by-example/case5.yaml:config"
```

| jobs | folders of `d` |
|---|---|
| `a`, `b`, `c` once; `d` four times | `d`, `d(strong)`, `d(route_c)`, `d(route_c+strong)` |

The presets of a job are joined with `+`, in the order of the config. A rule that compares the
variants loops over them with `foreach_variant()`; see [Compare pipeline
variants](variants.md#comparing-the-variants).

## Rules of thumb

- **Different parameters:** a preset that sets them, per rule class or per rule.
- **Different rules:** an input given as a function of `params`, and a preset that sets the parameter.
- **Variants to run:** a list of presets and combinations of presets; `[]` for the base variant.
- **A variant differs only in parameters:** `run()` and input functions must not look at which
  variant a job belongs to; record it with `job.presets`.

## Mistakes caught when the Snakefile is loaded

| mistake | message |
|---|---|
| a preset names something that is neither a rule nor a rule class | `presets.strong sets parameters of E, which is neither a rule nor a rule class of this pipeline` |
| a variant with a preset that does not exist | `configure(): variant 'medium': medium is not a preset; the presets are: strong` |
| a value that the parameter cannot have | `presets.route_x: D.route='x' is not valid: …` |
| two presets of a variant that set the same parameter differently | `variant a5+a6: the presets a5, a6 set a.strength to different values (a5: 5, a6: 6)` |

One mistake is not caught: a preset that changes a rule that none of its variant's jobs uses,
e.g. `route_c` combined with a preset for `A`. It has no effect.
