# Variants and scenarios by example

Variants let one run compare several versions of a pipeline. This page builds them up in five
small cases, on the same four rules, so that each idea shows on its own. Each case is a runnable
Snakefile in `examples/variants-by-example/`, and a test checks the jobs and results shown here.
For a realistic pipeline, see [Compare pipeline variants](variants.md).

## Four words

| word | what it is | where it is written |
|---|---|---|
| **dimension** | a wildcard whose values are versions of the pipeline, e.g. `route` | in the `result_template` of the rules whose results depend on it, and under `variants:` |
| **variant** | one value of a dimension, e.g. `ab`, with the parameters it changes per rule class | under `variants:` in the config |
| **scenario** | a variant, or a combination of variants of several dimensions, to run | a list in the config, used by the target |
| **base** | the variant that another variant is a copy of, with a few parameters changed | `base:` in a variant |

A variant belongs to a dimension, not to a rule: it can change parameters of any rule classes,
as long as their rules carry the dimension.

## The pipeline

Four rules: `A → B`, and `C`; `D` takes its input from `B` or from `C`. Each step is a stand-in
that writes which steps made its result, with their `strength` parameter, e.g.
`a(1) > b(5) > d(1)`:

```python
--8<-- "examples/variants-by-example/steps.py:step"
```

## Case 1: one setting at a time

Without variants, the config sets the parameters, and `D` chooses its input by its parameter
`route`:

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
the same folder `d/`. There is one result at a time: to keep both, `d` needs a dimension.

## Case 2: compare settings of one rule

To compare two settings of `D`, give `D` a dimension, `level`, and list its variants: the
parameters each variant changes, per rule class. Only `D` has `{level}` in its template:

```python
--8<-- "examples/variants-by-example/case2.smk:pipeline"
```

```yaml title="case2.yaml"
--8<-- "examples/variants-by-example/case2.yaml:config"
```

| jobs | results of `d` |
|---|---|
| `a`, `b` once; `d` twice | `d(weak)`: `a(1) > b(1) > d(1)`, `d(strong)`: `a(1) > b(1) > d(5)` |

`A` and `B` do not have the dimension, so they run once, for both variants.

## Case 3: compare two routes

To compare the two routes, make the route a dimension, and let `switch()` choose `D`'s input by
the wildcard. The variants change no parameters, so they are empty:

```python
--8<-- "examples/variants-by-example/case3.smk:pipeline"
```

```yaml title="case3.yaml"
--8<-- "examples/variants-by-example/case3.yaml:config"
```

| jobs | results of `d` |
|---|---|
| `a`, `b`, `c` once; `d` twice | `d(ab)`: `a(1) > b(1) > d(1)`, `d(c)`: `c(1) > d(1)` |

Each job of `d` only runs the rules of its own route.

## Case 4: variants that change earlier rules

To compare route `ab` with versions in which `A` or `B` is stronger, those rules need the
dimension too: a variant can only change a rule that has the dimension in its template. And every
rule after it needs the dimension as well, since its results then differ too; if it is missing,
the Snakefile does not load, with a message that names the template to change. Here `A`, `B` and
`D` have `{route}`; `C` does not:

```python
--8<-- "examples/variants-by-example/case4.smk:pipeline"
```

The new variants are copies of `ab` with one parameter changed, so they get `base: ab`:

```yaml title="case4.yaml"
--8<-- "examples/variants-by-example/case4.yaml:config"
```

| rule | jobs |
|---|---|
| `a` | 2: `a(ab)`, shared with `ab-b5`; and `a(ab-a5)` |
| `b` | 3: one each for `ab`, `ab-a5`, `ab-b5` |
| `c` | 1 |
| `d` | 4 |

A variant with a base runs the base's job wherever it changes nothing: `ab-b5` changes `B`, not
`A`, so it uses `a(ab)`. From the first rule it changes on, it has jobs of its own. In the switch,
a variant with a base takes its base's case, so the switch only needs `ab` and `c`.

Without `base`, `ab-a5` would be a variant of its own: the Snakefile would not load until the
switch had a case for it, and `a` would run for every variant of route `ab`.

## Case 5: two dimensions, chosen combinations

With two dimensions, the scenarios choose which combinations to run, here three of the four:

```python
--8<-- "examples/variants-by-example/case5.smk:pipeline"
```

```yaml title="case5.yaml"
--8<-- "examples/variants-by-example/case5.yaml:config"
```

| jobs | folders of `d` |
|---|---|
| `a`, `b`, `c` once; `d` three times | `d(ab,weak)`, `d(ab,strong)`, `d(c,weak)` |

`d.foreach(config['scenarios'])` loops over the scenarios, as dicts of wildcards. A loop over a
rule with only some of the dimensions, e.g. a summary per route, takes the same list with
`foreach(config['scenarios'], partial=True)`: each scenario is reduced to the rule's wildcards.

## Rules of thumb

- **Where the dimension goes:** in the template of every rule that a variant changes, and of all
  rules after it, up to the target. Rules without it run once and serve all variants.
- **Different parameters:** list them under the variant, per class.
- **Different rules:** `switch()` on the dimension.
- **A copy of a variant with a few changes:** `base:`. Then the dimension can be in all rules of a
  chain; only the rules that change, and the ones after them, run again.
- **Scenarios:** with one dimension, a list of variants; with several, a list of dicts.

## Mistakes caught when the Snakefile is loaded

| mistake | message |
|---|---|
| a variant changes a class whose rules do not have the dimension | `variants.level.strong sets parameters of A, but no rule of class A has the wildcard {level}: add it to their result_template` |
| a scenario that is not a variant | `D: level has no variant medium; its variants are: weak, strong (see variants in the config)` |
| a variant that a switch has no case for (and no base with one) | `D.x: switch('route', ...): no case for route='ab-a5'. Add them, or annotate D.x as optional to get None for them` |

One mistake is not caught: a variant that changes a class that none of its jobs uses, e.g. a
variant of route `c` that changes `A`. It has no effect.
