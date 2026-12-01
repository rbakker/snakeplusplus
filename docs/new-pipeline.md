# Start a new pipeline

[Download the pipeline template](snakeplusplus-template.zip){ .md-button }

The template is an empty snakeplusplus pipeline, with the folder layout that Snakemake
[recommends](https://snakemake.readthedocs.io/en/stable/snakefiles/deployment.html), adapted to
snakeplusplus, and a hello-world rule to replace:

```
my-pipeline/
├── README.md, LICENSE.md
├── AGENTS.md               # conventions for AI agents (CLAUDE.md points to it)
├── config/
│   ├── config.yaml         # settings for a run, with params per rule class
│   └── samples.json        # the sample sheet
├── workflow/
│   ├── Snakefile           # rule instances, connections and targets
│   ├── rules/              # rule classes, as a Python package
│   │   ├── __init__.py
│   │   └── hello.py
│   ├── scripts/            # helper modules, and scripts that jobs run
│   │   ├── __init__.py
│   │   └── greet.py
│   ├── envs/tool.yaml      # conda environments
│   └── profiles/default/config.yaml   # default command line options
├── resources/              # reference data
├── results/
└── logs/
```

Unzip it, rename the folder, and run it:

```bash
cd my-pipeline
snakemake -n        # what would run
snakemake           # Hello, world!
```

## How it differs from a plain Snakemake pipeline

- **Rule classes are Python modules** in `workflow/rules/`, not `.smk` files. Snakemake's parser
  does not read them, so its keywords are ordinary names there (see
  [Rule classes in a module](concepts/rules.md#rule-classes-in-a-module)). The `__init__.py`
  makes `rules` a regular Python package, so that no installed package of the same name can take
  its place; the same goes for `scripts`.
- **Imports need no `sys.path` changes**: Snakemake puts `workflow/` first on Python's path, so
  the Snakefile, the rule modules and the helpers import each other as
  `from scripts.volume_tools import Volume`. A script that a job runs as a command has its own
  folder on the path, and imports a helper next to it as `from volume_tools import Volume`.
- **Files of a run and files of the pipeline are kept apart.** The config, `results/`, `logs/`
  and `.snakemake/` are in the working directory: where `snakemake` is started, or `--directory`.
  The pipeline's own files are found from the pipeline folder: rule modules and helpers by
  importing them, resources through the `resources` pathvar, which the Snakefile points to the
  pipeline's `resources/`. So the same pipeline also runs from another folder, see
  [below](#running-an-installed-pipeline). Snakemake's default pathvars give `results/` and
  `logs/`, from which `configure(workflow.pathvars, ...)` takes the log and result folders.
- **There is no `report/` folder**: Snakemake's reports mark output files with `report()`, but
  in snakeplusplus Snakemake only sees the stamp files. The log files and `snakeplusplus-diagram`
  take that role; a report of the results is a rule like any other, writing into `results/`.
- **There is no `notebooks/` folder**: Snakemake's `notebook:` directive has no counterpart in
  snakeplusplus.

## Running an installed pipeline

A pipeline can be installed once, e.g. read-only on a shared cluster, and run by everyone in a
folder of their own. Copy its config there, adapt it, and point Snakemake to the Snakefile:

```bash
mkdir -p ~/study/config && cd ~/study
cp /pipelines/tractography/config/{config.yaml,samples.json} config/
snakemake -s /pipelines/tractography/workflow/Snakefile -n
```

The results, logs and `.snakemake/` of this run are in `~/study`; the pipeline's profile, rules,
scripts and resources come from `/pipelines/tractography`. A config can move the resources
elsewhere with `pathvars: {resources: /data/atlases}`.

Where a run keeps its files is decided by the working directory, so snakeplusplus checks it before
anything is written:

| situation | what happens |
|---|---|
| a config file outside the working directory (or its `config/` folder) | an error: run snakemake in the config's folder, or add `--directory` |
| no config file, and snakemake not started in the pipeline's own folder | an error: add `--directory <folder>` for the results and logs |
| a working directory that cannot be written, e.g. the installed pipeline itself | an error: run snakemake in a folder of your own |

A pipeline whose Snakefile has `configfile: 'config/config.yaml'`, like the template, needs that
file in the working directory; Snakemake stops if it is missing. Small pipelines without a
`configfile:` line run without a config, e.g. with `--config subject=01`.

## With an AI agent

`AGENTS.md` tells coding agents how a snakeplusplus pipeline is organized: where rule classes go,
which names to avoid, to start with a dry run, that a change in a rule's code does not rerun its
jobs, and never to touch `.snakemake/`. Agents that read `AGENTS.md` (or `CLAUDE.md`, which points
to it) then build on the template instead of inventing their own layout. Give the agent the
template, and ask it to replace the example with your pipeline.
