"""An example rule: replace it with the pipeline's own rules.

Rule classes live in Python modules like this one, imported by the Snakefile. Here, Snakemake's
keywords (report, use, rule, ...) are ordinary names, unlike in the Snakefile itself.
"""
from pathlib import Path

from snakeplusplus import SnakeRule, Field

from scripts.greet import greet


class Greet(SnakeRule):
    """Write a greeting for one sample."""
    result_template = 'sample-{name}'
    # conda_env = 'envs/tool.yaml'   # run the jobs' commands in this conda environment (needs
                                     # use-conda: true in workflow/profiles/default/config.yaml)

    class ParamModel:
        greeting: str = Field('Hi', description='the word to greet with')

    class OutputModel:
        greeting: Path = Field('greeting.txt')

    def run(self, job, input, output, params, wildcards):
        job.log(f'Greeting {wildcards.name}')
        greet(params.greeting, wildcards.name, output.greeting)
