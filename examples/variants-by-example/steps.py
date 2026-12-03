"""A stand-in for real tools, shared by the cases: each step's result says which steps made it,
with their parameters, e.g. `a(1) > b(5) > d(1)`."""
from pathlib import Path

from snakeplusplus import SnakeRule, Field


# --8<-- [start:step]
class Step(SnakeRule):
    class InputModel:
        x: Path | None = None
    class ParamModel:
        strength: int = 1
    class OutputModel:
        x: Path = Field('x.txt')

    def run(self, job, input, output, params, wildcards):
        before = input.x.read_text() + ' > ' if input.x else ''
        output.x.write_text(f'{before}{self.name}({params.strength})')
# --8<-- [end:step]
