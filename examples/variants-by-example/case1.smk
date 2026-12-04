# Case 1: one setting at a time, no variants
configfile: 'case1.yaml'
from typing import Literal
from pathlib import Path
import snakeplusplus
from snakeplusplus import target
from steps import Step
snakeplusplus.configure(dict(logs='logs/case1', results='results/case1'), config.get('params'))

# --8<-- [start:pipeline]
class A(Step): pass
class B(Step): pass
class C(Step): pass
class D(Step):
    class InputModel:
        x: Path
    class ParamModel:
        strength: int = 1
        route: Literal['ab', 'c'] = 'ab'

a = A()
b = B().set_input(x=a.get_output('x'))
c = C()
d = D()
d.set_input(x=d.switch_param('route')
                .case('ab', b.get_output('x'))
                .case('c', c.get_output('x')))
everything = target(d)
# --8<-- [end:pipeline]

snakeplusplus.build(locals())
