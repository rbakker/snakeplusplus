# Case 5: combinations of presets
configfile: 'case5.yaml'
from pathlib import Path
from typing import Literal
import snakeplusplus
from snakeplusplus import target
from steps import Step
snakeplusplus.configure(dict(logs='logs/case5', results='results/case5'), config.get('params'),
                        presets=config.get('presets'), variants=config.get('variants'))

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
