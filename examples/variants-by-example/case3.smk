# Case 3: compare two routes
configfile: 'case3.yaml'
from pathlib import Path
import snakeplusplus
from snakeplusplus import target, switch
from steps import Step
snakeplusplus.configure(dict(logs='logs/case3', results='results/case3'), config.get('params'),
                        variants=config.get('variants'))

# --8<-- [start:pipeline]
class A(Step): pass
class B(Step): pass
class C(Step): pass
class D(Step):
    class InputModel:
        x: Path
    result_template = '{rule}({route})'

a = A()
b = B().set_input(x=a.get_output('x'))
c = C()
d = D().set_input(x=switch('route', {'ab': b.get_output('x'), 'c': c.get_output('x')}))
everything = target(d.foreach(route=config['scenarios']))
# --8<-- [end:pipeline]

snakeplusplus.build(locals())
