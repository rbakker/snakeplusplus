# Case 4: variants that change earlier rules of a route
configfile: 'case4.yaml'
from pathlib import Path
import snakeplusplus
from snakeplusplus import target, switch
from steps import Step
snakeplusplus.configure(dict(logs='logs/case4', results='results/case4'), config.get('params'),
                        variants=config.get('variants'))

# --8<-- [start:pipeline]
class A(Step):
    result_template = '{rule}({route})'
class B(Step):
    result_template = '{rule}({route})'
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
