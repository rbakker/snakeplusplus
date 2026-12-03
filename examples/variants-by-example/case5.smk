# Case 5: two dimensions, and the combinations to run
configfile: 'case5.yaml'
from pathlib import Path
import snakeplusplus
from snakeplusplus import target, switch
from steps import Step
snakeplusplus.configure(dict(logs='logs/case5', results='results/case5'), config.get('params'),
                        variants=config.get('variants'))

# --8<-- [start:pipeline]
class A(Step): pass
class B(Step): pass
class C(Step): pass
class D(Step):
    class InputModel:
        x: Path
    result_template = '{rule}({route},{level})'

a = A()
b = B().set_input(x=a.get_output('x'))
c = C()
d = D().set_input(x=switch('route', {'ab': b.get_output('x'), 'c': c.get_output('x')}))
everything = target(d.foreach(config['scenarios']))
# --8<-- [end:pipeline]

snakeplusplus.build(locals())
