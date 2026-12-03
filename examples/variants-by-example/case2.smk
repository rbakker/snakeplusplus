# Case 2: compare settings of the last rule
configfile: 'case2.yaml'
import snakeplusplus
from snakeplusplus import target
from steps import Step
snakeplusplus.configure(dict(logs='logs/case2', results='results/case2'), config.get('params'),
                        variants=config.get('variants'))

# --8<-- [start:pipeline]
class A(Step): pass
class B(Step): pass
class D(Step):
    result_template = '{rule}({level})'

a = A()
b = B().set_input(x=a.get_output('x'))
d = D().set_input(x=b.get_output('x'))
everything = target(d.foreach(level=config['scenarios']))
# --8<-- [end:pipeline]

snakeplusplus.build(locals())
