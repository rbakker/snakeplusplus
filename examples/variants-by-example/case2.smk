# Case 2: compare settings of one rule
configfile: 'case2.yaml'
from pathlib import Path
import snakeplusplus
from snakeplusplus import target, switch
from steps import Step
snakeplusplus.configure(dict(logs='logs/case2', results='results/case2'), config.get('params'),
                        presets=config.get('presets'), variants=config.get('variants'))

# --8<-- [start:pipeline]
class A(Step): pass
class B(Step): pass
class D(Step): pass

a = A()
b = B().set_input(x=a.get_output('x'))
d = D().set_input(x=b.get_output('x'))
everything = target(d)
# --8<-- [end:pipeline]

snakeplusplus.build(locals())
