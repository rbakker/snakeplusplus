"""An example helper, used by the rule Greet: replace it with the pipeline's own helpers.

Rule modules import it as `from scripts.greet import greet`; so do other modules in this folder.
"""


def greet(greeting, name, output_file):
    """Write a greeting to output_file."""
    with open(output_file, 'w') as f:
        f.write(f'{greeting}, {name}!\n')
