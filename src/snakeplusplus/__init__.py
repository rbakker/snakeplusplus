import os
from os import path as op
import json
from itertools import zip_longest
import string
import itertools
import keyword
import re
import glob
import sys
import shutil
from datetime import datetime

from typing import Any, Dict, Tuple, Type, Union
from types import SimpleNamespace
from pydantic import BaseModel, Field, ConfigDict, TypeAdapter, Json
from pydantic_core import PydanticUndefined

from .jobmonitor import JobMonitor, JobResult, LoopOutput, JobError, UpstreamFailedError, previous_run, format_upstream_failures, format_exception_remapped, replace_inner_extension, job_state_file, JOB_STATES, STAMP_DIR, blocked_paths, permission_advice, from_logged_path, is_elsewhere, read_log_header, params_to_json, to_logged_path

import inspect
import pathlib
import typing
import functools
from beartype.door import TypeHint


# Public API: what `from snakeplusplus import *` exports and what the reference docs show.
__all__ = [
    # building blocks for rule classes
    'SnakeRule', 'SnakeCheckpoint', 'Fixed', 'Extensible', 'Field', 'Json', 'PathPrefix',
    # what SnakeRule.run() receives
    'JobMonitor', 'JobResult', 'JobLoop', 'JobError',
    # Snakefile functions
    'configure', 'target', 'build',
]


_builder = None

# Snakemake part of snakeplusplus, included by build(). (Snakefiles that include it themselves still work.)
SNAKEFILE = op.join(op.dirname(op.abspath(__file__)), 'snakeplusplus.smk')
_read_only = False  # set by snakeplusplus.diagram: parse the Snakefile without touching any files

def _get_builder():
    if _builder is None:
        raise RuntimeError("PipelineBuilder has not been configured. Call snakeplusplus.configure(...) first.")
    return _builder


# Base classes for the models of a rule. Any class can be used as a field type (checked with isinstance).
class Fixed(BaseModel):
    """Base class for a model that accepts only the fields it declares. This is the default: a model
    declared without base class, e.g. `class InputModel:`, becomes a Fixed model."""
    model_config = ConfigDict(extra="forbid",validate_default=True,arbitrary_types_allowed=True)


class Extensible(BaseModel):
    """Base class for a model that also accepts fields it does not declare, e.g. a rule that takes
    any number of inputs."""
    model_config = ConfigDict(extra="allow",validate_default=True,arbitrary_types_allowed=True)


class PartialFormatter(string.Formatter):
    def get_value(self, key, args, kwargs):
        if isinstance(key, str):
            if key in kwargs:
                return kwargs[key]
            # leave unknown fields untouched
            return "{" + key + "}"
        return string.Formatter.get_value(self, key, args, kwargs)

partial_formatter = PartialFormatter()


def is_assignable(actual: type, expected: type) -> bool:
    """True if a value of type `actual` can satisfy a field of type `expected`."""
    return TypeHint(actual) <= TypeHint(expected)


def _validate_keys(model, data, owner='', what='keys'):
    """Check that `data` has all required fields of `model`, and (for a Fixed model) no others."""
    required = [name for name, f in model.model_fields.items() if f.is_required()]
    missing = [k for k in required if k not in data]
    extra = [k for k in data if k not in model.model_fields] if model.model_config.get("extra") == "forbid" else []
    if missing or extra:
        problems = []
        if extra:
            problems.append(f"unknown {what}: {', '.join(extra)}")
        if missing:
            problems.append(f"missing {what}: {', '.join(missing)}")
        has = ', '.join(model.model_fields) or 'none'
        raise ValueError(f"{owner}: {'; '.join(problems)}. The {what} are: {has}")


def _validate_key(model, key, owner):
    """Check whether `key` is a field name of `model`, or a pattern like 'DRT_{hemi}' that matches one."""
    if '{' in key:
        if not _key_matches(model, key):
            raise KeyError(f"{owner} has no output that matches {key!r}")
    elif key not in model.model_fields:
        raise KeyError(f"{owner} has no output {key!r}")


def _key_matches(model, pattern):
    """Field names of `model` that match a key pattern like 'DRT_{hemi}'."""
    regex = ''.join(re.escape(part) if i % 2 == 0 else '.+'
                    for i, part in enumerate(re.split(r'\{(\w+)\}', pattern)))
    return [name for name in model.model_fields if re.fullmatch(regex, name)]


class ParserAnnotationError(TypeError):
    """Raised when a parser passed to get_output lacks required type hints."""


class LoopError(JobError):
    """Raised when the wildcard iterator of a `foreach` loop fails."""


def _positional_params(parser):
    try:
        sig = inspect.signature(parser)
    except (ValueError, TypeError) as e:
        raise ParserAnnotationError(
            f"Could not inspect signature of parser function {parser!r}: {e}"
        ) from e
    return [
        p for p in sig.parameters.values()
        if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD, p.VAR_POSITIONAL)
    ]


def _get_parser_types(parser: typing.Callable) -> tuple[type, type]:
    """Returns (input_type, output_type) for a parser function.

    Raises ParserAnnotationError if the parser is missing annotations,
    since this check must happen before any promises are resolved.
    """
    target = parser.func if isinstance(parser, functools.partial) else parser

    name = getattr(target, '__name__', repr(parser))
    params = [p for p in _positional_params(parser) if p.kind != p.VAR_POSITIONAL]
    if not params:
        raise ParserAnnotationError(
            f"Parser {name}() must accept at least one positional argument"
        )

    hints = typing.get_type_hints(target)

    first_param = params[0]
    if first_param.name not in hints:
        raise ParserAnnotationError(
            f"Parser {name}() needs type hints, so that connections can be checked: add one for its argument '{first_param.name}'"
        )
    if "return" not in hints:
        raise ParserAnnotationError(
            f"Parser {name}() needs type hints, so that connections can be checked: add one for its return value"
        )

    return hints[first_param.name], hints["return"]


def _parser_wants_wildcards(parser) -> bool:
    """A parser gets the wildcards as 2nd argument only if it has a 2nd positional argument
    without default value, or one that is named `wildcards`."""
    params = _positional_params(parser)
    if any(p.kind == p.VAR_POSITIONAL for p in params):
        return True
    if len(params) < 2:
        return False
    second = params[1]
    return second.default is inspect.Parameter.empty or second.name == 'wildcards'


def _apply_parser(parser, value, wildcards):
    if parser is None:
        return value
    return parser(value, wildcards) if _parser_wants_wildcards(parser) else parser(value)


def _output_kinds(output_model):
    """The names of the file outputs (Path, Path | None, PathPrefix, JobLoop[Path]) and of the value
    outputs (everything else) of an OutputModel. The annotation decides, not the type of a value."""
    files, values = [], []
    for key, field in output_model.model_fields.items():
        is_file = _path_annotation(field.annotation)[0] or _loop_output_annotation(field.annotation)[0] is not None
        (files if is_file else values).append(key)
    return files, values


def _is_list_of_paths(annotation):
    """Whether an annotation is a list, tuple or set of paths, e.g. list[Path] (not JobLoop[Path])."""
    import types
    if _loop_output_annotation(annotation)[0] is not None:
        return False
    args = [a for a in typing.get_args(annotation) if a is not type(None)]
    if typing.get_origin(annotation) in (typing.Union, types.UnionType):
        return any(_is_list_of_paths(a) for a in args)
    return (typing.get_origin(annotation) in (list, tuple, set, frozenset)
            and any(a is not Ellipsis and _path_annotation(a)[0] for a in args))


def _admits_dict(annotation):
    """Whether an input annotation accepts a dict as it is, e.g. dict[str, Path] or Any."""
    import collections.abc
    import types
    if annotation in (dict, typing.Any, object) or typing.get_origin(annotation) in (dict, collections.abc.Mapping):
        return True
    if typing.get_origin(annotation) in (typing.Union, types.UnionType):
        return any(_admits_dict(a) for a in typing.get_args(annotation))
    return isinstance(annotation, type) and issubclass(annotation, BaseModel)


def _output_value(result, key):
    """Get output `key` from a JobResult, or the JobResult itself if key is None.
    Returns None if the output is not listed in the log file (e.g. because the job failed)."""
    if key is None:
        return result
    try:
        return getattr(result, key)
    except AttributeError:
        return None


class PathPrefix(type(pathlib.Path())):
    """An output that is the start of file names, for tools that write several files with a common
    prefix, e.g. `prefix: PathPrefix = Field('{tract}({hemi})_')`. Like a Path output, it gets the
    job's result path in front. A job must create at least one file whose name starts with it, and
    on a rerun those files are removed like other outputs. Use it as `f'{output.prefix}tracts.tck'`.

    With an empty name, `Field('')`, it is the job's own prefix (or folder): all files of the job,
    e.g. for a tool with an `-output_prefix` option and a `result_template` that ends with `*`.
    """
    @classmethod
    def __get_pydantic_core_schema__(cls, source_type, handler):
        from pydantic_core import core_schema
        def validate(value):
            if isinstance(value, cls):
                return value
            if isinstance(value, (str, os.PathLike)):
                return cls(value)
            raise ValueError(f'expected a path prefix (str or path), got {type(value).__name__}')
        return core_schema.no_info_plain_validator_function(
            validate, serialization=core_schema.to_string_ser_schema())

    def matches(self):
        """Existing files and folders whose name starts with this prefix."""
        return _prefix_matches(str(self))


def _prefix_matches(prefix):
    # a trailing separator would be removed by Path, so prefixes are handled as strings
    return sorted(glob.glob(glob.escape(prefix) + '*'))


def _short_type_name(annotation):
    """A type as written in code, without module names: JobLoop[Path | None] rather than
    snakeplusplus.JobLoop[pathlib.Path | None]."""
    if annotation is None:
        return ''
    name = getattr(annotation, '__name__', None)
    if name and not getattr(annotation, '__args__', None):
        return name
    return re.sub(r"<class '([\w.]+)'>", r'\1', re.sub(r'\b(?:\w+\.)+(\w+)', r'\1', str(annotation)))


def _loop_output_annotation(annotation):
    """(JobLoop[...] annotation or None, optional) for an OutputModel field: an output with several
    files from one job is annotated `JobLoop[Path]`, optionally `| None`."""
    if typing.get_origin(annotation) is JobLoop:
        return annotation, False
    args = typing.get_args(annotation)
    if type(None) in args:
        loops = [a for a in args if typing.get_origin(a) is JobLoop]
        if len(loops) == 1 and len(args) == 2:
            return loops[0], True
    return None, False


def _loop_output_keys(rule_cls, field):
    """The keys within a job of a loop output: the names in its file name pattern that are not
    wildcards of the rule, e.g. ['param'] for 'tract_{param}.tck'."""
    names = re.findall(r'\{(\w+)\}', field.default) if isinstance(field.default, str) else []
    return [n for n in dict.fromkeys(names) if n not in rule_cls._wildcard_names()]


def _is_prefix_annotation(annotation):
    """True for PathPrefix, also as `PathPrefix | None`."""
    if annotation is PathPrefix:
        return True
    return any(a is PathPrefix for a in typing.get_args(annotation))


def _path_annotation(annotation):
    """(is_path, optional) for an OutputModel field: Path or a Path subclass, optionally `| None`."""
    import pathlib
    import types
    args = typing.get_args(annotation)
    optional = False
    if typing.get_origin(annotation) in (typing.Union, types.UnionType) and type(None) in args:
        optional = True
        rest = [a for a in args if a is not type(None)]
        if len(rest) != 1:
            return False, optional
        annotation = rest[0]
    is_path = isinstance(annotation, type) and issubclass(annotation, (pathlib.PurePath, os.PathLike))
    return is_path, optional


def _created_since(path, since, recursive=False):
    """True if `path` was modified at or after `since` (a datetime or timestamp); with `recursive`,
    a folder and everything in it. Symbolic links are not followed. A margin of 2 seconds covers
    file systems with a coarse time resolution."""
    since = since.timestamp() if isinstance(since, datetime) else since
    newer = lambda p: os.lstat(p).st_mtime >= since - 2
    if not newer(path):
        return False
    if recursive:
        for root, dirs, files in os.walk(path):
            if not all(newer(op.join(root, f)) for f in dirs + files):
                return False
    return True


def _admits_job_error(annotation):
    """True if JobError appears anywhere in a type annotation, e.g. `list[Path | JobError]`."""
    if annotation is JobError:
        return True
    return any(_admits_job_error(a) for a in typing.get_args(annotation))


def _is_incomplete_checkpoint(exc):
    # Snakemake uses this exception for control flow: it must never be caught.
    return type(exc).__name__ == 'IncompleteCheckpointException'


def _threads_for(budget, cores, owner='rule'):
    """The number of threads for a threads_budget: a whole number, or an expression of `cores`
    such as 'cores/2' or 'cores-2' (rounded down), kept between 1 and `cores`."""
    import ast
    if isinstance(budget, bool) or not isinstance(budget, (int, str)):
        raise TypeError(f"{owner}.threads_budget must be a whole number or an expression such as "
                        f"'cores/2', got {budget!r}")
    if isinstance(budget, int):
        value = budget
    else:
        def evaluate(node):
            if isinstance(node, ast.Expression):
                return evaluate(node.body)
            if isinstance(node, ast.Name) and node.id in ('cores', 'all'):  # 'all' as in `snakemake -c all`
                return cores
            if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)) and not isinstance(node.value, bool):
                return node.value
            if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Add, ast.Sub, ast.Mult, ast.Div)):
                a, b = evaluate(node.left), evaluate(node.right)
                return {ast.Add: a + b, ast.Sub: a - b, ast.Mult: a * b,
                        ast.Div: a / b if b else 0}[type(node.op)]
            raise ValueError
        try:
            value = evaluate(ast.parse(budget.strip(), mode='eval'))
        except (SyntaxError, ValueError):
            raise ValueError(f"{owner}.threads_budget = {budget!r} is not a valid expression; use "
                             f"'cores' (or 'all') with + - * / and numbers, e.g. 'cores/2' or 'cores-2'") from None
    return max(1, min(int(value), cores))


def _template_wildcards(template):
    """Names of the wildcards in a template, in order of appearance, without `{rule}`."""
    names = re.findall(r'\{(\w+)\}', template or '')
    return list(dict.fromkeys(n for n in names if n != 'rule'))


def _check_model_names(cls):
    """A nested class with a name close to InputModel, OutputModel or ParamModel is most likely a
    typo, e.g. `outputModel`; it would be ignored, and the rule would silently have no outputs."""
    import difflib
    known = ['InputModel', 'OutputModel', 'ParamModel']
    for name, value in cls.__dict__.items():
        if isinstance(value, type) and name not in known:
            close = difflib.get_close_matches(name, known, n=1, cutoff=0.75) or \
                    [k for k in known if k.lower() == name.lower()]
            if close:
                raise TypeError(f"{cls.__name__}.{name}: did you mean {close[0]}? A class named {name} "
                                f"is not used by snakeplusplus.")


def _check_template(cls_name, attr, template):
    if not isinstance(template, str):
        raise TypeError(f"{cls_name}.{attr} must be a string, got {type(template).__name__}")
    if re.search(r'\{\w+\}\{\w+\}', template):
        raise TypeError(f"{cls_name}.{attr} = {template!r}: two wildcards without anything between them "
                        f"would make names ambiguous; separate them, e.g. with '_' or '/'")
    if '*' in template[:-1]:
        raise TypeError(f"{cls_name}.{attr} = {template!r}: '*' can only be at the end (a file name prefix)")
    for name in re.findall(r'\{([^}]*)\}', template):
        if not re.fullmatch(r'\w+', name):
            raise TypeError(f"{cls_name}.{attr} = {template!r}: {{{name}}} is not a valid wildcard name")


def _with_rule(template):
    """A result template with the rule name in it: at `{rule}`, or else as the last part."""
    if '{rule}' in template:
        return template
    if template.endswith('*'):
        prefix = template[:-1]
        sep = '' if not prefix or prefix[-1] in '_-./' else '_'
        return prefix + sep + '{rule}_*'
    folder = template.rstrip('/')
    return (folder + '/' if folder else '') + '{rule}/'


def _log_name_template(result_template, log_template=None):
    """The log file name pattern (without folder and extension), with `{rule}`."""
    if log_template is None:
        # The parts of the path, joined with '_'. A part whose wildcards all appear again further on
        # adds nothing and is left out, so that a BIDS-style template such as
        # 'sub-{subject}/ses-{session}/sub-{subject}_ses-{session}_*' gives 'sub-01_ses-1_<rule>'.
        parts = _with_rule(result_template).rstrip('*').rstrip('/').split('/')
        kept = []
        for i, part in enumerate(parts):
            later = set().union(*(_template_wildcards(p) for p in parts[i + 1:]))
            if i < len(parts) - 1 and '{rule}' not in part and set(_template_wildcards(part)) <= later:
                continue
            kept.append(part)
        return '_'.join(kept).rstrip('_-.')
    name = log_template[:-4] if log_template.endswith('.log') else log_template
    if '{rule}' not in name:
        name += ('' if not name or name[-1] in '_-./' else '_') + '{rule}'
    return name


def _template_from_wildcard_model(model):
    """The result_template that gives the same names as an old-style WildcardModel."""
    if isinstance(model, type) and issubclass(model, BaseModel):
        # a pydantic model keeps its fields (and their defaults) in model_fields
        defaults = {name: field.default for name, field in model.model_fields.items()}
    else:
        defaults = {}
        for name in getattr(model, '__annotations__', {}):
            default = getattr(model, name, None)
            defaults[name] = getattr(default, 'default', default)
    return '/'.join((d if isinstance(d, str) else '{}').format('{' + name + '}') for name, d in defaults.items())


def _snakemake_names():
    """Names that Snakemake's own module `snakemake.workflow` defines. A Snakefile runs in that
    module's namespace, so a variable with such a name replaces what Snakemake itself uses."""
    global _SNAKEMAKE_NAMES
    if _SNAKEMAKE_NAMES is None:
        import ast
        names = set()
        try:
            import importlib.util
            module = sys.modules.get('snakemake.workflow')
            path = module.__file__ if module else importlib.util.find_spec('snakemake.workflow').origin
            tree = ast.parse(open(path).read())
            for node in tree.body:
                if isinstance(node, (ast.Import, ast.ImportFrom)):
                    names.update((a.asname or a.name).split('.')[0] for a in node.names)
                elif isinstance(node, (ast.FunctionDef, ast.ClassDef, ast.AsyncFunctionDef)):
                    names.add(node.name)
                elif isinstance(node, (ast.Assign, ast.AnnAssign)):
                    targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                    names.update(t.id for t in targets if isinstance(t, ast.Name))
        except Exception:
            pass
        _SNAKEMAKE_NAMES = names
    return _SNAKEMAKE_NAMES

_SNAKEMAKE_NAMES = None


def _check_rule_names(names):
    """Rule names are variables in the Snakefile, which runs in Snakemake's own namespace: a name
    that hides a Python built-in or a name of Snakemake can make Snakemake itself fail."""
    import builtins
    problems = []
    for name in names:
        if hasattr(builtins, name):
            problems.append(f"'{name}' would hide Python's built-in {name}()")
        elif name in _snakemake_names():
            problems.append(f"'{name}' would replace Snakemake's own '{name}'")
    if problems:
        raise NameError("These rule names cannot be used, because the Snakefile runs in Snakemake's "
                        "own namespace:\n  " + '\n  '.join(problems) +
                        "\nChoose other names, e.g. with a suffix: 'filter_tracts' instead of 'filter'.")


def _as_dict(wildcards):
    if isinstance(wildcards, dict):
        return wildcards
    return dict(wildcards.items()) if hasattr(wildcards, 'items') else dict(wildcards or {})


def _dynamic(val, wildcards):
    """An input as it is for one job: for an input function, its result, where a rule or loop
    becomes its output promise. An input function may thus choose a connection per job, e.g.
    `tck=lambda wildcards: tracking.get_output(f'DRT_{wildcards.hemi}')`."""
    if _is_input_function(val):
        val = val(wildcards)
        if isinstance(val, (SnakeRule, LoopPromise)):
            val = val.get_output()
    return val


class _Wildcards(dict):
    """Wildcards as a dict that also allows attribute access (`wildcards.subject`), like Snakemake's."""
    def __getattr__(self, name):
        try:
            return self[name]
        except KeyError:
            raise AttributeError(name) from None


def _promise_stamps(promise, wildcards):
    """The stamp file(s) Snakemake waits for, for an output promise of a rule or loop."""
    source = promise.rule_or_loop
    if isinstance(source, LoopPromise):
        return source._input_stamps(wildcards)
    return source._input_stamp(wildcards)


def _is_input_function(val):
    return callable(val) and not isinstance(val, (SnakeRule, LoopPromise, OutputPromise, type))


def _arg_names(fn):
    """The names of a function's arguments, or None if they cannot be known."""
    fn = getattr(fn, '_wrapped', fn)
    try:
        parameters = inspect.signature(fn).parameters.values()
    except (TypeError, ValueError):
        return None
    return [p.name for p in parameters if p.kind is not p.VAR_KEYWORD and p.kind is not p.VAR_POSITIONAL]


def _reads_params(fn):
    """A function of the receiving job's parameters: one with an argument named `params`."""
    return 'params' in (_arg_names(fn) or [])


def _only_params(fn):
    """A function of the parameters only, evaluated when the Snakefile is loaded."""
    return _arg_names(fn) == ['params']


def _fn_name(fn):
    fn = getattr(fn, '_wrapped', fn)
    name = getattr(fn, '__name__', None) or type(fn).__name__
    return f"{name}({', '.join(_arg_names(fn) or [])})"


def _check_function_args(fn, where):
    """A function that reads the parameters takes `params`, and optionally `wildcards`, by name."""
    names = _arg_names(fn) or []
    if 'params' in names and set(names) - {'params', 'wildcards'}:
        raise TypeError(f"{where}: a function of the parameters takes `params`, and optionally `wildcards`; "
                        f"{_fn_name(fn)} also takes {', '.join(n for n in names if n not in ('params', 'wildcards'))}")


def _call_with(fn, wildcards, get_params):
    """Call an input or loop function: with the job's parameters (and wildcards) by name if it reads
    the parameters (see _reads_params), else with the wildcards."""
    names = _arg_names(fn) or []
    if 'params' in names:
        kwargs = {'params': get_params()}
        if 'wildcards' in names:
            kwargs['wildcards'] = wildcards
        return fn(**kwargs)
    return fn(wildcards)


def _evaluate(fn, params, where):
    """A function of the parameters, called while the Snakefile is loaded; an error in it says
    where it is used, and in which variant."""
    try:
        return fn(params=params)
    except _KnownPerJob:
        raise
    except Exception as e:
        what = where if _fn_name(fn) in where else f"{where}: {_fn_name(fn)}"
        raise TypeError(f"{what} failed: {type(e).__name__}: {e}") from e


def _in_variant(variant):
    if variant is None:
        return ''
    return ' in the base variant' if variant == BASE_VARIANT else f' in variant {variant}'


_ABSENT = object()  # an input that a dict of inputs leaves out


class _ParamInput:
    """An input given as a function of the receiving job's parameters, `lambda params: ...`, or one
    input of a function given to set_input() that returns a dict of inputs (`shared` is then the
    memo of that function's result, the same for all its inputs, and `given` the inputs given as
    keywords). `per_variant` is what it gives in each variant, after build() checked it, if that
    is known when the Snakefile is loaded."""
    def __init__(self, fn, key, shared=None, given=()):
        self.fn = fn
        self.key = key
        self.shared = shared
        self.given = set(given)
        self.only_params = _only_params(fn)
        self.per_variant = None

    def __repr__(self):
        return _fn_name(self.fn)


class _KnownPerJob(Exception):
    """A parameter that is a function of the wildcards was used while the Snakefile is loaded."""


class _PerJobValue:
    """The value of a parameter that is only known per job (a function of the wildcards): any use
    of it while the Snakefile is loaded raises _KnownPerJob."""
    def __init__(self, name):
        object.__setattr__(self, '_name', name)

    def _raise(self, *args, **kwargs):
        raise _KnownPerJob(object.__getattribute__(self, '_name'))

    __bool__ = __eq__ = __ne__ = __hash__ = __str__ = __iter__ = __len__ = __getitem__ = __contains__ = _raise
    __lt__ = __le__ = __gt__ = __ge__ = __int__ = __float__ = __index__ = __format__ = _raise

    def __getattr__(self, name):
        self._raise()

    def __repr__(self):
        return f"<{object.__getattribute__(self, '_name')}, per job>"


class SnakeRule:
    """A step of the pipeline. It runs once for every combination of wildcard values: a job.

    `result_template` gives the wildcards, and where each job writes its results, relative to the
    results folder: `'sub-{subject}/ses-{session}'` is a folder per job; a template that ends with
    `*`, such as `'sub-{subject}/{hemi}_*'`, is a prefix for the job's file names. The rule name is
    added as the last part, unless the template has `{rule}`. The log file name is the same
    template with `/` replaced by `_`, in the logs folder, unless `log_template` says otherwise.

    Describe the step further with three nested models, each optional:

    - `InputModel`: the inputs and their types. They are connected with `set_input()`.
    - `OutputModel`: the outputs and their default file names, relative to the job's result folder,
      e.g. `mask: Path = Field('mask.nii.gz')`.
    - `ParamModel`: the parameters, with their defaults.

    A model declared without base class becomes a `Fixed` model. Then implement `run()`.

    Example:
        ```python
        class Denoise(SnakeRule):
            result_template = 'sub-{subject}'

            class InputModel:
                dwi: Path
            class OutputModel:
                denoised: Path = Field('dwi_denoised.mif')
            class ParamModel:
                extent: int = 5

            def run(self, job, input, output, params, wildcards):
                job.run(['dwidenoise', '-extent', str(params.extent), input.dwi, output.denoised])
        ```

    Attributes:
        result_template: Where each job writes, relative to the results folder; its wildcards
            are the wildcards of the rule. Default: `''`, a rule without wildcards.
        log_template: Name of each job's log file, relative to the logs folder, with the same
            wildcards. Default: `result_template` with `/` replaced by `_`.
        name: Name of the rule, set by `build()` to the variable name in the Snakefile.
        description: Shown in the generated pipeline documentation; by default the class docstring.
        threads_budget: At most how many threads a job of this rule uses (default 1): a number, or
            an expression of the cores that Snakemake was given (`-c`), such as `'cores'` (or
            `'all'`), `'cores/2'` or `'cores-2'`. A job gets at most `-c` threads; the number it got is
            `job.threads`, to pass on to the tool. Snakemake runs jobs side by side as long as
            their threads fit in `-c`.
        conda_env: Conda environment in which job.run() and job.shell() start commands (with Snakemake's `--use-conda`).
        tmpdir_autodelete: If False, `job.tmpdir()` is kept when the job ends, and its location
            is written to the log. Can be set per instance: `myrule.tmpdir_autodelete = False`.
        code_version: A positive whole number, or None (the default). A change of the code does
            not rerun any job; to rerun the jobs of a class after a change that matters, raise its
            `code_version`. It is shown in the first line of the log, `tckgen(Tckgen v2)`, and a
            job whose log has another version runs again, as for a change of its parameters.
            A subclass has the version of its parent, unless it sets its own.
    """
    name = "[no name]" # name of this rule, may vary per instance
    description = "[no description]" # description of what this rule does

    class InputModel(Fixed): # describes expected inputs
        pass

    class OutputModel(Fixed): # describes outputs + default file names
        pass

    class ParamModel(Fixed): # describes parameters + defaults
        pass


    result_template = ''  # e.g. 'sub-{subject}/ses-{session}' (folders) or 'sub-{subject}/{hemi}_*' (prefix)
    log_template = None   # default: result_template with '/' replaced by '_'
    threads_budget = 1  # a number, or e.g. 'cores' (or 'all'), 'cores/2', 'cores-2'
    conda_env = None
    tmpdir_autodelete = True  # False: keep the job's temporary folder (job.tmpdir()), e.g. for debugging
    code_version = None  # raise it to rerun the jobs of this class after a change of its code
    default_target = False
    is_checkpoint = False


    def __init_subclass__(cls, **kwargs):
        # A model declared without base class, e.g. `class InputModel:`, becomes a Fixed model.
        super().__init_subclass__(**kwargs)
        if 'WildcardModel' in cls.__dict__:
            hint = _template_from_wildcard_model(cls.__dict__['WildcardModel'])
            raise TypeError(f"{cls.__name__}: WildcardModel is no longer supported. Use instead:\n"
                            f"    result_template = {hint!r}\n"
                            f"which gives the same names for log files and result folders as before.")
        if 'threads' in cls.__dict__:
            raise TypeError(f"{cls.__name__}: 'threads' is now called 'threads_budget' (at most this many "
                            f"threads per job); the number a job got is job.threads. Use instead:\n"
                            f"    threads_budget = {cls.__dict__['threads']!r}")
        _threads_for(cls.threads_budget, 8, cls.__name__)  # checks the expression
        _check_template(cls.__name__, 'result_template', cls.result_template)
        _check_model_names(cls)
        if cls.log_template is not None:
            _check_template(cls.__name__, 'log_template', cls.log_template)
            if set(_template_wildcards(cls.log_template)) != set(_template_wildcards(cls.result_template)):
                raise TypeError(f"{cls.__name__}: log_template {cls.log_template!r} must have the same "
                                f"wildcards as result_template {cls.result_template!r}")
        for name in ('InputModel', 'OutputModel', 'ParamModel'):
            model = cls.__dict__.get(name)
            if model is None or (isinstance(model, type) and issubclass(model, BaseModel)):
                continue
            if not isinstance(model, type) or model.__bases__ != (object,):
                raise TypeError(f"{cls.__name__}.{name} must be a class without base class, or derive "
                                f"from Fixed or Extensible")
            attrs = {k: v for k, v in vars(model).items() if k not in ('__dict__', '__weakref__')}
            setattr(cls, name, type(name, (Fixed,), attrs))
        for key, field in cls.OutputModel.model_fields.items():
            if _is_list_of_paths(field.annotation):
                raise TypeError(f"{cls.__name__}.OutputModel.{key}: an output cannot be a list of files "
                                f"({_short_type_name(field.annotation)}); declare several files as "
                                f"JobLoop[Path] with a file name pattern, e.g. Field('{key}_{{param}}.tck'), "
                                f"and record each with output.{key}(param=...) or output.{key}.add(path, param=...)")
            if _loop_output_annotation(field.annotation)[0] is not None:
                if not isinstance(field.default, str) or not _loop_output_keys(cls, field):
                    raise TypeError(f"{cls.__name__}.OutputModel.{key}: an output with several files needs a "
                                    f"file name pattern with at least one key that is not a wildcard of the "
                                    f"rule, e.g. Field('{key}_{{param}}.tck')")


    @classmethod
    def _wildcard_names(cls):
        names = _template_wildcards(cls.result_template)
        if _builder is not None and _builder.preset_mode and not getattr(cls, '_no_presets', False):
            if PRESETS in names:
                raise ValueError(f"{cls.__name__}: '{PRESETS}' is the wildcard of the presets; it cannot be "
                                 f"in a result_template")
            names = names + [PRESETS]
        return names


    def _own_wildcards(self, wildcards):
        """This rule's wildcards out of a larger set, e.g. those of a downstream job. A variant with
        a base becomes its base where the job is the same as the base's (see configure(variants=...))."""
        wildcards = _as_dict(wildcards)
        own = {k: wildcards[k] for k in self._wildcard_names() if k in wildcards}
        builder = _builder
        if builder is not None and builder.preset_mode and own.get(PRESETS, BASE_VARIANT) != BASE_VARIANT:
            own = builder._preset_job(self, own)
        return own


    def __init__(self, params=None, **kwargs):
        """Create a rule; its parameters are given as keyword arguments, e.g. `N4(modality='T1w')`.

        Alternatively, they can be given as a dict: `N4(params=dict(modality='T1w'))`. The two forms
        cannot be mixed. Parameter names and values are checked against `ParamModel` here, so that
        a mistake is reported at this line of the Snakefile. Parameters not given here get their
        value from the config (see `configure()`), or the default in `ParamModel`.
        """
        if kwargs and params is not None:
            raise TypeError(f"{type(self).__name__}: give parameters either as keyword arguments "
                            f"or as params=dict(...), not both")
        if params is not None and not isinstance(params, dict):
            raise TypeError(f"{type(self).__name__}: params must be a dict, got {type(params).__name__}")
        self.params = dict(kwargs) if kwargs else dict(params or {})
        self._check_params()
        self.inputs = {}


    def _check_params(self):
        from pydantic import ValidationError
        fields = self.ParamModel.model_fields
        extra = self.ParamModel.model_config.get('extra', 'ignore')
        unknown = set(self.params) - set(fields)
        if unknown and extra == 'forbid':
            raise TypeError(f"{type(self).__name__}: unknown parameter(s) {sorted(unknown)}; "
                            f"{type(self).__name__}.ParamModel has {sorted(fields) or 'no parameters'}")
        for key, value in self.params.items():
            if key in fields and not callable(value):
                try:
                    TypeAdapter(fields[key].annotation).validate_python(value)
                except ValidationError as e:
                    raise ValueError(f"{type(self).__name__}: invalid value for parameter {key!r}.\n{e}") from None


    def reuse_from(self, folder, logs='logs', instance=None):
        """Take the results of this rule's jobs from another pipeline where it has them, strictly
        read-only, and run only the other jobs here, e.g.

            qsiprep = Qsiprep().reuse_from('/pipelines/preprocessing')

        `folder` is the other pipeline's working directory, `logs` its log folder (relative to
        `folder`, or absolute). Its jobs of the same class are found from their log files, and a
        job of this rule takes the results of a job there with the same wildcards, if that job
        completed (a `.log` file) with the same parameters. With presets, the presets' names do not
        count, here or there: a job there with the same data wildcards and parameters is reused. Otherwise the job runs here, as usual,
        with a line in the console that says why. `instance` is the rule's name in the other
        pipeline, needed only if it has several rules of this class.

        Nothing in the other pipeline is changed. Keeping its results up to date is up to that
        pipeline; when a job there runs again, the jobs here that use it run again too.
        """
        self._reuse = _Reuse(self, folder, logs, instance)
        return self


    def _reused(self, wildcards):
        """The log file of the other pipeline's job whose results this job takes (see reuse_from()),
        or None if the job runs here."""
        reuse = getattr(self, '_reuse', None)
        return reuse.log_for(wildcards) if reuse is not None else None


    def _source_log(self, wildcards):
        """The log of the job that gives the results for `wildcards`: here, or in another pipeline."""
        wildcards = self._own_wildcards(wildcards)
        return self._reused(wildcards) or self.log_path(wildcards)


    def _source_result(self, wildcards):
        """The JobResult of a finished job, here or in another pipeline."""
        wildcards = self._own_wildcards(wildcards)
        reused = self._reused(wildcards)
        if reused:
            return JobResult(reused, base=self._reuse.folder)
        return JobResult(self.log_path(wildcards))


    def _input_stamp(self, wildcards):
        """The file Snakemake waits for, for a job's results: its stamp, or for a job of another
        pipeline that is reused, its log there (so that its jobs here rerun when it changes)."""
        wildcards = self._own_wildcards(wildcards)
        return self._reused(wildcards) or self._stamp_path(wildcards)


    def _job_params_json(self, wildcards):
        """The final parameters of a job, as they are logged, computed while the Snakefile is loaded."""
        raw = {k: (v(_Wildcards(wildcards)) if callable(v) else v) for k, v in self._snake_params.items()}
        return params_to_json(self.ParamModel(**raw).model_dump(mode='json'))


    def set_input(self, _function=None, /, **inputs):
        """Connect the inputs of this rule, one keyword per field of `InputModel`. Returns the rule
        itself, so that it can directly follow the constructor.

        A value can be:

        - an output of another rule: `other.get_output('mask')`, or a rule itself for its whole
          `JobResult`;
        - the outputs of a loop over another rule: `other.foreach(...).get_output('mask')`, a list;
        - a file name, which may contain this rule's wildcards: `'data/sub-{subject}/T1w.nii.gz'`;
        - a function of this rule's parameters, `lambda params: ...`, that returns one of the above,
          or None for no input: the connection is chosen per job, e.g. by a parameter that presets
          change: `t1w=lambda params: legacy.get_output('t1w') if params.route == 'legacy' else qsiprep.get_output('t1w')`;
        - an input function `f(wildcards)` that returns file names, or a connection as above.

        Instead of keywords, or together with them, a single function of the parameters can give
        several inputs at once, as a dict: `set_input(space_inputs)`, where
        `space_inputs(params)` returns e.g. `dict(t1w=..., seg=...)`. An input that the dict
        leaves out is not connected (it gets its default); an input in both the dict and the
        keywords is an error.

        Types are checked here, so a mismatch is reported when the Snakefile is loaded. A function
        that takes only `params` is evaluated when the Snakefile is loaded, once per variant (see
        presets in `configure()`), and what it returns is checked there; it must depend on nothing
        else. A function that takes `wildcards` (alone, or with `params`) is evaluated per job, and
        what it returns is only checked when the job runs.

        Example:
            ```python
            denoise = Denoise().set_input(dwi='data/sub-{subject}/dwi.mif')
            fit = FitTensor().set_input(dwi=denoise.get_output('denoised'))
            ```
        """
        cls = type(self).__name__
        if _function is None:
            _validate_keys(self.InputModel, inputs, f'{cls}.set_input()', 'inputs')
        else:
            if not callable(_function) or isinstance(_function, (SnakeRule, LoopPromise, OutputPromise)):
                raise TypeError(f"{cls}.set_input({_function!r}): a positional argument is a function that "
                                f"returns a dict of inputs, e.g. set_input(lambda params: dict(...)); "
                                f"connect a single input by its name: set_input(name=...)")
            _check_function_args(_function, f"{cls}.set_input({_fn_name(_function)})")
            shared, given = {}, set(inputs)
            for key in self.InputModel.model_fields:
                if key not in given:
                    inputs[key] = _ParamInput(_function, key, shared=shared, given=given)
            _validate_keys(self.InputModel, inputs, f'{cls}.set_input()', 'inputs')

        # type-check the inputs in sofar possible at build time
        model_fields = self.InputModel.model_fields
        for key, field in model_fields.items():
            if key not in inputs:
                continue

            expected_type = field.annotation
            value = inputs[key]

            if isinstance(value, (SnakeRule, LoopPromise)):
                value = value.get_output()
                inputs[key] = value

            if isinstance(value, _ParamInput):
                pass  # a dict of inputs from one function: checked in build()
            elif isinstance(value, OutputPromise):
                inputs[key] = self._connect_promise(key, value, expected_type)
            elif _is_snakemake_helper(value):
                raise TypeError(
                    f"{cls}.{key}: this is Snakemake's {_is_snakemake_helper(value)}(), whose choice "
                    f"is only known when the job runs. For a connection chosen by a parameter, checked "
                    f"when the Snakefile is loaded, give a function of this rule's parameters, e.g. "
                    f"{key}=lambda params: legacy.get_output('{key}') if params.route == 'legacy' else "
                    f"qsiprep.get_output('{key}')")
            elif _is_input_function(value):
                _check_function_args(value, f"{cls}.{key}")
                if _reads_params(value):
                    inputs[key] = _ParamInput(value, key)  # checked in build()
                # else: an input function of the wildcards, its result is only known at run time
            else:
                # concrete value passed directly — validate it for real, right now
                if isinstance(value, dict) and not _admits_dict(expected_type):
                    # pydantic would quietly turn it into a list of its keys
                    raise TypeError(
                        f"{cls}.set_input({key}=...): got a dict, but {cls}.{key} is "
                        f"{_short_type_name(expected_type)}. For files with keys, give "
                        f"JobLoop([path, ...], [dict(<key>=...), ...]) or JobLoop.from_pattern('.../{{<key>}}...'); "
                        f"for files without keys, a list")
                TypeAdapter(expected_type).validate_python(value)

        # promises that are not covered by model_fields (Extensible InputModel)
        for key, value in inputs.items():
            if isinstance(value, (SnakeRule, LoopPromise)):
                value = inputs[key] = value.get_output()
            if isinstance(value, OutputPromise) and key not in model_fields:
                inputs[key] = self._bind_loop(value)
            elif _is_input_function(value) and key not in model_fields:
                _check_function_args(value, f"{cls}.{key}")
                if _reads_params(value):
                    inputs[key] = _ParamInput(value, key)

        self.inputs = inputs
        return self


    def _bind_loop(self, promise):
        """A connection to a loop whose values are a function of the parameters, bound to this rule:
        the loop reads the parameters of this rule's job."""
        source = promise.rule_or_loop
        if isinstance(source, LoopPromise) and source._reads_params():
            return OutputPromise(source._bound(self), promise.key, promise.parser, promise.select)
        return promise


    def _job_params(self, wildcards):
        """The parameters of the job with these wildcards, as run() gets them."""
        wc = _Wildcards(_as_dict(wildcards))
        raw = {k: (v(wc) if callable(v) else v) for k, v in self._snake_params.items()}
        return self.ParamModel(**raw)


    def _variant_params(self, variant):
        """The parameters of this rule's jobs in a variant (None without presets), as far as they
        are known when the Snakefile is loaded: a parameter given as a function of other wildcards
        is known per job only, and any use of it raises _KnownPerJob."""
        wc = _Wildcards({} if variant is None else {PRESETS: variant})
        known, per_job = {}, []
        for k, v in self._snake_params.items():
            if callable(v):
                try:
                    known[k] = v(wc)
                except Exception:
                    per_job.append(k)
            else:
                known[k] = v
        if not per_job:
            return self.ParamModel(**known)
        try:
            params = self.ParamModel(**known)
        except Exception:
            params = self.ParamModel.model_construct(**known)
        return params.model_copy(update={k: _PerJobValue(k) for k in per_job})


    def _param_input_value(self, pi, wildcards, params=None):
        """What a function of the parameters gives as the input of the job with these wildcards: a
        connection, file names, None, or _ABSENT for an input that a dict of inputs leaves out.
        `params` are the job's parameters, if they are at hand."""
        wildcards = _Wildcards(_as_dict(wildcards))
        get_params = (lambda: params) if params is not None else (lambda: self._job_params(wildcards))
        where = f"{type(self).__name__}.{pi.key}: {_fn_name(pi.fn)}"
        if pi.shared is not None:
            memo = tuple(sorted((k, str(v)) for k, v in wildcards.items()))
            if pi.shared.get('memo') != memo:
                result = _call_with(pi.fn, wildcards, get_params)
                self._check_input_dict(pi, result, f"{type(self).__name__}.set_input({_fn_name(pi.fn)})")
                pi.shared.update(memo=memo, result=result)
            value = pi.shared['result'].get(pi.key, _ABSENT)
        else:
            value = _call_with(pi.fn, wildcards, get_params)
        return self._param_input_connect(pi.key, value, where)


    def _check_input_dict(self, pi, result, where):
        if not isinstance(result, dict):
            raise TypeError(f"{where} must return a dict of inputs, got {result!r}")
        fields = self.InputModel.model_fields
        unknown = [k for k in result if k not in fields]
        if unknown:
            raise TypeError(f"{where} returns input(s) {', '.join(unknown)}, which {type(self).__name__} does "
                            f"not have; its inputs are: {', '.join(fields) or 'none'}")
        twice = [k for k in result if k in pi.given]
        if twice:
            raise TypeError(f"{where} returns {', '.join(twice)}, which set_input() also gets as a keyword; "
                            f"give each input once")


    def _param_input_connect(self, key, value, where):
        """A value that a function of the parameters returned for an input, checked and connected."""
        field = self.InputModel.model_fields.get(key)
        expected = field.annotation if field is not None else Any
        cls = type(self).__name__
        if value is _ABSENT:
            if field is not None and field.is_required():
                raise TypeError(f"{where} gives no input {key!r}, which {cls} needs; give it, or annotate "
                                f"{cls}.{key} with a default, e.g. `{key}: {_short_type_name(expected)} | None = None`")
            return _ABSENT
        if isinstance(value, (SnakeRule, LoopPromise)):
            value = value.get_output()
        if value is None:
            if not is_assignable(type(None), expected):
                raise TypeError(f"{where} gives None, but {cls}.{key} does not admit None; annotate it as "
                                f"optional, e.g. `{key}: {_short_type_name(expected)} | None = None`")
            return None
        if isinstance(value, OutputPromise):
            return self._connect_promise(key, value, expected)
        if callable(value) or isinstance(value, dict):
            raise TypeError(f"{where} must give a connection, file name(s) or None for {cls}.{key}, got {value!r}")
        try:
            TypeAdapter(expected).validate_python(value)
        except Exception as e:
            raise TypeError(f"{where} gives {value!r}, which does not fit {cls}.{key} "
                            f"({_short_type_name(expected)}):\n{e}") from None
        return value


    def _check_param_functions(self):
        """Evaluate the functions of the parameters among this rule's inputs once per variant (see
        presets in `configure()`), and check what they return; also the functions of the
        parameters in its loops. What they give per variant is kept, for the diagram."""
        builder = _builder
        variants = list(builder.variant_values) if builder is not None and builder.preset_mode else [None]
        notes = []
        for key, val in self.inputs.items():
            if isinstance(val, _ParamInput):
                if not val.only_params:
                    continue  # a function of the wildcards too: checked per job, when it runs
                val.per_variant = {}
                for variant in variants:
                    in_variant = _in_variant(variant)
                    try:
                        params = self._variant_params(variant)
                        if val.shared is not None:
                            memo = ('variant', variant)
                            if val.shared.get('memo') != memo:
                                result = _evaluate(val.fn, params, f"{type(self).__name__}.set_input("
                                                   f"{_fn_name(val.fn)}){in_variant}")
                                self._check_input_dict(val, result, f"{type(self).__name__}.set_input("
                                                       f"{_fn_name(val.fn)}){in_variant}")
                                val.shared.update(memo=memo, result=result)
                            value = val.shared['result'].get(key, _ABSENT)
                        where = f"{type(self).__name__}.{key}: {_fn_name(val.fn)}{in_variant}"
                        if val.shared is None:
                            value = _evaluate(val.fn, params, where)
                        value = self._param_input_connect(key, value, where)
                    except _KnownPerJob as e:
                        notes.append(f"{type(self).__name__}.{key}: {_fn_name(val.fn)} reads parameter {e}, "
                                     f"which is a function of the wildcards; checked per job, when it runs")
                        val.per_variant = None
                        break
                    val.per_variant[variant] = value
                    if isinstance(value, OutputPromise):
                        self._check_loop_functions(key, value, variant, params)
                if val.shared is not None:
                    val.shared.clear()
            elif isinstance(val, OutputPromise):
                for variant in variants:
                    try:
                        self._check_loop_functions(key, val, variant, self._variant_params(variant))
                    except _KnownPerJob:
                        break
        if notes and getattr(builder, 'is_main_process', True):
            for note in dict.fromkeys(notes):
                print(note, file=sys.stderr)


    def _check_loop_functions(self, key, promise, variant, params):
        """A loop level given by a function of the parameters must give a list of wildcard values
        (or of dicts) in every variant."""
        loop = promise.rule_or_loop
        if not isinstance(loop, LoopPromise):
            return
        for level in loop.levels:
            fn = level[-1]
            if not (callable(fn) and _only_params(fn)):
                continue
            fn = getattr(fn, '_wrapped', fn)
            where = f"{type(self).__name__}.{key}: the loop over {type(loop.rule).__name__}{_in_variant(variant)}"
            if level[0] == 'values':
                where = where.replace(' the loop over ', f" the loop over {level[1]} of ")
            values = _evaluate(fn, params, where)
            if level[0] == 'values':
                if isinstance(values, (str, bytes)) or not isinstance(values, (list, tuple)):
                    raise TypeError(f"{where}: {_fn_name(fn)} must return a list of values, got {values!r}")
                bad = [v for v in values if not str(v) or '/' in str(v)]
                if bad:
                    raise ValueError(f"{where}: {bad[0]!r} is not a valid wildcard value")
            elif not isinstance(values, (list, tuple)) or not all(isinstance(d, dict) for d in values):
                raise TypeError(f"{where}: {_fn_name(fn)} must return a list of dicts, got {values!r}")


    def _connect_promise(self, key, value, expected_type):
        """A connection to another rule's output, as seen by this rule, checked: wildcards, keys,
        and the type of the output against that of the input."""
        value = self._bind_loop(value._for_receiver(self._wildcard_names()))
        self._check_wildcards_provided(key, value)
        unknown = value.key_wildcards - set(self._wildcard_names())
        if unknown:
            raise TypeError(f"{type(self).__name__}.{key}: get_output({value.key!r}) uses "
                            f"{', '.join('{' + w + '}' for w in sorted(unknown))}, which is not a "
                            f"wildcard of {type(self).__name__}")
        actual_type = value.annotation # validates rule.get_output() and foreach().get_output()
        if not is_assignable(actual_type, expected_type):
            source = type(value._rule()).__name__ + ('.foreach(...)' if isinstance(value.rule_or_loop, LoopPromise) and not value.rule_or_loop.scalar else '')
            raise TypeError(
                f"Type mismatch: {source}.{value.key} produces {_short_type_name(actual_type)}, "
                f"but {type(self).__name__}.{key} expects {_short_type_name(expected_type)}"
            )
        return value


    def _check_wildcards_provided(self, key, promise):
        """Every wildcard of the source rule must come from the loop or from this rule."""
        source = promise.rule_or_loop
        rule = source.rule if isinstance(source, LoopPromise) else source
        given = source._known_wildcards() if isinstance(source, LoopPromise) else set()
        if given is None:
            return  # set by a function, only known when it runs
        missing = set(rule._wildcard_names()) - given - set(self._wildcard_names())
        if missing:
            names = ', '.join('{' + w + '}' for w in sorted(missing))
            receiver = type(self).__name__
            dims = '(' + ','.join('{' + w + '}' for w in sorted(missing)) + ')'
            template = self.result_template.rstrip('/')
            if '{rule}' in template:
                suggestion = template.replace('{rule}', '{rule}' + dims, 1)
            elif template and not template.endswith('*') and '{' not in template.split('/')[-1]:
                suggestion = template + dims        # ends with a name of its own, e.g. 'sub-{subject}/tckgen'
            else:
                suggestion = (template + '/' if template else '') + '{rule}' + dims
            raise TypeError(f"{receiver}.{key}: {type(rule).__name__} has wildcard(s) {names}, which neither the "
                            f"connection nor {receiver} provides. If the results of {receiver} depend on it, add it "
                            f"to {receiver}'s result_template, e.g. {suggestion!r}; to combine the jobs of "
                            f"{type(rule).__name__}, use .foreach(...) or .where(...) on it")


    def get_output(self, key=None, parser=None):
        """A connection to an output of this rule, to pass to `set_input()` of another rule.

        Args:
            key: Name of a field of `OutputModel`. It can also be a pattern like `'DRT_{hemi}'`,
                which picks the output per job, using the wildcards of the receiving rule. Without
                key, the receiving rule gets the whole `JobResult`. For an output with several
                files (`JobLoop[Path]`), its keys are filled in by the wildcards of the receiving
                rule that have their names, like wildcards: with all keys, it gets a single file.
            parser: Function that converts the output before it is passed on, e.g. reads a
                number from the file. Its type hints are used for type checking. If it has a
                second argument, it gets the wildcards.
        """
        if key is not None:
            _validate_key(self.OutputModel, key, type(self).__name__)

        # return specific output
        return OutputPromise(self, key, parser)


    def foreach_variant(self):
        """A loop over all variants of the config, for a rule that compares them, e.g.
        `Table().set_input(fods=fod.foreach(subject=SUBJECTS).foreach_variant())`. In a key, `presets`
        is the presets of the variant joined with '+', or '_' for the base variant. The comparing
        rule's own job is the same for all variants: the loop chooses its variants itself."""
        builder = _get_builder()
        if not builder.preset_mode:
            raise ValueError("foreach_variant(): the config has no presets; see configure(presets=..., variants=...)")
        return self.foreach(**{PRESETS: list(builder.variant_values)})


    def foreach(self, *args, partial=False, **kwargs):
        """A loop over jobs of this rule, to connect all their outputs at once. Each call adds one
        loop level, in one of these forms:

        - `rule.foreach(subject=['01', '02'])`: one wildcard, a list of values;
        - `rule.foreach(subject=function)`: `function(wildcards)` returns that list;
        - `rule.foreach(tract=lambda params: params.tracts)`: a function of the parameters of the
          receiving job returns that list, so that presets can change it (see `set_input()`);
        - `rule.foreach([dict(subject='01', session='a'), ...])`: explicit combinations;
        - `rule.foreach(function)`: `function(wildcards)`, or `function(params)`, returns such a list
          of dicts, e.g. read from a file;
        - `rule.foreach(subject=find.get_output('subjects'))` or `rule.foreach(find.get_output('sessions'))`:
          the values, or the dicts, that a checkpoint produced as an output.

        With `partial=True`, the dicts may hold more than this rule's wildcards, e.g. rows of a
        sample sheet: each dict is reduced to this rule's wildcards, and duplicates are left
        out. Without it, keys that are not wildcards of the rule are an error.

        Chained calls are nested loops, outer first: `rule.foreach(subject=[...]).foreach(session=[...])`
        gives all combinations. A function gets the wildcards of the receiving job and of the outer
        levels, so that each subject can have its own sessions. Wildcards of the receiving job that
        the loop does not set are passed on. Use `.get_output()` on the loop; the receiving rule gets
        a `JobLoop`, a list that knows the wildcards of each item.

        Example:
            ```python
            group = GroupStats().set_input(fa=fit.foreach(subject=subjects).get_output('fa'))
            ```
        """
        return LoopPromise(self).foreach(*args, partial=partial, **kwargs)


    def where(self, **wildcards):
        """Fix wildcards of this rule to single values, e.g. `rule.where(subject='template')`: the
        connection is to that one job (or, followed by `foreach`, to a loop within it).

        Example:
            ```python
            register = Register().set_input(atlas=atlas.where(subject='template').get_output('image'))
            test_run = target(tckgen.where(subject='01').foreach(hemi=['L', 'R']))
            ```
        """
        return LoopPromise(self).where(**wildcards)


    def run(self, job, input, output, params, wildcards):
        """Do the work of one job; implement this in a subclass.

        Everything that goes wrong in here is reported in the job's log file, which then gets the
        extension `.error`; Snakemake itself continues with the other jobs.

        Args:
            job (JobMonitor): Runs commands with their output in the log (`job.run`, `job.shell`),
                writes to the log (`job.log`), and gives a temporary folder (`job.tmpdir()`).
                `job.threads` is the number of threads this job got (see `threads_budget`).
            input: The inputs, as an instance of `InputModel`.
            output (JobResult): `output.name` is the full path of output file `name`, in the
                job's result folder; `output(name=value)` declares an output value (several at
                once: `output(mean=m, n=n)`).
            params: The parameters, as an instance of `ParamModel`.
            wildcards: The wildcards of this job, e.g. `wildcards.subject`.
        """
        raise NotImplementedError


    def log_path(self, wildcards=None):
        """The `.log` name of the log file of a job, or its pattern if no wildcards are given (with
        `[(presets)]` where the presets a job carries go, if the config has presets)."""
        fmt = self._log_template()
        return _shown(fmt) if wildcards is None else partial_formatter.format(fmt, **_with_suffix(wildcards))


    def result_path(self, wildcards=None):
        """The result folder of a job, or its pattern if no wildcards are given (see log_path)."""
        fmt = self._result_template()
        return _shown(fmt) if wildcards is None else fmt.format(**_with_suffix(wildcards))


    @classmethod
    def describe(cls):
        """Print the wildcards, inputs, outputs and parameters of this rule."""
        print(f"{cls.__name__}: {cls.description}")
        print(f"{cls.__name__} wildcards: {', '.join(cls._wildcard_names()) or '(none)'} "
              f"(result_template {cls.result_template!r})")
        for title, model in [('inputs', cls.InputModel),
                              ('outputs', cls.OutputModel), ('params', cls.ParamModel)]:
            print(f"{cls.__name__} {title}:")
            for key, field in model.model_fields.items():
                default = '' if field.default is PydanticUndefined else f" (default={field.default!r})"
                print(f"  {key}: {field.description}{default}")


    # ---- internals, called by PipelineBuilder and Snakemake ---- #

    def _configure(self,name,config_params):
        self.name = name
        _check_code_version(type(self))

        # check for unused params
        unused = set(config_params) - set(self.ParamModel.model_fields)
        if unused:
            raise ValueError(f"Rule {name} has unused parameters: {unused}")

        # merge parameters (constructor params have priority over config params)
        params = {**config_params, **self.params}
        _validate_keys(self.ParamModel, params, f'Rule {name} ({type(self).__name__})', 'parameters')
        self.params = params
        self._validate_param_values()

        # Complete parameter set including defaults. Snakemake stores it with the job's
        # log file and reruns the job when it changes (its `params` rerun trigger).
        self._snake_params = {
            key: field.get_default(call_default_factory=True)
            for key, field in self.ParamModel.model_fields.items()
            if not field.is_required()
        }
        self._snake_params.update(params)
        if _builder is not None and _builder.preset_mode:
            self._apply_presets()


    def _apply_presets(self):
        """Parameters that presets set for this rule, by its name or its class: they become
        functions of the presets a job carries. A preset has priority over the constructor, the
        config's params and the default: otherwise a preset could change nothing without a word."""
        cls, fields = type(self).__name__, self.ParamModel.model_fields
        tables = {}  # parameter -> {variant: value}
        for preset, settings in _builder.presets.items():
            # within a preset: the rule's name over its class, its class over its parent classes
            for target in _param_classes(self) + [self.name]:
                for key, v in settings.get(target, {}).items():
                    if key not in fields:
                        raise ValueError(f"presets.{preset} sets {target}.{key}, but {cls} has no such "
                                         f"parameter; its parameters are: {', '.join(fields) or 'none'}")
                    try:
                        TypeAdapter(fields[key].annotation).validate_python(v)
                    except Exception as e:
                        raise ValueError(f"presets.{preset}: {target}.{key}={v!r} is not valid: {e}") from None
                    tables.setdefault(key, {})[preset] = v
        self._preset_changes = {v for table in tables.values() for v in table}
        for key, table in tables.items():
            base = self._snake_params.get(key)

            def by_preset(wildcards, table=table, base=base):
                value = getattr(wildcards, PRESETS) if hasattr(wildcards, PRESETS) else wildcards[PRESETS]
                values = [table[v] for v in str(value).split(JOIN) if v in table]
                if values:
                    return values[-1]
                return base(wildcards) if callable(base) else base
            by_preset.__name__ = 'presets'
            self._snake_params[key] = by_preset
            self.params[key] = by_preset



    def _validate_param_values(self):
        """Check parameter values when the Snakefile is loaded, so that mistakes are reported in the
        console instead of in every job's log. Parameters given as functions (evaluated by Snakemake
        per job) can only be checked when the job runs."""
        from pydantic import ValidationError
        fields = self.ParamModel.model_fields
        if not any(callable(v) for v in self.params.values()):
            try:
                self.ParamModel(**self.params)
            except ValidationError as e:
                raise ValueError(f"Rule {self.name} ({type(self).__name__}): invalid parameters.\n{e}") from None
            return
        for key, value in self.params.items():
            if key in fields and not callable(value):
                try:
                    TypeAdapter(fields[key].annotation).validate_python(value)
                except ValidationError as e:
                    raise ValueError(f"Rule {self.name} ({type(self).__name__}): invalid parameter {key!r}.\n{e}") from None


    # Snakemake will ensure that _run_job is called after all input log files have been created.
    # Everything that can go wrong here ends up in the .log and .error files, not in Snakemake.
    def _run_job(self, rule_context):
        wildcards = rule_context['wildcards']
        # params passed as functions are resolved in rule_context; without the code version
        raw_params = {k: v for k, v in rule_context['params'].items() if k != CODE_VERSION_KEY}
        stamp = rule_context['output'][0]  # what Snakemake tracks
        log_path = self.log_path(_as_dict(wildcards))

        setup_error = None
        try:
            params = self.ParamModel(**raw_params)
            params_dict = params.model_dump(mode='json')
        except Exception as e:
            # parameter discrepancies are reported inside the JobMonitor context below
            params, params_dict, setup_error = None, dict(raw_params.items()), e

        try:
            descr = _job_description(self, wildcards)
            result_path = self.result_path(wildcards)
            output_patterns = {
                key: partial_formatter.format(field.default, params=raw_params, **wildcards)
                for key, field in self.OutputModel.model_fields.items()
                if isinstance(field.default, str) and _path_annotation(field.annotation)[0]
            }
        except Exception as e:
            descr, result_path, output_patterns = self.name, None, None
            setup_error = setup_error or e

        previous = previous_run(log_path)  # read before JobMonitor replaces the job's file

        file_outputs, value_outputs = _output_kinds(self.OutputModel)
        with JobMonitor(log_path, descr, result_path, output_patterns=output_patterns,
                        # an Extensible OutputModel allows undeclared outputs; otherwise a typo is an error
                        output_names=(None if self.OutputModel.model_config.get('extra') == 'allow'
                                      else list(self.OutputModel.model_fields)),
                        file_outputs=file_outputs, value_outputs=value_outputs,
                        shell_context=rule_context, linemaps=_get_builder().linemaps,
                        params=params_dict, wildcards=_as_dict(wildcards), stamp_file=stamp, tmpdir_autodelete=self.tmpdir_autodelete,
                        threads=rule_context.get('threads', 1)) as job:
            # the presets this job carries, as in the config: e.g. for a record of how a result was made
            carried = str(_as_dict(wildcards).get(PRESETS, BASE_VARIANT)) if _builder.preset_mode else BASE_VARIANT
            job.presets = {} if carried == BASE_VARIANT else {n: _builder.presets[n] for n in carried.split(JOIN)}
            if setup_error:
                raise setup_error
            for key, field in self.OutputModel.model_fields.items():
                if _loop_output_annotation(field.annotation)[0] is not None:
                    keys = _loop_output_keys(type(self), field)
                    pattern = partial_formatter.format(field.default, params=raw_params, **_as_dict(wildcards))
                    job.result._loop_outputs[key] = LoopOutput(job.result, key, pattern, keys)
            job_inputs = {key: _dynamic(val, wildcards) for key, val in self.inputs.items()}
            for key, val in list(job_inputs.items()):
                if isinstance(val, _ParamInput):
                    job_inputs[key] = self._param_input_value(val, wildcards, params)
                    if job_inputs[key] is _ABSENT:
                        del job_inputs[key]  # left out of a dict of inputs: the input's default
            missing = [f"  {key}: {f}" for key, val in job_inputs.items()
                       for f in _file_inputs(val, wildcards) if not op.exists(f)]
            if missing:
                raise JobError("these input files do not exist:\n" + '\n'.join(missing))
            if previous:
                self._remove_previous_outputs(job, previous, wildcards, job_inputs)
            if isinstance(self, TargetRule):
                self._write_pages(job)
            failed = self._check_failed_inputs(job, wildcards, job_inputs)
            resolved = self._resolved_inputs(wildcards, failed, job_inputs)
            try:
                job._log_inputs(_inputs_summary(resolved, job.result._prefix))
            except Exception as e:  # only for people to look at: never a reason to fail
                job.log(f"(the inputs could not be summarized: {e})")
            inputs = self._validated_inputs(resolved)
            self.run(job, inputs, job.result, params, wildcards)
            if not job.result._errors:
                self._check_outputs(job)


    def _check_outputs(self, job):
        """After run(): every path-typed field of OutputModel must exist, and be listed in the log.

        - a required output that exists but was not referenced in run() is added to the log;
        - a missing required output makes the job fail;
        - an optional output (annotated `Path | None`) that is missing is left out of the log,
          so that it resolves to None downstream.
        """
        from pydantic import ValidationError
        result = job.result
        missing, invalid = [], []
        for key, field in self.OutputModel.model_fields.items():
            loop_annotation, loop_optional = _loop_output_annotation(field.annotation)
            if loop_annotation is not None:
                self._check_loop_output(job, key, loop_optional, missing)
                continue
            is_path, optional = _path_annotation(field.annotation)
            if not is_path:
                # other outputs are declared with output(name=value), unless they have a default
                if key in result._named_outputs:
                    try:
                        TypeAdapter(field.annotation).validate_python(result._named_outputs[key])
                    except ValidationError as e:
                        invalid.append(f"  {key}: {e.errors()[0]['msg']} (got {result._named_outputs[key]!r})")
                elif field.is_required():
                    missing.append(f"  {key}: not declared (use output({key}=...) in run)")
                continue
            referenced = key in result._named_outputs  # run() used or declared this output
            value = result._named_outputs.get(key, result._output_patterns.get(key))
            if value is None or isinstance(value, (list, tuple)):
                continue  # no file name known, or a value that is not a single path
            path = result._resolve_value(value)
            if _is_prefix_annotation(field.annotation):
                # the prefix is not a file itself: files starting with it must exist
                found = [m for m in _prefix_matches(path) if referenced or _created_since(m, job.started)]
                if found:
                    result._named_outputs[key] = value
                    names = [op.relpath(m, op.dirname(path) or '.') for m in found]
                    shown = ', '.join(names[:10]) + (f', ... ({len(names)} in total)' if len(names) > 10 else '')
                    job.log(f"Output '{key}': {shown}")
                elif optional:
                    result._named_outputs.pop(key, None)
                else:
                    missing.append(f"  {key}: {path}* (no files with this prefix were created)")
                continue
            if op.exists(path) and (referenced or _created_since(path, job.started)):
                result._named_outputs[key] = value
            elif optional:
                if result._named_outputs.pop(key, None) is not None:
                    job.log(f"Optional output '{key}' was not created: {path}")
            elif op.exists(path):
                missing.append(f"  {key}: {path} (exists, but was not created by this run)")
            else:
                missing.append(f"  {key}: {path}")
        problems = []
        if missing:
            problems.append(f'these required outputs of {type(self).__name__} are missing:\n'
                            + '\n'.join(missing) +
                            '\n(a file output is optional if annotated `Path | None`; '
                            'another output is optional if it has a default value)')
        if invalid:
            problems.append(f'these outputs of {type(self).__name__} have a wrong type:\n' + '\n'.join(invalid))
        if problems:
            raise JobError('\n'.join(problems))


    def _check_loop_output(self, job, key, optional, missing):
        """An output with several files: the files recorded in run() must exist; if run() recorded
        none, the files that match the pattern and were made by this run are taken. They are listed,
        with their keys, in the log."""
        result = job.result
        loop_output = result._loop_outputs[key]
        if loop_output._files:
            files = loop_output._files
            absent = [name for _, name in files if not op.exists(result._resolve_value(name))]
            if absent:
                missing.append(f"  {key}: {', '.join(absent)} (recorded in run(), but not created)")
                return
        else:
            found = JobLoop.from_pattern(loop_output.pattern)
            files = []
            for wc, path in found.items():
                if _created_since(str(path), job.started):
                    keys = {k: str(wc[k]) for k in loop_output._keys}
                    files.append((keys, loop_output._pattern.format(**keys)))
        if files:
            result._named_outputs[key] = {'files': [{'keys': keys, 'file': name} for keys, name in files]}
            shown = ', '.join(name for _, name in files[:10]) + (f', ... ({len(files)} in total)' if len(files) > 10 else '')
            job.log(f"Output '{key}': {shown}")
        elif not optional:
            missing.append(f"  {key}: {loop_output.pattern} (no files with this pattern were created)")


    def _remove_previous_outputs(self, job, previous, wildcards, job_inputs):
        """Remove the outputs of the previous run of this job, as listed in its log, so that the
        new run starts clean. To protect files that this job did not make, a path is removed only if
        - the previous run used the same result folder, and the path is strictly inside it;
        - it was modified after the previous run started (a folder: everything in it);
        - it is not an input of this job, and does not contain an input or the log folder.
        Symbolic links are removed as links, never followed."""
        started, prefix, mapping = previous
        if prefix != job.result._prefix:
            return
        folder = op.realpath(prefix if prefix.endswith(op.sep) else op.dirname(prefix) or '.')
        since = started.timestamp()

        def full(value, empty_ok=False):
            if isinstance(value, (list, tuple)):
                value = op.join(*map(str, value))
            try:
                value = from_logged_path(value)
            except ValueError:
                return None  # a path in the old <pathvar> notation: not a file to remove
            if is_elsewhere(value):
                return None  # an existing file elsewhere (LoopOutput.add()): never removed
            return prefix + value if isinstance(value, str) and (value or empty_ok) else None
        paths = [full(v) for v in mapping.get('by_number', [])]
        for key, value in mapping.get('by_name', {}).items():
            field = self.OutputModel.model_fields.get(key)
            if field is not None and isinstance(value, dict) and _loop_output_annotation(field.annotation)[0] is not None:
                paths += [full(f.get('file')) for f in value.get('files', [])]
            elif field is not None and _is_prefix_annotation(field.annotation):
                # an empty prefix name stands for all files of the job
                paths += _prefix_matches(full(value, empty_ok=True)) if full(value, empty_ok=True) else []
            elif field is None or _path_annotation(field.annotation)[0]:
                paths.append(full(value))
        protected = [op.realpath(p) for p in self._input_files(wildcards, job_inputs)]
        protected += [op.realpath(op.dirname(job.log_file) or '.'), op.realpath(os.getcwd())]

        removed, kept = [], []
        for path in paths:
            if path is None:
                continue
            # the real location of the path itself (a symbolic link is not followed)
            real = op.normpath(op.join(op.realpath(op.dirname(path) or '.'), op.basename(path.rstrip(op.sep))))
            try:
                if not op.lexists(real) or real == folder or op.commonpath([folder, real]) != folder:
                    continue
                if any(op.commonpath([real, p]) == real for p in protected):
                    kept.append(real)
                elif op.isdir(real) and not op.islink(real):
                    if _created_since(real, since, recursive=True):
                        shutil.rmtree(real)
                        removed.append(real + op.sep)
                    else:
                        kept.append(real + op.sep)
                elif _created_since(real, since):
                    os.unlink(real)
                    removed.append(real)
                else:
                    kept.append(real)
            except ValueError:
                continue  # paths on different drives

        # short names: relative to the result folder
        rel = lambda p: op.relpath(p, folder) + (op.sep if p.endswith(op.sep) else '')
        if removed:
            job.log(f"Removed outputs of the previous run: {', '.join(rel(p) for p in removed)}")
        if kept:
            job.log(f"Kept outputs of the previous run that it may not have created: {', '.join(rel(p) for p in kept)}")


    def _input_files(self, wildcards, job_inputs):
        """Paths that inputs of this job may refer to, for protection against removal. Best effort:
        file names given directly, and all outputs listed in the logs of upstream jobs."""
        paths = []
        def add(v):
            if isinstance(v, (str, os.PathLike)):
                paths.append(str(v))
            elif isinstance(v, (list, tuple)):
                for x in v:
                    add(x)
        for key, val in job_inputs.items():
            try:
                if isinstance(val, str):
                    add(partial_formatter.format(val, **wildcards))
                elif isinstance(val, (list, tuple)):
                    add([partial_formatter.format(v, **wildcards) if isinstance(v, str) else v for v in val])
                elif isinstance(val, OutputPromise):
                    logs = val.rule_or_loop.log_path(wildcards)
                    for log in (logs if isinstance(logs, list) else [logs]):
                        result = JobResult(log)
                        named = [v for n, v in result._named_outputs.items() if n not in result._value_outputs]
                        for v in named + result._numbered_outputs:
                            if isinstance(v, (str, list, tuple)):
                                add(result._resolve_value(v))
                            elif isinstance(v, dict):  # an output with several files
                                add([result._resolve_value(f['file']) for f in v.get('files', [])])
                else:
                    add(val)
            except Exception as e:
                if _is_incomplete_checkpoint(e):
                    raise
        return paths


    def _check_failed_inputs(self, job, wildcards, job_inputs):
        """Find upstream jobs that failed. Fail this job, unless the InputModel type of each affected
        input admits JobError, e.g. `list[Path | JobError]`. Returns {log path: JobError}."""
        failed, blocking = {}, []
        fields = self.InputModel.model_fields
        for key, val in job_inputs.items():
            if not isinstance(val, OutputPromise):
                continue
            source = val.rule_or_loop  # a failed loop iterator raises below
            logs = source.log_path(wildcards) if isinstance(source, LoopPromise) else source._source_log(wildcards)
            logs = logs if isinstance(logs, list) else [logs]
            errors = [(log, JobError._from_log(log)) for log in logs]
            errors = [(log, err) for log, err in errors if err is not None]
            if not errors:
                continue
            if key in fields and _admits_job_error(fields[key].annotation):
                failed.update(errors)
                job.log(f"Input '{key}': {len(errors)} upstream job(s) failed, passed on as JobError.")
            else:
                blocking.extend((log, err, key) for log, err in errors)
        if blocking:
            raise UpstreamFailedError(format_upstream_failures(job.job_name, blocking))
        return failed


    def _resolve(self, wildcards, key, parser, failed={}, select=()):
        log = self._source_log(wildcards)
        if log in failed:
            return failed[log]  # parsers are not applied to a failed job's output
        val = self._read_output(self._source_result(wildcards), key, wildcards, select)
        return _apply_parser(parser, val, wildcards)


    def _read_output(self, result, key, wildcards, select=()):
        """Output `key` of a finished job: a full path for path-typed fields, the plain value for
        other fields (or the OutputModel default if the job did not declare it).

        A required file output that is not listed in the job's log (e.g. a log written by an older
        version of snakeplusplus) is found by its default file name; if that does not exist either,
        the job that wants it fails with a clear message. An optional one resolves to None.

        For an output with several files, `select` are the keys whose values come from `wildcards`
        (the receiving job's): the files with those values, or the one file if all keys are given."""
        if key is None:
            return result
        field = self.OutputModel.model_fields.get(key)
        if field is None:
            return _output_value(result, key)
        loop_annotation, loop_optional = _loop_output_annotation(field.annotation)
        if loop_annotation is not None:
            # an output with several files: a JobLoop with the wildcards of the job and the keys
            value = result._named_outputs.get(key)
            if not isinstance(value, dict):
                if loop_optional:
                    return None
                raise JobError(f"{type(self).__name__} did not produce its output {key!r} "
                               f"(log-file: {result._log_file})")
            own = self._own_wildcards(wildcards)
            keys = _loop_output_keys(type(self), field)
            files = value.get('files', [])
            loop = JobLoop([result._resolve_value(f['file']) for f in files],
                           [{**own, **f['keys']} for f in files], self._wildcard_names() + keys)
            if not select:
                return loop
            chosen = {k: wildcards[k] for k in select}
            loop = loop.where(**chosen)
            if set(select) != set(keys):
                return loop
            if len(loop) == 1:
                return loop[0]
            if loop_optional:
                return None
            made = ', '.join(sorted({str(f['keys'][k]) for f in files for k in select})) or 'none'
            raise JobError(f"{type(self).__name__} did not produce {key!r} for "
                           f"{', '.join(f'{k}={v}' for k, v in chosen.items())} (it made: {made}; "
                           f"log-file: {result._log_file})")
        is_path, optional = _path_annotation(field.annotation)
        if is_path:
            value = _output_value(result, key)
            if value is not None or optional:
                return value
            expected = None
            if isinstance(field.default, str):
                try:
                    name = partial_formatter.format(field.default, params=SimpleNamespace(**self._snake_params),
                                                    **dict(wildcards))
                    expected = result._resolve_value(name)
                except Exception:
                    pass
            if expected and (_prefix_matches(expected) if _is_prefix_annotation(field.annotation) else op.exists(expected)):
                return expected
            raise JobError(f"{type(self).__name__} did not produce its output {key!r}"
                           + (f" (expected {expected}" if expected else " (") + f"; log-file: {result._log_file})")
        if key in result._named_outputs:
            return result._named_outputs[key]
        return None if field.is_required() else field.get_default(call_default_factory=True)


    def _resolved_inputs(self, wildcards, failed, job_inputs):
        inp = {}
        for key, val in job_inputs.items():
            if _is_input_function(self.inputs.get(key)) and not isinstance(val, OutputPromise):
                inp[key] = val  # result of an input function, used as it is
            elif isinstance(val, str):
                # simple filename input
                inp[key] = partial_formatter.format(val, **wildcards)
            elif isinstance(val, (list, tuple)):
                items = [partial_formatter.format(v, **wildcards) if isinstance(v, str) else v for v in val]
                inp[key] = JobLoop(items, val._wildcards, val._names) if isinstance(val, JobLoop) else items
            elif isinstance(val, OutputPromise):
                inp[key] = val.rule_or_loop._resolve(wildcards, val._key_for(wildcards), val.parser, failed,
                                                     val.select)
            else:
                inp[key] = val
        return inp


    def _validated_inputs(self, inputs):
        """The inputs of a job as an InputModel instance; a type mismatch fails the job."""
        from pydantic import ValidationError
        try:
            return self.InputModel(**inputs)
        except ValidationError as e:
            lines = []
            for err in e.errors():
                loc = '.'.join(str(l) for l in err['loc'])
                got = repr(err.get('input'))
                got = got if len(got) <= 100 else got[:97] + '...'
                lines.append(f"  {loc}: {err['msg']} (got {got})")
            raise JobError(f'these inputs of {type(self).__name__} have a wrong type:\n' + '\n'.join(lines)) from None




    def _input_paths(self, snake_checkpoint_magic):
        # snake_checkpoint_magic makes the checkpoints variable available

        paths = []
        for key, val in self.inputs.items():
            if isinstance(val, (str, list, tuple)):
                # file names: only those that exist are given to Snakemake, which would otherwise
                # stop the whole run; the job itself fails with a clear message (see _run_job)
                paths.append(lambda wildcards, key=key, val=val: self._existing_files(key, val, wildcards))
            elif isinstance(val, _ParamInput):
                # only the connection that the job's parameters choose
                def param_paths(wildcards, pi=val, key=key):
                    try:
                        v = self._param_input_value(pi, wildcards)
                    except Exception as e:
                        if _is_incomplete_checkpoint(e):
                            raise
                        return []  # the job fails, with this error in its log
                    if v is None or v is _ABSENT:
                        return []
                    return _promise_stamps(v, wildcards) if isinstance(v, OutputPromise) else \
                        self._existing_files(key, v, wildcards)
                paths.append(snake_checkpoint_magic(param_paths))
            elif isinstance(val, OutputPromise):
                # input via a SnakeRule or a loop over a SnakeRule; account for checkpoints here
                paths.append(snake_checkpoint_magic(lambda wildcards, p=val: _promise_stamps(p, wildcards)))
            elif _is_input_function(val):
                # input function that returns paths, or a connection to another rule
                def paths_of(wildcards, fn=val, key=key):
                    v = _dynamic(fn, wildcards)
                    return _promise_stamps(v, wildcards) if isinstance(v, OutputPromise) else \
                        self._existing_files(key, v, wildcards)
                paths.append(snake_checkpoint_magic(paths_of))

        return paths


    def _existing_files(self, key, val, wildcards):
        """The file names of an input that exist; a warning in the console for the others, once."""
        files = _file_inputs(val, wildcards)
        missing = [f for f in files if not op.exists(f)]
        builder = _get_builder()
        if missing and builder.is_main_process:
            log = self.log_path(self._own_wildcards(wildcards))
            for f in missing:
                if (log, f) not in builder.missing_reported:
                    builder.missing_reported.add((log, f))
                    print(f"Warning: input '{key}' of job {op.basename(op.splitext(log)[0])} does not exist: {f}; "
                          f"this job will fail, the others continue", file=sys.stderr)
        return [f for f in files if f not in missing]


    def _log_template(self):
        name = _log_name_template(self.result_template, self.log_template).replace('{rule}', self._name_template())
        return op.join(_get_builder().pathvars.get('logs'), name + '.log')


    def _name_template(self):
        """The rule's name in its result folders and log names: with the suffix of the presets a
        job carries, if the config has presets (see _presets_suffix)."""
        if PRESETS in self._wildcard_names():
            return self.name + '{_presets}'
        return self.name


    def _stamp_path(self, wildcards=None):
        """The file that Snakemake tracks for a job (or its pattern): one folder level per wildcard
        under the rule name, so that Snakemake can never confuse rules or split values wrongly."""
        parts = [self.name]
        for w in self._wildcard_names():
            if wildcards is None:
                parts.append('{' + w + '}')
            else:
                value = str(wildcards[w])
                if not value or '/' in value:
                    raise ValueError(f"rule '{self.name}': wildcard {w}={value!r} is not allowed; "
                                     f"a wildcard value must not be empty or contain '/'")
                parts.append(value)
        return op.join(os.getcwd(), STAMP_DIR, *parts, 'job')


    def _existing_jobs(self, wildcards=None):
        """Wildcards of this rule's jobs that have a job file or a stamp, and that agree with
        `wildcards`. Only files matching this rule's own log file pattern are looked at. The stamps
        also find jobs whose log file was deleted, so that they are run again."""
        template = self._log_template()
        regex, pos, seen = '', 0, set()
        for m in re.finditer(r'\{(\w+)\}', template):
            name = m.group(1)
            group = r'(?P<_presets>(?:\([^/()]*\))?)' if name == '_presets' else f'(?P<{name}>[^/]+?)'
            regex += re.escape(template[pos:m.start()]) + (f'(?P={name})' if name in seen else group)
            seen.add(name)
            pos = m.end()
        regex = re.compile(regex + re.escape(template[pos:]) + '$')
        pattern = re.sub(r'\{\w+\}', '*', template)
        found = []
        for state in JOB_STATES:
            for f in glob.glob(replace_inner_extension(pattern, state)):
                m = regex.match(replace_inner_extension(f, '.log'))
                if not m:
                    continue
                d = m.groupdict()
                if '_presets' in d:  # the suffix of the rule's name: the presets' wildcard value
                    suffix = d.pop('_presets')
                    d[PRESETS] = suffix[1:-1] if suffix else BASE_VARIANT
                if all(d[k] == str(wildcards[k]) for k in d if wildcards and k in wildcards):
                    if d not in found:
                        found.append(d)
        # the stamps as they were before this load changed any (see _sync_job_states)
        snapshot = getattr(_builder, '_stamp_snapshot', None) or {}
        stamped = snapshot[self.name] if self.name in snapshot else self._stamped_jobs()
        for wc in stamped:
            if all(wc[k] == str(wildcards[k]) for k in wc if wildcards and k in wildcards) and wc not in found:
                found.append(wc)
        return found


    def _stamped_jobs(self):
        """Wildcards of this rule's jobs that have a stamp file."""
        own = self._wildcard_names()
        pattern = op.join(os.getcwd(), STAMP_DIR, self.name, *(['*'] * len(own)), 'job')
        found = []
        for f in sorted(glob.glob(pattern)):
            parts = op.dirname(f).split(op.sep)
            found.append(dict(zip(own, parts[len(parts) - len(own):])))
        return found


    def _result_template(self):
        return op.join(_get_builder().pathvars.get('results'),
                       _with_rule(self.result_template).replace('{rule}', self._name_template()))


    def _as_snake(self, snake_checkpoint_magic):
        # The rule's only output is the job's stamp file; its inputs are the stamps of upstream jobs.
        return SimpleNamespace(
            name=self.name,
            input=self._input_paths(snake_checkpoint_magic),
            params=_with_code_version(self._snake_params, type(self).code_version),
            output=self._stamp_path(),
            wildcard_constraints={w: '[^/]+' for w in self._wildcard_names()},
            threads=_threads_for(self.threads_budget, _get_builder().cores, type(self).__name__),
            default_target=self.default_target,
            conda=self.conda_env,
            run_job=self._run_job,
            checkpoint=self.is_checkpoint,
        )


def _is_snakemake_helper(value):
    """'branch' or 'lookup' for the result of Snakemake's branch() or lookup(), else ''."""
    module = getattr(type(value), '__module__', '') or ''
    qualname = getattr(value, '__qualname__', '') or ''
    if 'snakemake' in module or 'snakemake' in (getattr(value, '__module__', '') or ''):
        for helper in ('branch', 'lookup'):
            if helper in qualname or helper in type(value).__name__.lower():
                return helper
    return ''


class OutputPromise:
    """A connection to an output of a rule or loop, as `get_output()` returns it, to pass to
    `set_input()` of another rule. It only describes the connection; the value is read per job."""
    def __init__(self, rule_or_loop, key=None, parser=None, select=()):
        self.rule_or_loop = rule_or_loop
        self.key = key
        self.parser = parser
        # keys of an output with several files that the receiving job's wildcards fill in, e.g.
        # ('hemi',) for 'tract_{hemi}.tck' connected to a rule with wildcard {hemi}
        self.select = tuple(select)
        # a key pattern like 'DRT_{hemi}' picks the output per job, from the wildcards of the receiving job
        self.key_wildcards = set(re.findall(r'\{(\w+)\}', key)) if key else set()
        self._annotation = self._compute_annotation()  # computes the expected output type of this promise

    def _compute_annotation(self):
        is_loop = isinstance(self.rule_or_loop, LoopPromise)

        if self.key is None:
            # No specific field: the promise resolves to the whole JobResult,
            # not to a value described by rule.OutputModel.
            base = JobResult
        else:
            fields = self._rule().OutputModel.model_fields
            if self.key_wildcards:
                # any of the matching outputs, e.g. DRT_L or DRT_R
                types = list(dict.fromkeys(fields[k].annotation for k in _key_matches(self._rule().OutputModel, self.key)))
                base = types[0] if len(types) == 1 else typing.Union[tuple(types)]
            else:
                base = fields[self.key].annotation
                if self.select:
                    loop_annotation, optional = _loop_output_annotation(base)
                    if set(self.select) == set(_loop_output_keys(type(self._rule()), fields[self.key])):
                        # all keys filled in: a single file
                        item, = typing.get_args(loop_annotation)
                        base = typing.Optional[item] if optional else item

        if is_loop and not self.rule_or_loop.scalar:
            loop_annotation = _loop_output_annotation(base)[0]
            # an output with several files is flattened over the loop: still JobLoop[...]
            base = loop_annotation if loop_annotation is not None else JobLoop[base]

        if self.parser is None:
            return base

        parser_in, parser_out = _get_parser_types(self.parser)

        if not is_assignable(base, parser_in):
            raise TypeError(
                f"Parser {self.parser!r} expects input {parser_in!r}, but "
                f"{type(self.rule_or_loop).__name__}.{self.key} produces {base!r}"
            )
        return parser_out

    @property
    def annotation(self):
        return self._annotation

    def _rule(self):
        return self.rule_or_loop.rule if isinstance(self.rule_or_loop, LoopPromise) else self.rule_or_loop

    def _for_receiver(self, wildcard_names):
        """This connection as seen by a rule with these wildcards: the keys of an output with several
        files that have the name of one of its wildcards are filled in from it, like wildcards."""
        if self.key is None or self.key_wildcards or self.select:
            return self
        field = self._rule().OutputModel.model_fields[self.key]
        if _loop_output_annotation(field.annotation)[0] is None:
            return self
        select = [k for k in _loop_output_keys(type(self._rule()), field) if k in wildcard_names]
        return OutputPromise(self.rule_or_loop, self.key, self.parser, select) if select else self

    def _key_for(self, wildcards):
        """The output name for one job: a key pattern filled in with the wildcards of that job."""
        if not self.key_wildcards:
            return self.key
        key = self.key.format(**{w: wildcards[w] for w in self.key_wildcards})
        if key not in self._rule().OutputModel.model_fields:
            raise JobError(f"{type(self._rule()).__name__} has no output {key!r} "
                           f"(from get_output({self.key!r}) with these wildcards)")
        return key


def _reduce_dicts(dicts, names):
    """The dicts with only these keys, without duplicates, in their order."""
    reduced = []
    for d in dicts:
        r = {k: v for k, v in d.items() if k in names}
        if r not in reduced:
            reduced.append(r)
    return reduced


def _loop_level(rule, args, kwargs, partial=False):
    """One loop level from the arguments of foreach(): checked here, so that mistakes are reported
    at the line of the Snakefile."""
    cls = type(rule).__name__
    names = rule._wildcard_names()
    if len(args) + len(kwargs) != 1:
        if len(kwargs) > 1 and not args:
            keys = list(kwargs)
            raise TypeError(
                f"{cls}.foreach() takes one wildcard at a time, got {', '.join(keys)}. For all combinations, "
                f"chain the loops: .foreach({keys[0]}=[...]).foreach({keys[1]}=[...]); for specific "
                f"combinations, give a list of dicts: .foreach([dict({keys[0]}=..., {keys[1]}=...), ...])")
        raise TypeError(f"{cls}.foreach() takes either one wildcard (foreach(subject=[...])) or one list "
                        f"of dicts or function (foreach([dict(...), ...]))")
    if kwargs:
        (name, values), = kwargs.items()
        if partial:
            raise TypeError(f"{cls}.foreach({name}=..., partial=True): partial=True is for a list of dicts")
        if name not in names:
            raise TypeError(f"{cls} has no wildcard '{name}'; it has: {', '.join(names) or 'none'}")
        if isinstance(values, (SnakeRule, LoopPromise, OutputPromise)):
            return ('values', name, _checkpoint_values(values, 'values', f"{cls}.foreach({name}=...)"))
        if callable(values):
            _check_function_args(values, f"{cls}.foreach({name}=...)")
            return ('values', name, values)
        if isinstance(values, (str, bytes, int, float)):
            raise TypeError(f"{cls}.foreach({name}={values!r}) is a single value; use "
                            f".where({name}={values!r}) for that, or a list for a loop")
        values = list(values)
        _check_values(cls, name, values)
        return ('values', name, values)
    arg, = args
    if isinstance(arg, (SnakeRule, LoopPromise, OutputPromise)):
        arg = _checkpoint_values(arg, 'dicts', f"{cls}.foreach(...)")
    if callable(arg):
        _check_function_args(arg, f"{cls}.foreach(...)")
        if partial:
            fn = arg
            if _reads_params(fn):
                def reduced(params, wildcards=None, fn=fn):
                    return _reduce_dicts(_call_with(fn, wildcards, lambda: params), names)
                reduced._wrapped = fn  # its arguments are those of fn
            else:
                def reduced(wildcards, fn=fn):
                    return _reduce_dicts(fn(wildcards), names)
            reduced.__name__ = getattr(fn, '__name__', 'function')
            if hasattr(fn, '_checkpoint_rule'):
                reduced._checkpoint_rule = fn._checkpoint_rule
            return ('dicts', reduced)
        return ('dicts', arg)
    if isinstance(arg, dict):
        raise TypeError(f"{cls}.foreach() got a single dict; use .where(**...) for a single job, or a list of dicts")
    dicts = list(arg)
    for d in dicts:
        if not isinstance(d, dict):
            raise TypeError(f"{cls}.foreach() takes a list of dicts, but got an item {d!r}")
    if partial:
        dicts = _reduce_dicts(dicts, names)
    for d in dicts:
        unknown = set(d) - set(names)
        if unknown:
            raise TypeError(f"{cls} has no wildcard(s) {', '.join(sorted(unknown))}; it has: "
                            f"{', '.join(names) or 'none'}. For dicts that describe more than this rule, "
                            f"e.g. rows of a sample sheet, use foreach(..., partial=True)")
        for k, v in d.items():
            _check_values(cls, k, [v])
    return ('dicts', dicts)


def _file_inputs(val, wildcards):
    """The file names of an input given as file names (not a connection), filled in with the
    wildcards; [] for other inputs."""
    if isinstance(val, (str, os.PathLike)):
        val = [val]
    if not isinstance(val, (list, tuple)):
        return []
    files = []
    for v in val:
        if isinstance(v, str):
            files.append(partial_formatter.format(v, **_as_dict(wildcards)))
        elif isinstance(v, os.PathLike):
            files.append(os.fspath(v))
    return files


def _checkpoint_values(promise, form, where):
    """A loop level given by an output of a checkpoint, e.g. `foreach(find.get_output('subjects'))`:
    checked here, and turned into a function that reads the output once the checkpoint has run.
    `form` is 'values' (a list of values for one wildcard) or 'dicts' (a list of dicts)."""
    if not isinstance(promise, OutputPromise) or promise.key is None:
        raise TypeError(f"{where} needs one output of a checkpoint, e.g. find_subjects.get_output('subjects')")
    source = promise.rule_or_loop
    if isinstance(source, LoopPromise) and not source.scalar:
        raise TypeError(f"{where}: the output of a loop cannot define a loop; use the output of one checkpoint job")
    rule = promise._rule()
    if not rule.is_checkpoint:
        raise TypeError(f"{where}: {type(rule).__name__} is not a checkpoint. A loop can only be defined by "
                        f"the output of a SnakeCheckpoint, whose result Snakemake reads while it runs")
    expected = list[typing.Union[str, int, float]] if form == 'values' else list[dict[str, typing.Any]]
    annotation = rule.OutputModel.model_fields[promise.key].annotation
    if not is_assignable(annotation, expected):
        shown = 'a list of values, e.g. list[str]' if form == 'values' else 'a list of dicts, e.g. list[dict[str, str]]'
        raise TypeError(f"{where}: {type(rule).__name__}.{promise.key} is {_short_type_name(annotation)}, "
                        f"but a loop needs {shown}")
    key, fixed = promise.key, dict(source.fixed) if isinstance(source, LoopPromise) else {}

    def checkpoint_output(wildcards):
        builder = _get_builder()
        wc = rule._own_wildcards({**dict(wildcards), **fixed})
        result = JobResult.from_checkpoint(getattr(builder.checkpoints, rule.name), wc)
        cache_key = (result._log_file, key, op.getmtime(result._log_file))
        if cache_key not in builder.checkpoint_cache:
            value = rule._read_output(result, key, wc)
            if value is None:
                raise JobError(f"checkpoint {rule.name} did not produce its output {key!r}")
            builder.checkpoint_cache[cache_key] = value
        return builder.checkpoint_cache[cache_key]
    checkpoint_output.__name__ = f'{rule.name}.{key}'
    checkpoint_output._checkpoint_rule = rule  # for the diagram of a target
    return checkpoint_output


def _fixed_wildcards(rule, wildcards):
    cls = type(rule).__name__
    names = rule._wildcard_names()
    for name, value in wildcards.items():
        if name not in names:
            raise TypeError(f"{cls} has no wildcard '{name}'; it has: {', '.join(names) or 'none'}")
        if not isinstance(value, (str, int, float)) or isinstance(value, bool):
            raise TypeError(f"{cls}.where({name}={value!r}) needs a single value; use .foreach({name}=[...]) "
                            f"for a loop")
        _check_values(cls, name, [value])
    return {k: str(v) for k, v in wildcards.items()}


def _check_values(cls, name, values):
    for v in values:
        if isinstance(v, (list, tuple, dict, set)) or not str(v) or '/' in str(v):
            raise ValueError(f"{cls}: wildcard {name}={v!r} is not allowed: a wildcard value is a single, "
                             f"non-empty value without '/'")


T = typing.TypeVar('T')


class JobLoop(typing.List[T]):
    """The outputs of a loop over jobs (`rule.foreach(...)`), as the receiving rule gets them when
    its input is annotated `JobLoop[...]`, e.g. `fa: JobLoop[Path]` or `JobLoop[Path | JobError]`.

    It is a list, in loop order (nested loops: outer first), that also knows the wildcards of each
    item:

    - `items()`: pairs of (wildcards, value), e.g. `wc.subject`;
    - `where(subject='01')`: the items with these wildcard values, again a JobLoop;
    - `get(subject='01', session='a')`: the one value with these wildcard values;
    - `groupby('subject')`: a dict from each subject to a JobLoop of its items;
    - `to_pandas()`: a table with a column per wildcard and a column `value` (needs pandas).

    With an input annotated `list[...]`, the receiving rule gets a plain list instead.

    `JobLoop[Path]` is also the type of an output with several files from one job, e.g.
    `tracts: JobLoop[Path] = Field('tract_{param}.tck')`, where `{param}` is a key within the job;
    in `run()`, `output.tracts(param=p)` gives the path of one file.
    """
    def __init__(self, values=(), wildcards=None, names=None):
        """A JobLoop from values and, optionally, the wildcards of each value (a list of dicts in
        the same order). Usually it comes from a loop, or from `JobLoop.from_pattern()`."""
        super().__init__(values)
        if wildcards is not None:
            wildcards = [w if isinstance(w, _Wildcards) else _Wildcards(w) for w in wildcards]
            if len(wildcards) != len(self):
                raise ValueError(f"JobLoop: {len(self)} values but {len(wildcards)} sets of wildcards")
            if names is None:
                names = list(dict.fromkeys(k for w in wildcards for k in w))
        self._wildcards = wildcards  # one dict per item, in the same order; None if not known
        self._names = list(names) if names is not None else None

    @classmethod
    def from_pattern(cls, pattern):
        """The existing files that match a file name pattern, with the wildcards read from their
        names, like Snakemake's `glob_wildcards`; e.g. results of another pipeline:
        `JobLoop.from_pattern('/data/sub-{subject}/ses-{session}/fa.nii.gz')`. A wildcard matches
        one part of the path (no '/'); the items are sorted by file name."""
        names = re.findall(r'\{(\w+)\}', pattern)
        regex, pos, seen = '', 0, set()
        for m in re.finditer(r'\{(\w+)\}', pattern):
            name = m.group(1)
            regex += re.escape(pattern[pos:m.start()]) + (f'(?P={name})' if name in seen else f'(?P<{name}>[^/]+)')
            seen.add(name)
            pos = m.end()
        regex = re.compile(regex + re.escape(pattern[pos:]) + '$')
        found = []
        for path in sorted(glob.glob(re.sub(r'\{\w+\}', '*', glob.escape(pattern).replace('[{]', '{').replace('[}]', '}')))):
            match = regex.match(path)
            if match:
                found.append((pathlib.Path(path), match.groupdict()))
        return cls([p for p, _ in found], [w for _, w in found], list(dict.fromkeys(names)))

    @classmethod
    def __get_pydantic_core_schema__(cls, source_type, handler):
        # checks every item against the item type, and keeps the wildcards
        from pydantic_core import core_schema
        args = typing.get_args(source_type)
        items = core_schema.list_schema(handler.generate_schema(args[0]) if args else core_schema.any_schema())
        def validate(value, check_items):
            checked = check_items(list(value))
            return cls(checked, getattr(value, '_wildcards', None), getattr(value, '_names', None))
        return core_schema.no_info_wrap_validator_function(validate, items)

    def _check_names(self, names):
        if self._wildcards is None:
            raise ValueError("these values have no wildcards (they did not come from a loop)")
        unknown = [n for n in names if n not in self._names]
        if unknown:
            raise KeyError(f"no wildcard(s) {', '.join(unknown)}; the wildcards are: {', '.join(self._names)}")

    def items(self):
        """Pairs of (wildcards, value), in loop order."""
        self._check_names([])
        return list(zip(self._wildcards, self))

    def where(self, **wildcards):
        """The items whose wildcards have these values, as a JobLoop."""
        self._check_names(wildcards)
        keep = [i for i, wc in enumerate(self._wildcards)
                if all(str(wc.get(k)) == str(v) for k, v in wildcards.items())]
        return JobLoop([self[i] for i in keep], [self._wildcards[i] for i in keep], self._names)

    def get(self, **wildcards):
        """The one value whose wildcards have these values; an error if there is none, or more than one."""
        found = self.where(**wildcards)
        if len(found) != 1:
            raise KeyError(f"{len(found)} items with {wildcards}, expected exactly one")
        return found[0]

    def groupby(self, name):
        """A dict from each value of wildcard `name` to a JobLoop of its items, in loop order."""
        self._check_names([name])
        groups = {}
        for wc in self._wildcards:
            groups.setdefault(wc[name], None)
        return {value: self.where(**{name: value}) for value in groups}

    def to_pandas(self):
        """A pandas DataFrame with a column per wildcard and a column `value`."""
        import pandas
        self._check_names([])
        return pandas.DataFrame([{**{n: wc.get(n) for n in self._names}, 'value': v}
                                 for wc, v in zip(self._wildcards, self)])

    def __repr__(self):
        return f'JobLoop({list.__repr__(self)})'


class LoopPromise:
    """A loop over jobs of a rule, as written in the Snakefile: `rule.foreach(...)` and `rule.where(...)`,
    possibly chained. Like OutputPromise, it describes what to connect; the jobs it covers are only
    worked out per receiving job (see members()).

    `levels` are the nested loop levels, outer first; each is ('values', name, list or function) or
    ('dicts', list of dicts or function). `fixed` are the wildcards set with where(). Without
    levels, the loop is 'scalar': it stands for a single job, and resolves to a single value.
    `receiver` is the rule whose parameters its functions of `params` read (see SnakeRule._bind_loop).
    """
    def __init__(self, rule, levels=(), fixed=None, receiver=None):
        self.rule = rule
        self.levels = list(levels)
        self.fixed = dict(fixed or {})
        self.receiver = receiver


    def _reads_params(self):
        return any(callable(level[-1]) and _reads_params(level[-1]) for level in self.levels)


    def _bound(self, receiver):
        return LoopPromise(self.rule, self.levels, self.fixed, receiver)


    def _call_level(self, fn, base, parent_wildcards):
        """The values of a loop level given by a function: of the wildcards so far, or of the
        parameters of the receiving job."""
        if not _reads_params(fn):
            return fn(_Wildcards(base))
        if self.receiver is None:
            raise JobError(f"a loop over {type(self.rule).__name__} with {_fn_name(fn)}: a function of the "
                           f"parameters reads those of the rule that receives the loop, so the loop must be "
                           f"given to that rule's set_input()")
        return _call_with(fn, _Wildcards(base), lambda: self.receiver._job_params(parent_wildcards or {}))


    @property
    def scalar(self):
        return not self.levels


    def foreach_variant(self):
        """A loop over all variants of the config, for a rule that compares them, e.g.
        `Table().set_input(fods=fod.foreach(subject=SUBJECTS).foreach_variant())`. In a key, `presets`
        is the presets of the variant joined with '+', or '_' for the base variant. The comparing
        rule's own job is the same for all variants: the loop chooses its variants itself."""
        builder = _get_builder()
        if not builder.preset_mode:
            raise ValueError("foreach_variant(): the config has no presets; see configure(presets=..., variants=...)")
        return self.foreach(**{PRESETS: list(builder.variant_values)})


    def foreach(self, *args, partial=False, **kwargs):
        """Add a nested loop level; see SnakeRule.foreach()."""
        return LoopPromise(self.rule, self.levels + [_loop_level(self.rule, args, kwargs, partial)], self.fixed,
                           self.receiver)


    def where(self, **wildcards):
        """Fix wildcards to single values; see SnakeRule.where()."""
        return LoopPromise(self.rule, self.levels, {**self.fixed, **_fixed_wildcards(self.rule, wildcards)},
                           self.receiver)


    def get_output(self, key=None, parser=None):
        if key is not None:
            _validate_key(self.rule.OutputModel, key, type(self.rule).__name__)
        return OutputPromise(self, key, parser)


    def _known_wildcards(self):
        """Names of the wildcards this loop sets, or None if that is only known when it runs
        (a level given by a function that returns dicts)."""
        names = set(self.fixed)
        for level in self.levels:
            if level[0] == 'values':
                names.add(level[1])
            elif callable(level[1]):
                return None
            else:
                for d in level[1]:
                    names |= set(d)
        return names


    def _wildcard_iterator(self, parent_wildcards):
        current = [{**(dict(parent_wildcards) if parent_wildcards else {}), **self.fixed}]
        for level in self.levels:
            nested = []
            for base in current:
                if level[0] == 'values':
                    _, name, values = level
                    values = self._call_level(values, base, parent_wildcards) if callable(values) else values
                    if isinstance(values, (str, bytes)) or not hasattr(values, '__iter__'):
                        raise JobError(f"the function for wildcard '{name}' must return a list of values, "
                                       f"got {values!r}")
                    nested += [{**base, name: v} for v in values]
                else:
                    dicts = self._call_level(level[1], base, parent_wildcards) if callable(level[1]) else level[1]
                    for d in dicts:
                        if not isinstance(d, dict):
                            raise JobError(f"a loop over a list of dicts got {d!r}, which is not a dict")
                        unknown = set(d) - set(self.rule._wildcard_names())
                        if unknown:
                            raise JobError(f"{type(self.rule).__name__} has no wildcard(s) "
                                           f"{', '.join(sorted(unknown))}; it has: "
                                           f"{', '.join(self.rule._wildcard_names()) or 'none'}")
                        nested.append({**base, **d})
            current = nested
        return current


    def members(self, parent_wildcards=None):
        """List of wildcard dicts, one per loop member. Raises LoopError if the iterator fails."""
        try:
            members = list(self._wildcard_iterator(parent_wildcards))
            for wc in members:
                for k in self.rule._wildcard_names():
                    if k in wc and (not str(wc[k]) or '/' in str(wc[k])):
                        raise JobError(f"wildcard {k}={wc[k]!r} is not allowed: a wildcard value must "
                                       f"not be empty or contain '/'")
            return members
        except Exception as e:
            if _is_incomplete_checkpoint(e):
                raise
            if isinstance(e, JobError):
                detail = str(e)
            else:
                linemaps = _builder.linemaps if _builder else None
                detail = "".join(format_exception_remapped(type(e), e, e.__traceback__, linemaps)).rstrip()
            raise LoopError(
                f"Wildcard iterator of loop over rule '{self.rule.name}' failed:\n{detail}"
            ) from e


    def _resolve(self, wildcards, key, parser, failed={}, select=()):
        # a failed member's output is its JobError; a parser of the loop gets those as well
        members = self.members(wildcards)
        values = []
        for wc in members:
            log = self.rule._source_log(wc)
            values.append(failed[log] if log in failed else
                          self.rule._read_output(self.rule._source_result(wc), key, wc, select))
        if self.scalar:
            val = values[0]
        else:
            names = self.rule._wildcard_names()
            field = self.rule.OutputModel.model_fields.get(key) if key else None
            all_selected = field is not None and select and \
                set(select) == set(_loop_output_keys(type(self.rule), field))
            if field is not None and _loop_output_annotation(field.annotation)[0] is not None and not all_selected:
                # outputs with several files per job: one flat JobLoop over all jobs and files
                keys = _loop_output_keys(type(self.rule), field)
                items, wcs = [], []
                for wc, v in zip(members, values):
                    if isinstance(v, JobLoop):
                        items += list(v)
                        wcs += v._wildcards
                    elif v is not None:  # a failed job (JobError)
                        items.append(v)
                        wcs.append({k: wc[k] for k in names if k in wc})
                val = JobLoop(items, wcs, names + keys)
            else:
                val = JobLoop(values, [_Wildcards({k: wc[k] for k in names if k in wc}) for wc in members], names)
        return _apply_parser(parser, val, wildcards)


    # The log_path of a loop contains a list with all log_paths of its members.
    # _wildcard_iterator may depend on a checkpoint.
    def log_path(self,parent_wildcards=None):
        val = [ self.rule._source_log(wc) for wc in self.members(parent_wildcards) ]
        return val[0] if self.scalar else val


    # Input function for Snakemake. If the iterator fails before any job has started (while
    # Snakemake builds its job list, or in a dry run), the error stops Snakemake with a message
    # in the console. If it fails while jobs are running (typically after a checkpoint produced
    # a bad result), the loop contributes no inputs and the error is reported in the .error file
    # of the job that uses the loop, so that the other jobs continue.
    def _input_stamps(self, parent_wildcards):
        try:
            members = self.members(parent_wildcards)
            stamps = [self.rule._input_stamp(wc) for wc in members]
            return stamps[0] if self.scalar else stamps
        except LoopError as e:
            builder = _get_builder()
            # a job's own process (not the main one) only exists once execution has started
            if builder.is_main_process and not builder.execution_started:
                raise
            if str(e) not in _reported_loop_errors and builder.is_main_process:
                _reported_loop_errors.add(str(e))
                print(f"Warning: {e}\n=> jobs are already running, so this error is reported in the "
                      f".error file of the job that uses this loop.", file=sys.stderr)
            return []


_reported_loop_errors = set()  # print each deferred loop error only once


class SnakeCheckpoint(SnakeRule):
    """A rule whose result determines which jobs come next, e.g. the list of subjects to process.

    Its outputs can define loops directly: `rule.foreach(subject=find.get_output('subjects'))` for
    a `list[str]` output, `rule.foreach(find.get_output('sessions'))` for a `list[dict]` output.
    Files it found elsewhere are recorded with `output.data.add(path, subject=s)` and connected
    with `find.get_output('data')`. For anything else, a loop function can read the result itself
    with `JobResult.from_checkpoint()`:

    Example:
        ```python
        def all_subjects(wildcards):
            result = JobResult.from_checkpoint(checkpoints.find_subjects, wildcards)
            for subject in json.load(open(result.subjects)):
                yield dict(subject=subject)
        ```
    """
    is_checkpoint = True


class TargetRule(SnakeRule):
    """A target: the jobs to make together, see `target()`. When its job runs, it writes a diagram
    and a timeline of the jobs it depends on into its result folder, unless switched off with
    `configure(..., options={'diagram': False, 'timeline': False})`."""
    _no_presets = True  # a target runs the variants; it is not run per variant
    class InputModel(Extensible):
        pass

    class OutputModel:
        diagram: pathlib.Path | None = Field('diagram.html', description='the rules of this target')
        timeline: pathlib.Path | None = Field('timeline.html', description='when its jobs ran, how long they took, their memory')

    default_target = True
    def run(self,job,input,output,params,wildcards):
        print('All jobs done.')

    def _write_pages(self, job):
        """The diagram and the timeline, also when a job it depends on failed: then they are most
        useful. Problems are reported in the log, and do not fail the target."""
        options = _get_builder().options
        builder = _get_builder()
        if options.get('diagram', True):
            try:
                from .diagram import create_diagram, rules_for
                path = job.result.diagram
                create_diagram(builder, str(path), f'Diagram of {self.name}', rules=rules_for(builder, self))
                job.log(f'Diagram: {path}')
            except Exception as e:
                job.log(f'Warning: could not write the diagram: {type(e).__name__}: {e}')
        if options.get('timeline', True):
            try:
                from .timeline import create_timeline
                path = job.result.timeline
                create_timeline(builder, self, str(path), f'Timeline of {self.name}', exclude_target=True)
                job.log(f'Timeline: {path}')
            except Exception as e:
                job.log(f'Warning: could not write the timeline: {type(e).__name__}: {e}')


def _undefined_names(func):
    """(name, line) of global names used in `func` (and functions nested in it) that are neither
    defined in its module nor builtins, e.g. a function that was never imported."""
    import builtins, dis, types
    available = set(func.__globals__) | set(dir(builtins))
    found = []

    def scan(code):
        assigned = {i.argval for i in dis.get_instructions(code) if i.opname == 'STORE_GLOBAL'}
        line = code.co_firstlineno
        for i in dis.get_instructions(code):
            if i.positions and i.positions.lineno:
                line = i.positions.lineno
            if i.opname in ('LOAD_GLOBAL', 'LOAD_NAME') and i.argval not in available | assigned:
                found.append((i.argval, line, code.co_filename))
        for const in code.co_consts:
            if isinstance(const, types.CodeType):
                scan(const)

    scan(func.__code__)
    return found


def _check_undefined_names(rules, linemaps=None):
    """Raise NameError, listing every undefined name in the methods of the rules' classes."""
    import types
    problems, seen = [], set()
    for rule in rules:
        for cls in type(rule).__mro__:
            if cls in (SnakeRule, SnakeCheckpoint, TargetRule, object) or cls in seen:
                continue
            seen.add(cls)
            for attr, value in vars(cls).items():
                func = value.__func__ if isinstance(value, (staticmethod, classmethod)) else value
                if not isinstance(func, types.FunctionType):
                    continue
                for name, line, filename in _undefined_names(func):
                    line = (linemaps or {}).get(filename, {}).get(line, line)
                    problems.append(f'  {cls.__name__}.{attr}, {filename} line {line}: '
                                    f'name {name!r} is not defined (missing import?)')
    if problems:
        raise NameError('Undefined names in rule classes:\n' + '\n'.join(problems) +
                        '\n(if this is a false alarm, use snakeplusplus.configure(..., check_names=False))')


class _Reuse:
    """The jobs of a rule in another pipeline, found from its log files (see SnakeRule.reuse_from)."""

    def __init__(self, rule, folder, logs, instance):
        self.rule, self.instance = rule, instance
        self.folder = op.abspath(op.expanduser(str(folder)))
        self.logs = op.join(self.folder, op.expanduser(str(logs)))
        where = f"{type(rule).__name__}().reuse_from({str(folder)!r})"
        if not op.isdir(self.logs):
            raise FileNotFoundError(f"{where}: the log folder {self.logs} does not exist; give the other "
                                    f"pipeline's working directory, and its log folder with logs=... if it is "
                                    f"not 'logs'")
        self._where = where
        self._jobs = None       # {data wildcards as a sorted tuple: [(log file, header)]}, read when needed
        self._decided = {}      # {wildcards as a sorted tuple: log file or None}

    @staticmethod
    def _data_key(wildcards):
        """A job's wildcards without its presets: the presets' names belong to each pipeline, so jobs
        are matched on their data wildcards, and then on their parameters."""
        return tuple(sorted((k, str(v)) for k, v in wildcards.items() if k != PRESETS))

    def _scan(self):
        cls = type(self.rule).__name__
        found = {}  # rule name -> {key: [(log, header)]}
        for root, dirs, files in os.walk(self.logs):
            for name in files:
                if not name.endswith('.log'):
                    continue  # a job that failed, was interrupted or is running: not usable
                log = op.join(root, name)
                header = read_log_header(log)
                if not header or header['cls'] != cls or header['wildcards'] is None:
                    continue
                if self.instance is not None and header['rule'] != self.instance:
                    continue
                key = self._data_key(header['wildcards'])
                found.setdefault(header['rule'], {}).setdefault(key, []).append((log, header))
        if self.instance is None and len(found) > 1:
            raise ValueError(f"{self._where}: the pipeline there has several rules of class {cls}: "
                             f"{', '.join(sorted(found))}; choose one with instance=...")
        jobs = next(iter(found.values()), {})
        ours = set(self.rule._wildcard_names()) - {PRESETS}
        theirs = {frozenset(k for k, _ in key) for key in jobs}
        if jobs and frozenset(ours) not in theirs:
            raise ValueError(f"{self._where}: its {cls} jobs have the wildcard(s) "
                             f"{', '.join(sorted(next(iter(theirs)))) or 'none'}, this rule has "
                             f"{', '.join(sorted(ours)) or 'none'}: their results cannot be matched")
        return jobs

    def log_for(self, wildcards):
        """The other pipeline's log for a job of this rule, if it can be reused; else None, with a
        line in the console (once per job) that says why the job runs here."""
        wildcards = {k: str(wildcards[k]) for k in self.rule._wildcard_names()}
        key = tuple(sorted(wildcards.items()))
        if key in self._decided:
            return self._decided[key]
        if self._jobs is None:
            self._jobs = self._scan()
        log, reason = None, None
        candidates = self._jobs.get(self._data_key(wildcards), [])
        ours = json.loads(self.rule._job_params_json(wildcards))
        if not candidates:
            reason = 'it has not completed there'
        else:
            # any job there with these data wildcards and the same parameters, whatever its presets
            version = type(self.rule).code_version
            same_version = [(theirs, h) for theirs, h in candidates if h.get('code_version') == version]
            log = next((theirs for theirs, header in same_version if header['params'] == ours), None)
            if log is None and not same_version:
                there = sorted({h.get('code_version') for _, h in candidates}, key=str)
                shown = lambda v: 'no version' if v is None else f'v{v}'
                reason = (f"its code version differs: {', '.join(map(shown, there))} there, "
                          f"{shown(version)} here")
            elif log is None:
                candidates = same_version
                header = next((h for _, h in candidates if h['params'] is not None), None)
                if header is None:
                    reason = 'its log there does not record the parameters'
                else:
                    diffs = [f"{k} {header['params'].get(k, '(not set)')!r} there, {ours.get(k, '(not set)')!r} here"
                             for k in sorted(set(ours) | set(header['params']))
                             if header['params'].get(k) != ours.get(k)]
                    reason = 'its parameters differ: ' + '; '.join(diffs)
        self._decided[key] = log
        builder = _get_builder()
        if reason and builder.is_main_process:
            job = op.basename(op.splitext(self.rule.log_path(wildcards))[0])
            print(f"Note: job {job} is not reused from {self.folder}, because {reason}; it runs here",
                  file=sys.stderr)
        return log


def _job_description(rule, wildcards):
    """The name of a job in its log's first line and in messages: `qsiprep(Qsiprep)<subject=01>`,
    `report(Report)` for a job without wildcards, and only the name for a target. A function rather
    than a method, so that no rule class can change it: other pipelines read the rule and class
    names from it (see jobmonitor.read_log_header)."""
    if isinstance(rule, TargetRule):
        return rule.name
    version = type(rule).code_version
    descr = f"{rule.name}({type(rule).__name__}{f' v{version}' if version is not None else ''})"
    shown = {k: v for k, v in _as_dict(wildcards).items() if not (k == PRESETS and str(v) == BASE_VARIANT)}
    if shown:  # without the presets of the base variant, which has none
        descr += '<' + ','.join(f"{k}={v}" for k, v in shown.items()) + '>'
    return descr


def _inputs_summary(inputs, prefix):
    """The inputs of a job in one line of JSON, for people to look at in its log: files inside the
    results folder relative to the job's own result folder (or prefix) if that is shorter, other
    files as in the log's second line, at most two items of a list, values cut short."""
    results = op.abspath(_get_builder().pathvars.get('results') or 'results')
    base = op.dirname(op.abspath(prefix)) if not str(prefix).endswith(('/', op.sep)) else op.abspath(prefix)

    def path(p):
        full = op.abspath(p)
        logged = to_logged_path(full)
        if full == results or full.startswith(results.rstrip(op.sep) + op.sep):
            own = op.relpath(full, base)
            return own if len(own) <= len(logged) else logged
        return logged if op.isabs(str(p)) else str(p)

    def value(v, depth=0):
        if v is None:
            return None
        if isinstance(v, JobError):
            return 'failed'
        if isinstance(v, JobResult):
            return path(v._prefix)
        if isinstance(v, os.PathLike):
            return path(os.fspath(v))
        if isinstance(v, str) and ('/' in v or op.exists(v)):
            return path(v)
        if isinstance(v, (list, tuple)) and depth == 0:
            shown = [value(x, 1) for x in list(v)[:2]]
            return shown + ([f'… {len(v) - 2} more'] if len(v) > 2 else [])
        if isinstance(v, (bool, int, float)):
            return v
        text = json.dumps(v, default=str, ensure_ascii=False)
        return text if len(text) <= 60 else text[:57] + '…'

    return json.dumps({k: value(v) for k, v in inputs.items()}, ensure_ascii=False)


CODE_VERSION_KEY = '_code_version'  # in Snakemake's params, so that a new version reruns the jobs


def _with_code_version(params, version):
    """The parameters as Snakemake gets them: with the code version, if the class has one (so that
    adding a version reruns the jobs once, and upgrading snakeplusplus none)."""
    return params if version is None else {**params, CODE_VERSION_KEY: version}


def _check_code_version(cls):
    version = cls.code_version
    if version is not None and (isinstance(version, bool) or not isinstance(version, int) or version < 1):
        raise TypeError(f"{cls.__name__}.code_version must be a positive whole number, e.g. 2, or None; "
                        f"got {version!r}")


def _check_conda_enabled(rules, workflow):
    """Without conda enabled, Snakemake ignores a rule's conda environment without a word, and the
    commands run in whatever environment is active: refuse that."""
    with_env = [name for name, rule in rules.items() if getattr(rule, 'conda_env', None)]
    if not with_env:
        return
    settings = getattr(workflow, 'deployment_settings', None)
    methods = getattr(settings, 'deployment_method', None)
    if methods is None:
        return  # not known, e.g. an older Snakemake
    if any(str(getattr(m, 'name', m)).lower() == 'conda' for m in methods):
        return
    rules_text = ', '.join(with_env[:5]) + (f' ... ({len(with_env)} rules)' if len(with_env) > 5 else '')
    raise RuntimeError(
        f"Rule(s) {rules_text} have a conda_env, but Snakemake runs without conda, so their commands "
        f"would run in the current environment instead. Add `use-conda: true` to the pipeline's "
        f"profile, workflow/profiles/default/config.yaml, or run snakemake with --use-conda.")


def _pipeline_folder(workflow):
    """The folder of the pipeline: the Snakefile's folder, or the one above it if that is `workflow/`."""
    basedir = pathlib.Path(str(workflow.basedir))
    return basedir.parent if basedir.name == 'workflow' else basedir


def _param_classes(rule):
    """The names under which the config's params and presets set a rule's parameters by class: its
    own class and its parent classes that are rules of the pipeline, the most general first, so
    that a more specific class wins. Classes of snakeplusplus itself are left out."""
    return [c.__name__ for c in reversed(type(rule).__mro__)
            if isinstance(c, type) and issubclass(c, SnakeRule) and c.__module__ != __name__]


def _shown(pattern):
    """A name pattern as people read it: the suffix of the presets as `[(presets)]`, optional."""
    return pattern.replace('{_presets}', f'[({PRESETS})]')


def _with_suffix(wildcards):
    """Wildcards with the field `_presets` for result folders and log names (see _presets_suffix)."""
    wildcards = _as_dict(wildcards)
    if PRESETS in wildcards:
        wildcards['_presets'] = _presets_suffix(str(wildcards[PRESETS]))
    return wildcards


def _check_working_directory(workflow, pathvars):
    """Where a run keeps its results, logs and .snakemake: the working directory, which is where
    snakemake is started, or --directory. Checked so that a run started in the wrong folder stops
    before it writes anything:

    - a config file must be in the working directory or in its config/ folder;
    - without a config file, the working directory must be given with --directory, unless
      snakemake runs in the pipeline's own folder;
    - the working directory must be writable, e.g. not a pipeline installed read-only.
    """
    cwd = pathlib.Path.cwd()
    same = lambda a, b: op.realpath(a) == op.realpath(b)
    configfiles = [pathlib.Path(op.abspath(f)) for f in getattr(workflow, 'configfiles', None) or []]
    for configfile in configfiles:
        if not (same(configfile.parent, cwd) or same(configfile.parent, cwd / 'config')):
            folder = configfile.parent.parent if configfile.parent.name == 'config' else configfile.parent
            raise RuntimeError(
                f"The config file {configfile} is not in the working directory {cwd} (or its config/ "
                f"folder), where this run would keep its results, logs and .snakemake. Run snakemake in "
                f"{folder}, or add --directory {folder}.")
    if not configfiles and not getattr(workflow, 'overwrite_workdir', None) \
            and not same(cwd, _pipeline_folder(workflow)):
        where = lambda name: (pathvars.get(name) if op.isabs(pathvars.get(name))
                              else f"<folder>/{pathvars.get(name)}")
        raise RuntimeError(
            f"No config file specified. To run the pipeline outside its own folder, add --directory "
            f"<folder>. Results and logs will appear in {where('results')} and {where('logs')}.")
    if not os.access(cwd, os.W_OK | os.X_OK):
        snakefile = getattr(workflow, 'main_snakefile', None) or op.join(str(workflow.basedir), 'Snakefile')
        raise PermissionError(
            f"The working directory {cwd} is not writable, so this run cannot keep its results, logs "
            f"and .snakemake there. Run snakemake in a folder of your own, with the config file "
            f"in it, e.g. `snakemake -s {snakefile}`, or add --directory <folder>.")


class PipelineBuilder:
    def __init__(self,pathvars,config_params,env={},retry_failed=True,check_names=True):
        self.pathvars = pathvars
        self.retry_failed = retry_failed
        self.check_names = check_names
        self.config_params = config_params
        self.env = env
        self.rules = {}           # name -> SnakeRule, filled by build()
        self.named_targets = {}   # name -> TargetRule, from target(..., name=...)
        self.linemaps = None      # Snakemake line maps, for correct line numbers in error messages
        self.is_main_process = True  # False when Snakemake re-parses the Snakefile to run a job
        self.execution_started = False  # True once Snakemake starts running jobs (not in a dry run)
        self.syncing = False      # True while _sync_job_states() works out which jobs are outdated
        self.options = dict(_OPTIONS)  # see configure(options=...)
        self.preset_mode = False     # configure(presets=...): every rule has the wildcard `presets`
        self.presets = {}            # {preset: {rule or class: {parameter: value}}}
        self.preset_order = {}       # {preset: its position in the config}
        self.variant_values = []     # the variants to run, as values of the wildcard `presets`
        self._preset_memo = {}
        self.checkpoints = None   # Snakemake's `checkpoints`, for loops over a checkpoint's output
        self.checkpoint_cache = {}  # (log file, output, modification time) -> value of a checkpoint output
        self.missing_reported = set()  # (log file, input file) that were reported as missing


    # Collect all rules in the scope of namespace.
    # And give the rules a unique name.
    def _collect_rules(self,namespace):
        passed = {}
        named = self.named_targets
        for name, obj in list(namespace.items()) + list(named.items()):
            if isinstance(obj, SnakeRule):
                if getattr(obj, '_target_name', None) is not None:
                    if any(o is obj for o in passed.values()):
                        continue  # a named target that is also stored in a variable: once, by its name
                    name = obj._target_name
                if name in passed:
                    raise ValueError(f"target(name={name!r}): this name is already the name of a rule or "
                                     f"target in the Snakefile; choose another")
                class_params = {}  # parent classes first, so that a more specific class wins
                for cls_name in _param_classes(obj):
                    class_params.update(self.config_params.get(cls_name) or {})
                obj._configure(name,class_params)
                passed[name] = obj
        if self.preset_mode:
            self._check_presets(passed)
        for rule in passed.values():
            rule._check_param_functions()

        # parameters for a class that no rule has and that the Snakefile does not know either: most
        # likely a typo, which would go unnoticed. A class that the Snakefile imports but does not
        # use in this configuration (e.g. a rule only some variants have) is no typo: no warning
        classes = {c for obj in passed.values() for c in _param_classes(obj)}
        classes |= {o.__name__ for o in namespace.values() if isinstance(o, type) and issubclass(o, SnakeRule)}
        unknown = [c for c in self.config_params if c not in classes]
        if unknown and getattr(namespace.get('workflow'), 'is_main_process', True):
            import difflib
            for c in unknown:
                close = difflib.get_close_matches(c, classes, n=1)
                hint = f"; did you mean {close[0]}?" if close else ''
                print(f"Warning: the config has parameters for {c}, but no rule of this pipeline has "
                      f"that class{hint}", file=sys.stderr)

        return passed


    def _check_presets(self, rules):
        """Every rule or class a preset names must exist, and the presets of a variant must not
        set the same parameter of a rule to different values."""
        names = {r.name for r in rules.values()} | {c for r in rules.values() for c in _param_classes(r)}
        for preset, settings in self.presets.items():
            for target in settings:
                if target not in names:
                    raise ValueError(f"presets.{preset} sets parameters of {target}, which is neither a rule "
                                     f"nor a rule class of this pipeline")
        for value in self.variant_values:
            presets = [] if value == BASE_VARIANT else value.split(JOIN)
            for rule in rules.values():
                for key, fn in rule._snake_params.items():
                    if getattr(fn, '__name__', '') != 'presets':
                        continue
                    table = fn.__defaults__[0]
                    set_by = {v: table[v] for v in presets if v in table}
                    if len({repr(x) for x in set_by.values()}) > 1:
                        raise ValueError(
                            f"variant {value}: the presets {', '.join(set_by)} set {rule.name}.{key} to "
                            f"different values ({', '.join(f'{v}: {x!r}' for v, x in set_by.items())})")


    def _preset_job(self, rule, own):
        """The wildcards of the job that a job of a variant is: with only the variant's presets that
        change this job's rule, or a job it depends on within the same variant. The other presets
        make no difference to its result, so the job is shared with the variants that differ only
        in those."""
        key = (id(rule), tuple(sorted((k, str(v)) for k, v in own.items())))
        if key not in self._preset_memo:
            relevant = self._relevant_presets(rule, own)
            value = JOIN.join(sorted(relevant, key=self.preset_order.get)) or BASE_VARIANT
            self._preset_memo[key] = {**own, PRESETS: value}
        return self._preset_memo[key]


    def _relevant_presets(self, rule, own):
        """The presets of a job's variant that change its rule, or a job it depends on in the same
        variant. All of them if that cannot be determined yet (an input function that waits for a
        checkpoint)."""
        variant = str(own[PRESETS])
        presets = set() if variant == BASE_VARIANT else set(variant.split(JOIN))
        key = ('relevant', id(rule), tuple(sorted((k, str(v)) for k, v in own.items())))
        if key in self._preset_memo:
            return self._preset_memo[key]
        self._preset_memo[key] = presets  # while computing
        relevant = presets & getattr(rule, '_preset_changes', set())
        wildcards = _Wildcards(own)
        for val in rule.inputs.values():
            try:
                if _is_input_function(val):
                    val = _dynamic(val, wildcards)
                if isinstance(val, _ParamInput):
                    val = rule._param_input_value(val, wildcards)
                if not isinstance(val, OutputPromise):
                    continue
                source = val.rule_or_loop
                if isinstance(source, LoopPromise):
                    if PRESETS in (source._known_wildcards() or set()):
                        continue  # a loop over variants: its jobs have their own presets
                    upstream = [(source.rule, wc) for wc in source.members(own)]
                else:
                    upstream = [(source, own)]
            except Exception:
                self._preset_memo[key] = presets
                return presets
            for up_rule, wc in upstream:
                wc = _as_dict(wc)
                raw = {k: wc[k] for k in up_rule._wildcard_names() if k in wc}
                if str(raw.get(PRESETS)) != variant:
                    continue  # a loop over the variants: those jobs have their own
                relevant |= self._relevant_presets(up_rule, raw)
        self._preset_memo[key] = relevant
        return relevant


    def _check_writable_folders(self):
        """The folders that every run writes in must be writable: Snakemake's own folder, the stamps,
        the log folder and the results folder. Checked when the Snakefile is loaded, so that a
        colleague's files that block the run are reported in the console."""
        blocked = []
        for folder in ['.snakemake', STAMP_DIR, self.pathvars.get('logs'), self.pathvars.get('results')]:
            if op.isdir(folder):
                if not os.access(folder, os.W_OK | os.X_OK):
                    blocked.append(op.abspath(folder))
            else:
                blocked += blocked_paths(folder)
        if blocked:
            raise PermissionError(permission_advice(blocked, 'The pipeline cannot run here, because'))


    def _sync_job_states(self):
        """Derive Snakemake's stamp files from the state of this pipeline's job files.

        Walks the pipeline from every rule without wildcards (the potential targets) down through
        set_input()/get_output(), job by job with the right wildcards, and checks each job's file:

        - outdated: no job file (never run, or deleted by the user); .stale; .error (if
          retry_failed); or any upstream job is outdated
        - up to date: .log, and .error if not retry_failed

        Outdated jobs lose their stamp, and so does everything downstream of them up to the target,
        so Snakemake reruns exactly those jobs. Up-to-date jobs get their stamp back if it is
        missing (e.g. after .snakemake/ was deleted), with the log file's modification time.
        A .running file is renamed to .stale, since no job can be running at this point.

        Only files of this pipeline's jobs are looked at, so the log folder may contain other
        files. The result only depends on the job files, so a dry run followed by a real run gives
        the same plan. Code changes deliberately do not trigger reruns: after fixing a bug, only
        the failed jobs (and what depends on them) run again.

        Only done in the main Snakemake process, before the DAG is built, and not while another
        Snakemake process is working in this directory.
        """
        if not self.is_main_process or _read_only:
            return
        locks = op.join('.snakemake', 'locks')
        if op.isdir(locks) and os.listdir(locks):
            return  # another Snakemake process is active: leave everything as it is

        # the stamps as they are now: visiting a job may remove its stamp, and a loop over a
        # checkpoint that cannot be expanded finds its jobs by their log files and stamps
        self._stamp_snapshot = {rule.name: rule._stamped_jobs() for rule in self.rules.values()}
        outdated = {}  # log path -> bool, for every job visited
        blocked = {}   # log path -> folders that stop that job from running
        blocked_maybe = {}  # the same, for jobs that are up to date

        owners = {}  # log file or result folder -> the job that uses it

        def check_unique(path, what, rule, wildcards):
            job = (rule.name, tuple(sorted(wildcards.items())))
            other = owners.setdefault(path, job)
            if other != job:
                describe = lambda j: f"rule '{j[0]}'" + (f" with {dict(j[1])}" if j[1] else '')
                raise ValueError(f"Two jobs would use the same {what} {path}: {describe(other)} and "
                                 f"{describe(job)}. Change result_template or log_template so that "
                                 f"their names differ.")

        def visit(rule, wildcards):
            if rule._reused(wildcards):
                return False  # another pipeline's job: never changed here, and up to that pipeline
            log = rule.log_path(wildcards)
            check_unique(log, 'log file', rule, wildcards)
            check_unique(rule.result_path(wildcards), 'result folder or prefix', rule, wildcards)
            if log in outdated:
                return outdated[log]
            outdated[log] = False  # guards against cycles

            state_file = job_state_file(log, JOB_STATES)
            if state_file and replace_inner_extension(state_file, '.queued') == state_file:
                # left over from a run that was stopped before this job started
                if os.path.getsize(state_file) == 0:
                    os.remove(state_file)  # never ran
                    state_file = None
                else:
                    with open(state_file, 'at') as fp:
                        fp.write('The run was stopped before this job started again.\n')
                    stale = replace_inner_extension(log, '.stale')
                    os.replace(state_file, stale)
                    state_file = stale
            if state_file and replace_inner_extension(state_file, '.running') == state_file:
                with open(state_file, 'at') as fp:
                    fp.write('Job was interrupted (found .running while Snakemake was not active).\n')
                stale = replace_inner_extension(log, '.stale')
                os.replace(state_file, stale)
                state_file = stale
            state = next((st for st in JOB_STATES
                          if state_file and replace_inner_extension(state_file, st) == state_file), None)

            is_outdated = state is None or state == '.stale' or (state == '.error' and self.retry_failed)
            for up_rule, up_wildcards in self._upstream_jobs(rule, wildcards):
                if visit(up_rule, up_wildcards):
                    is_outdated = True
            outdated[log] = is_outdated

            stamp = rule._stamp_path(wildcards)
            # a job that runs replaces its log and stamp, and removes its previous outputs: for a job
            # that will run, check all of its folders; for the others (which may still rerun, e.g.
            # after a parameter change) only the quick checks
            result = rule.result_path(wildcards)
            paths = blocked_paths(log) + blocked_paths(stamp)
            paths += blocked_paths(result[:-1]) if result.endswith('*') else \
                blocked_paths(result, contents=is_outdated)
            if paths:
                (blocked if is_outdated else blocked_maybe).setdefault(log, paths)
                return is_outdated
            if is_outdated:
                if op.exists(stamp):
                    os.remove(stamp)
            elif not op.exists(stamp):
                os.makedirs(op.dirname(stamp), exist_ok=True)
                with open(stamp, 'wt') as fp:
                    fp.write(f'{state_file}\n(recreated)\n')
                t = os.stat(state_file).st_mtime
                os.utime(stamp, (t, t))
            return is_outdated

        self.syncing = True  # lets JobResult.from_checkpoint() read a finished checkpoint now
        try:
            for rule in self.rules.values():
                if not rule._wildcard_names():
                    visit(rule, {})
        finally:
            self.syncing = False

        def jobs(logs):
            return ', '.join(op.basename(log) for log in list(logs)[:5]) + (
                f' ... ({len(logs)} jobs)' if len(logs) > 5 else '')
        if blocked:
            raise PermissionError(permission_advice(
                [p for paths in blocked.values() for p in paths],
                f'Jobs that need to run ({jobs(blocked)}) cannot replace the files of their previous run, because'))
        if blocked_maybe:
            print('Warning: ' + permission_advice(
                [p for paths in blocked_maybe.values() for p in paths],
                f'Jobs that are up to date ({jobs(blocked_maybe)}) cannot run again (e.g. after a parameter '
                f'change, or with -R), and Snakemake would stop with "Write-protected output files", because'),
                file=sys.stderr)


    def _upstream_jobs(self, rule, wildcards):
        """(rule, wildcards) of the jobs that the job (rule, wildcards) takes input from.

        A loop whose items cannot be determined while the Snakefile is loaded (it depends on a
        checkpoint, which Snakemake only resolves later) yields the existing jobs of the looped
        rule, found by their file names, whose wildcards agree with this job's wildcards."""
        for val in rule.inputs.values():
            if _is_input_function(val):
                try:
                    # an input function may choose a connection per job; it expects wildcards
                    # with attribute access, like Snakemake gives them
                    val = _dynamic(val, _Wildcards(wildcards))
                except Exception:
                    continue  # e.g. depends on a checkpoint that has not run yet
            if isinstance(val, _ParamInput):
                try:
                    val = rule._param_input_value(val, _Wildcards(wildcards))
                except Exception:
                    val = None  # the job will fail, and does not wait for any job
            if not isinstance(val, OutputPromise):
                continue
            source = val.rule_or_loop
            if isinstance(source, LoopPromise):
                try:
                    members = source.members(wildcards)
                except Exception:
                    members = source.rule._existing_jobs(wildcards)
                for wc in members:
                    yield source.rule, self._wildcards_for(source.rule, wc)
            else:
                yield source, self._wildcards_for(source, wildcards)


    @staticmethod
    def _wildcards_for(rule, wildcards):
        return rule._own_wildcards(wildcards)


    def _register_onstart(self, workflow):
        """Mark the jobs of this run as .queued when Snakemake starts executing, keeping any
        onstart handler defined in the Snakefile. Not called for dry runs."""
        previous = getattr(workflow, '_onstart', None)

        def onstart(log):
            # from here on, errors go to the jobs' log files instead of stopping Snakemake
            self.execution_started = True
            try:
                dag = workflow.dag
                self._mark_queued(dag.needrun_jobs())
                # jobs that become known after a checkpoint has run are added in
                # dag.update_checkpoint_dependencies(); mark those too
                original = dag.update_checkpoint_dependencies

                async def update_checkpoint_dependencies(jobs=None):
                    updated = await original(jobs)
                    if updated:
                        try:
                            self._mark_queued(dag.needrun_jobs(), only_new=True)
                        except Exception as e:
                            print(f'Warning: could not mark queued jobs: {e}', file=sys.stderr)
                    return updated

                dag.update_checkpoint_dependencies = update_checkpoint_dependencies
            except Exception as e:  # the dashboard must never stop the run
                print(f'Warning: could not mark queued jobs: {e}', file=sys.stderr)
            if previous is not None:
                previous(log)

        workflow.onstart(onstart)


    def _mark_queued(self, jobs, only_new=False):
        """One .queued file per job that Snakemake is about to run: empty for a job that never ran,
        otherwise the job's current file (.log, .error, .stale) renamed, with a note appended.
        With only_new (while jobs are already running), only jobs without any file are marked."""
        now = datetime.now()
        for job in jobs:
            rule = self.rules.get(job.rule.name)
            if rule is None:
                continue  # not a snakeplusplus rule
            log = rule.log_path(rule._own_wildcards(job.wildcards_dict))
            queued = replace_inner_extension(log, '.queued')
            if only_new:
                if job_state_file(log, JOB_STATES) is None:
                    os.makedirs(op.dirname(queued) or '.', exist_ok=True)
                    open(queued, 'w').close()
                continue
            if job_state_file(log, ('.running',)):
                continue
            current = job_state_file(log, ('.log', '.error', '.stale'))
            os.makedirs(op.dirname(queued) or '.', exist_ok=True)
            if current:
                with open(current, 'at') as fp:
                    fp.write(f'\nQueued to run again at {now}.\n')
                os.replace(current, queued)
            elif not op.exists(queued):
                open(queued, 'w').close()


    def build(self,namespace,inject_rule,checkpoint_magic,verbose=False):
        """
        Build the snakemake pipeline from all rules present in namespace (typically locals() in snakefile)
        """
        self.rules = self._collect_rules(namespace)
        _check_rule_names(self.rules)

        workflow = namespace.get('workflow')
        self.linemaps = getattr(workflow, 'linemaps', None)
        self.checkpoints = namespace.get('checkpoints')
        # the cores Snakemake was given (-c); without -c (e.g. a dry run), all cores of this machine
        try:
            self.cores = workflow.cores
        except Exception:
            self.cores = None
        if not self.cores:
            from snakemake.utils import available_cpu_count
            self.cores = available_cpu_count()
        # Snakemake parses the Snakefile again for every job; only be verbose in the main process.
        self.is_main_process = getattr(workflow, 'is_main_process', True)
        verbose = verbose and self.is_main_process

        if self.check_names and self.is_main_process:
            _check_undefined_names(self.rules.values(), self.linemaps)
        if self.is_main_process and not _read_only and workflow is not None:
            _check_conda_enabled(self.rules, workflow)

        if self.is_main_process and not _read_only:
            self._check_writable_folders()

        # the default target (for `snakemake` without target name): like in Snakemake, the first
        # target in the Snakefile; without target(), the first rule without wildcards
        targets = sorted((c for c in self.rules.values() if isinstance(c, TargetRule)),
                         key=lambda c: getattr(c, '_target_order', -1))
        targets += [c for c in self.rules.values() if not c._wildcard_names()]
        if not targets:
            raise RuntimeError(f'None of the {len(self.rules)} rules can be a target, because they all have '
                               f'wildcards. Define one with snakeplusplus.target(), e.g. '
                               f'everything = target(myrule.foreach(...))')
        target = targets[0]

        for c in self.rules.values():
            c.default_target = c is target

        if verbose:
            print('Target rule:',target.name)

        if workflow is not None and self.is_main_process:
            self._register_onstart(workflow)

        # inject all available rules
        for rule in self.rules.values():
            r = rule._as_snake(checkpoint_magic)
            if verbose:
                print('Injecting rule\n',json.dumps(vars(r),indent=2,default=str))
            inject_rule(r)

        # after the rules exist in Snakemake, so that loop functions can read a checkpoint that
        # has run (`checkpoints.<name>` only exists from here on)
        self._sync_job_states()


def _apply_umask_to_snakemake_folder(umask):
    """Snakemake creates .snakemake/ and its first subfolders before the Snakefile is loaded, so
    with the umask of the person who runs it. Give those folders the permissions that `umask`
    allows (only adding, never removing), if they are ours; not recursively, since the folders
    that snakeplusplus and the jobs create later get the umask anyway."""
    wanted = 0o777 & ~umask
    folders = ['.snakemake']
    if op.isdir('.snakemake'):
        folders += [e.path for e in os.scandir('.snakemake') if e.is_dir(follow_symlinks=False)]
    for folder in folders:
        try:
            st = os.stat(folder)
            if st.st_uid == os.geteuid() and (st.st_mode & wanted) != wanted:
                os.chmod(folder, (st.st_mode & 0o7777) | wanted)
        except OSError:
            pass  # the load-time check reports what remains a problem


# settings of snakeplusplus itself, see configure(options=...)
_OPTIONS = {'diagram': True, 'timeline': True}


def configure(pathvars,config_params=None,env=None,retry_failed=True,check_names=True,umask=None,options=None,
              variants=None,presets=None):
    """Set up snakeplusplus; call it in the Snakefile before the rules are created.

    Args:
        pathvars: Snakemake's `workflow.pathvars`, with at least `logs` (the folder for the log
            files) and `results` (under which each job gets its result folder).
        config_params: Parameters per rule class, e.g. from Snakemake's config:
            `{'Denoise': {'extent': 7}}`. A class's parameters also apply to its subclasses; an
            entry for a subclass wins. Parameters given to a rule's constructor take priority.
        retry_failed: Run jobs again that failed in a previous run (that have an `.error` file).
        check_names: Report names that the rules' methods use but that are not defined, e.g. a
            missing import, when the Snakefile is loaded instead of when the job runs.
        umask: The umask for everything the pipeline creates, e.g. `0o002` so that the group can
            write it too, and colleagues can continue the pipeline. It applies to the jobs and the
            tools they run, whatever the umask of the person who runs the pipeline. Default: that
            person's own umask.
        presets: Named collections of settings, usually `config.get('presets')`:
            `{'legacy': {'PrepRoute': {'route': 'legacy'}}, 'dn': {'dwi_denoise': {'extent': 7}}}`.
            A preset names rules or rule classes, a class applying to its subclasses too. A
            preset's setting wins over everything else; within a preset, a rule's name wins over
            its class, and a class over its parent classes.
        variants: The versions of the pipeline to run, usually `config.get('variants')`: a list of
            combinations of presets, e.g. `[[], 'legacy', ['legacy', 'dn']]`, `[]` being the base
            variant. A target runs them all. A job carries the presets that change it or a job it
            depends on, joined with '+': the suffix of its result folder and log name, e.g.
            `slant(legacy)`; it is shared by the variants that differ only in other presets (see
            the how-to page "Compare pipeline variants").
        options: Settings of snakeplusplus itself, e.g. from a `snakeplusplus:` section in the
            config: `diagram` and `timeline` (both True by default) let each target write a
            diagram and a timeline of its jobs into its result folder when it finishes.

    Example:
        ```python
        pathvars:
            logs = 'logs',
            results = 'results'

        snakeplusplus.configure(workflow.pathvars, config.get('params'))
        ```
    """
    global _builder
    if umask is not None:
        if isinstance(umask, bool) or not isinstance(umask, int) or not 0 <= umask <= 0o777:
            raise ValueError(f"configure(): umask must be a number like 0o002 (octal), got {umask!r}")
        os.umask(umask)  # inherited by the job processes and the tools they run
        _apply_umask_to_snakemake_folder(umask)
    missing = [name for name in ('logs', 'results') if not pathvars.get(name)]
    if missing:
        raise ValueError(f"configure(): pathvars needs {' and '.join(repr(m) for m in missing)}: the folder "
                         f"for the log files and the folder under which jobs get their result folders, "
                         f"e.g. configure(dict(logs='logs', results='results')) or, with a pathvars: "
                         f"section in the Snakefile, configure(workflow.pathvars)")
    # before the Snakefile reads anything relative to the working directory, e.g. a sample sheet
    workflow = sys._getframe(1).f_globals.get('workflow')  # configure() is called in the Snakefile
    if workflow is not None and getattr(workflow, 'is_main_process', True) and not _read_only:
        _check_working_directory(workflow, pathvars)
    options = dict(options or {})
    unknown = sorted(set(options) - set(_OPTIONS))
    if unknown:
        raise ValueError(f"configure(): unknown option(s) {', '.join(unknown)}; the options are: "
                         + ', '.join(f'{k} (default {v})' for k, v in _OPTIONS.items()))
    for k, v in options.items():
        if isinstance(v, str) and v.lower() in ('true', 'false'):
            options[k] = v.lower() == 'true'  # e.g. from snakemake --config on the command line
        elif not isinstance(v, bool):
            raise ValueError(f"configure(): option {k} must be true or false, got {v!r}")
    if isinstance(variants, dict):
        raise ValueError("configure(): variants are combinations of presets now, e.g. presets: {legacy: "
                         "{PrepRoute: {route: legacy}}} and variants: [[], legacy]; dimension wildcards in "
                         "result templates are not needed any more (see the how-to page 'Compare pipeline "
                         "variants')")
    if presets is not None or variants is not None:
        presets, variant_values = _parse_presets(presets or {}, variants if variants is not None else [[]])
    _builder = PipelineBuilder(pathvars,config_params or {},env or {},retry_failed,check_names)
    _builder.options = {**_OPTIONS, **options}
    if presets is not None:
        _builder.preset_mode = True
        _builder.presets = presets
        _builder.preset_order = {v: i for i, v in enumerate(presets)}
        _builder.variant_values = variant_values


PRESETS = 'presets'    # the implicit wildcard of every rule when the config has presets
BASE_VARIANT = '_'     # its value for the base variant: no suffix in result folders and log names
JOIN = '+'             # between the presets in its value, e.g. route_c+strong: Snakemake splits its
                       # --target-jobs at ',', so that cannot be in a wildcard value


def _presets_suffix(value):
    """What the presets a job carries add to its rule's name in its result folder and log name:
    nothing for the base variant, e.g. `(route_c+strong_b)` otherwise."""
    return '' if value in (None, BASE_VARIANT) else f'({value})'


def _parse_presets(presets, variants):
    """Presets as named collections of settings, `{name: {rule or class: {parameter: value}}}`, and
    variants as a list of combinations of presets (a name, a list of names, or empty for the base
    variant). Returns the presets, and the variants as values of the wildcard `presets`: the
    preset names in the order of the config, joined with '+', or '_' for the base variant."""
    presets = dict(presets or {})
    for name, settings in presets.items():
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', str(name)):
            raise ValueError(f"configure(): preset name {name!r}: use letters, digits and _ . -, starting "
                             f"with a letter or digit")
        if not isinstance(settings, dict) or not settings or \
                not all(isinstance(k, str) and isinstance(v, dict) and v for k, v in settings.items()):
            raise ValueError(f"configure(): presets.{name} must map rules or rule classes to the parameters "
                             f"it sets, e.g. {{'Eddy': {{'repol': True}}}} or {{'eddy': {{'repol': True}}}}")
    order = {v: i for i, v in enumerate(presets)}
    if not isinstance(variants, (list, tuple)):
        raise ValueError("configure(): with presets, variants must be a list; each variant is a preset, a "
                         "list of presets, or empty ([]) for the base variant")
    values = []
    for entry in variants:
        names = [] if entry in (None, '', []) else [entry] if isinstance(entry, str) else list(entry)
        unknown = [n for n in names if n not in presets]
        if unknown:
            raise ValueError(f"configure(): variant {entry!r}: {', '.join(map(str, unknown))} is not a preset; "
                             f"the presets are: {', '.join(presets) or 'none'}")
        value = JOIN.join(sorted(set(names), key=order.get)) or BASE_VARIANT
        if value not in values:
            values.append(value)
    return presets, values


def target(*rules_or_loops, name=None):
    """A named target that runs all given rules and loops, e.g.

        preprocessing = target(preproc.foreach(all_subjects))
        everything = target(tckgen.foreach(all_subjects), report)

    and then `snakemake preprocessing`. The name of the variable is the name of the target. The
    first target in the Snakefile is the default target, used when Snakemake gets no target name.
    A rule without wildcards is a target by itself; a rule with wildcards needs foreach().

    Targets made in a loop, e.g. one per cohort in the config, get their name from `name`:

        for cohort, subjects in config['cohorts'].items():
            target(tckgen.foreach(subject=subjects), name=f'cohort_{cohort}')

    Such a target needs no variable; if it is also stored in one, `name` is its name.
    """
    if name is not None:
        if not isinstance(name, str) or not name.isidentifier() or keyword.iskeyword(name):
            raise ValueError(f"target(name={name!r}): a target name must be a valid Python name, "
                             f"e.g. 'cohort_A': letters, digits and _, not starting with a digit")
    if not rules_or_loops:
        raise TypeError("target() needs at least one rule or loop")
    inputs = {}
    builder = _builder
    if builder is not None and builder.preset_mode:  # a target runs all variants
        rules_or_loops = [_for_all_variants(item, builder.variant_values) for item in rules_or_loops]
    for i, item in enumerate(rules_or_loops):
        rule = item.rule_or_loop if isinstance(item, OutputPromise) else item
        if isinstance(rule, LoopPromise):
            rule, given = rule.rule, rule._known_wildcards()
        elif isinstance(rule, SnakeRule):
            given = set()
        else:
            raise TypeError(f"target() expects rules or loops (rule.foreach(...)), got {type(item).__name__}")
        missing = set(rule._wildcard_names()) - given if given is not None else set()
        if missing:
            missing = ', '.join('{' + w + '}' for w in sorted(missing))
            hint = 'foreach(...)' if isinstance(item, SnakeRule) else 'foreach(...) with these wildcards'
            raise ValueError(f"target(): rule {type(rule).__name__} has wildcards {missing}; use {hint}")
        inputs[f'_{i}'] = item
    result = TargetRule().set_input(**inputs)
    result._target_order = next(_target_counter)  # the default target is the first one made
    if name is not None:
        builder = _get_builder()
        if name in builder.named_targets:
            raise ValueError(f"target(name={name!r}): there is already a target with this name")
        result._target_name = name
        builder.named_targets[name] = result
    return result


_target_counter = itertools.count()


def _for_all_variants(item, values):
    """A rule or loop in a target, looped over the variants unless it chooses them itself."""
    if isinstance(item, TargetRule):
        return item
    if isinstance(item, SnakeRule):
        return LoopPromise(item).foreach(**{PRESETS: list(values)})
    if isinstance(item, LoopPromise) and PRESETS not in (item._known_wildcards() or set()):
        return item.foreach(**{PRESETS: list(values)})
    return item


def build(namespace,verbose=False):
    """Turn all rules and targets of the Snakefile into Snakemake rules; the last line of a Snakefile.

    Each rule gets the name of its variable. Call it from the Snakefile itself, not from an
    included file, as `snakeplusplus.build(locals())`.

    Args:
        namespace: The Snakefile's `locals()`.
        verbose: Print the target and the Snakemake rules that are created.
    """
    workflow = namespace.get('workflow')
    if workflow is None and 'inject_rule' not in namespace:
        raise RuntimeError("build() must be called from a Snakefile, as snakeplusplus.build(locals())")
    # Include it per workflow: Snakemake runs all Snakefiles of a process in one namespace, so
    # inject_rule() can be left there by an earlier workflow, which this one has no line map for
    if workflow is not None and SNAKEFILE not in (getattr(workflow, 'linemaps', None) or {}):
        workflow.include(SNAKEFILE)  # defines inject_rule() and checkpoint_magic() in the namespace
    inject_rule = namespace['inject_rule']
    checkpoint_magic = namespace['checkpoint_magic']
    builder = _get_builder()
    builder.build(namespace,inject_rule,checkpoint_magic,verbose)
