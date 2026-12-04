import os
import sys
from os import path as op
from datetime import datetime
import traceback
import subprocess
import re
import json
import time
import tempfile
import shutil
from pathlib import Path
import shlex
import linecache

__all__ = ['JobMonitor', 'JobResult', 'JobError', 'UpstreamFailedError', 'CommandFailedError', 'format_command', 'escape_fences', 'replace_inner_extension', 'params_to_json', 'job_identity_json', 'read_log_header', 'previous_run',
           'JOB_STATES', 'job_state_file']


class JobError(RuntimeError):
    """A job failed, with a message that says it all: it is logged without Python traceback.

    - Raise it in `run()` to fail a job with a clear message, e.g. `raise JobError('no b-values')`.
    - A downstream rule receives a failed job's output as JobError, with the error message of
      that job, but only for inputs whose InputModel type admits it, e.g.
      `tracts: list[Path | JobError]`. For other inputs, the downstream job fails as well.
    """
    @classmethod
    def __get_pydantic_core_schema__(cls, source_type, handler):
        # an isinstance check: lets JobError be used as a field type in pydantic models
        from pydantic_core import core_schema
        return core_schema.is_instance_schema(cls)

    @classmethod
    def _from_log(cls, log_file):
        """JobError of a failed job (log_file is its `.log` name), or None if it did not fail."""
        errors = read_errors(log_file)
        if errors is None:
            return None
        name = op.basename(replace_inner_extension(log_file, '.error'))
        errors = errors.rstrip('\n')
        if name not in errors:
            errors += f'\n(log-file: {name})'
        return cls(errors)


class UpstreamFailedError(JobError):
    """Raised inside a job when a job it depends on has failed."""


# Replaces extension, but keeps extra extension if equal to `outer_ext`.
# Returns file with new extension.
def replace_inner_extension(fname,new_ext,outer_ext='.md'):
    noext,ext = op.splitext(fname)
    has_outer = (ext==outer_ext)
    if has_outer:
        noext,ext = op.splitext(noext)
    return noext+new_ext+(outer_ext if has_outer else '')


# One file per job, whose extension shows the state of the job:
#   .queued   job will run in the current Snakemake run (empty if it never ran before;
#             otherwise the log of the previous run, with a note appended)
#   .running  job is running (or was killed without cleaning up)
#   .log      job completed successfully
#   .error    job completed with errors
#   .stale    job was cancelled (Ctrl-C), or found `.running` while no Snakemake process was active
JOB_STATES = ('.queued', '.running', '.log', '.error', '.stale')


# Returns the existing state file of a job (log_file is the `.log` name), or None.
def job_state_file(log_file, states=('.log', '.error')):
    for state in states:
        f = replace_inner_extension(log_file, state)
        if op.isfile(f):
            return f
    return None


# Snakemake does not track the log files themselves (their name changes with the job state),
# but an invisible stamp file per job, under .snakemake/ in the working directory, at
# STAMP_DIR/<rule>/<wildcard values>/job (see SnakeRule._stamp_path).
STAMP_DIR = op.join('.snakemake', 'snakeplusplus', 'stamps')


class CommandFailedError(JobError):
    """Raised by JobMonitor.run when a command exits with a nonzero code. Unlike other JobErrors,
    it is logged with the place in the user's code where the command was started."""


_PACKAGE_DIR = op.dirname(op.abspath(__file__))


_CLOSING_FENCE = re.compile(r'^( {0,3}`{3,}[ \t]*)$', re.MULTILINE)

def escape_fences(text):
    """Indent lines that would close a Markdown code block (only backticks, at least three),
    so that a command's output cannot end the code block it is written in."""
    return _CLOSING_FENCE.sub(r'    \1', text)


def format_elapsed(td):
    """A timedelta as h:mm:ss, without fractions of seconds."""
    return str(td).split('.')[0]


def blocked_paths(path, contents=False):
    """Folders that stop the current user from creating, replacing or removing `path`: its folder
    (or the nearest one that exists) must be writable. With `contents`, also every folder inside
    `path`, for removing what is in it. Returns a list of folders, empty if nothing is blocked."""
    blocked = []
    parent = op.dirname(op.abspath(path.rstrip(op.sep) or path))
    while parent and not op.exists(parent):
        parent = op.dirname(parent)
    if parent and not os.access(parent, os.W_OK | os.X_OK):
        blocked.append(parent)
    elif op.isfile(path) and not os.access(path, os.W_OK):
        blocked.append(op.abspath(path))  # e.g. a tool that writes into an existing file
    if contents and op.isdir(path) and not op.islink(path):
        for root, dirs, _ in os.walk(path):
            if not os.access(root, os.W_OK | os.X_OK):
                blocked.append(op.abspath(root))
                dirs[:] = []  # its subfolders cannot be emptied anyway
            dirs[:] = [d for d in dirs if not op.islink(op.join(root, d))]
    return blocked


def _owner_text(path):
    import pwd, grp, stat
    st = os.stat(path)
    try:
        owner = pwd.getpwuid(st.st_uid).pw_name
    except KeyError:
        owner = str(st.st_uid)
    try:
        group = grp.getgrgid(st.st_gid).gr_name
    except KeyError:
        group = str(st.st_gid)
    return owner, group, st.st_gid, stat.filemode(st.st_mode)


def permission_advice(paths, intro):
    """A message for folders (or files) the current user cannot write: who owns them, and what to do."""
    import getpass
    me = getpass.getuser()
    my_groups = set(os.getgroups()) | {os.getegid()}
    paths = list(dict.fromkeys(paths))
    shown = paths[:10]
    show = lambda p: op.relpath(p) + (op.sep if op.isdir(p) else '')
    width = max(len(show(p)) for p in shown)
    lines = []
    for p in shown:
        owner, group, _, mode = _owner_text(p)
        lines.append(f"  {show(p).ljust(width)}  owner {owner}, group {group}, {mode}")
    if len(paths) > len(shown):
        lines.append(f"  ... ({len(paths)} in total)")
    infos = [_owner_text(p) for p in paths]
    owners = sorted({info[0] for info in infos})
    foreign_group = any(info[2] not in my_groups for info in infos)
    # the commands work on the pipeline's top folders (.snakemake, logs, results), which cover all
    tops = []
    for p in paths:
        rel = op.relpath(p)
        top = rel if rel.startswith('..') else rel.split(op.sep)[0]
        if top not in tops:
            tops.append(top)
    names = ' '.join(tops)
    advice = [f"{intro} you ({me}) cannot write in:", *lines]
    if owners == [me]:
        advice.append(f"They are yours, but not writable; fix it with: chmod -R u+w {names}")
    else:
        others = [o for o in owners if o != me]
        advice.append(f"Ask {', '.join(others)} to make their files writable for a group you share, e.g.:")
        for o in others:
            advice.append(f"  find {names} -user {o} -exec chmod g+w {{}} +      (run by {o})")
        if foreign_group:
            advice.append(f"  find {names} -user <owner> -exec chgrp <a group you are both in> {{}} +"
                          f"      (you are not in their group)")
        advice.append("To prevent this, use configure(..., umask=0o002) in the Snakefile, and set the "
                      "setgid bit on the pipeline's folders (chmod g+s) so that new files get their group.")
    return '\n'.join(advice)


def _check_extra_env(extra_env):
    """`extra_env` of job.run() and job.shell(), checked: names as strings, values as strings or None."""
    if not extra_env:
        return {}
    if not isinstance(extra_env, dict):
        raise TypeError(f"extra_env must be a dict of variable names and values, got {type(extra_env).__name__}")
    checked = {}
    for k, v in extra_env.items():
        if not isinstance(k, str) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', k):
            raise ValueError(f"extra_env: {k!r} is not a valid name for an environment variable")
        checked[k] = None if v is None else str(v)
    return checked


def _extra_env_text(extra):
    """How extra environment variables are shown in the log: ' (with A=1, B unset)'."""
    if not extra:
        return ''
    return ' (with ' + ', '.join(f'{k} unset' if v is None else f'{k}={shlex.quote(v)}'
                                 for k, v in extra.items()) + ')'


# Runs a command and writes its peak memory to a file. A process started by Python counts the
# memory of the Python process that started it in its own peak (on Linux, the high-water mark
# carries over the fork), so the command is started from this small process instead of from the
# job's: its peak is then the command's own, plus at most this launcher's ~10 MB.
_LAUNCHER = '''
import resource, signal, subprocess, sys
report, cmd = sys.argv[1], sys.argv[2:]
try:
    child = subprocess.Popen(cmd)
except OSError as e:
    print(f"{cmd[0]}: {e.strerror}", file=sys.stderr)
    sys.exit(127)
for sig in (signal.SIGTERM, signal.SIGINT):
    signal.signal(sig, lambda s, f: child.send_signal(s))
code = child.wait()
with open(report, "w") as f:
    f.write(str(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss))
sys.exit(code if code >= 0 else 128 - code)
'''


def _in_conda_env(env_address, cmd):
    """`cmd`, run in a conda environment as Snakemake's shell() runs a command in it: through
    bash, after sourcing conda's `activate` for that environment (Snakemake's Conda.shellcmd)."""
    from snakemake.deployment.conda import Conda
    return ['bash', '-c', Conda().shellcmd(env_address, 'exec "$@"'), 'bash', *[str(c) for c in cmd]]


def _measured(report, cmd):
    """`cmd`, started through the launcher that measures its peak memory."""
    return [sys.executable, '-I', '-S', '-c', _LAUNCHER, report, *cmd]


def _read_peak(report):
    """The peak memory in bytes that the launcher wrote, or None; removes the file."""
    try:
        with open(report) as f:
            return _maxrss_bytes(int(f.read().strip() or 0))
    except (OSError, ValueError):
        return None
    finally:
        try:
            os.remove(report)
        except OSError:
            pass


def _maxrss_bytes(maxrss):
    """ru_maxrss in bytes: it is in kilobytes on Linux, in bytes on macOS."""
    if not maxrss:
        return None
    return maxrss if sys.platform == 'darwin' else maxrss * 1024


def _job_memory_text(commands):
    """', peak memory 2.3 GB (commands), 231 MB (Python)' for the last line of a job: the highest
    peak of its commands, and that of the job's own Python process."""
    import resource
    python = _maxrss_bytes(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    parts = []
    if commands:
        parts.append(f'{format_memory(commands)} (commands)')
    if python:
        parts.append(f'{format_memory(python)} (Python)')
    return ', peak memory ' + ', '.join(parts) if parts else ''


def format_memory(n_bytes):
    """'331 MB', '2.3 GB': MB below 1 GB, otherwise GB with one decimal (units of 1024)."""
    mb = n_bytes / 1024 ** 2
    return f'{mb:.0f} MB' if mb < 1024 else f'{mb / 1024:.1f} GB'


def parse_memory(text):
    """Bytes from '331 MB' or '2.3 GB'."""
    value, unit = text.split()
    return float(value) * 1024 ** {'KB': 1, 'MB': 2, 'GB': 3, 'TB': 4}[unit]


def format_command(cmd):
    """A command as readable text: the program, then one argument per line, with an option and
    the one value that follows it on the same line. Arguments are quoted only where needed."""
    import shlex
    words = [shlex.quote(str(c)) for c in cmd]
    if not words:
        return ''
    def is_option(w):
        return len(w) > 1 and w[0] == '-' and (w[1].isalpha() or w[1] == '-')
    lines, current = [], None
    for w in words[1:]:
        if is_option(w) or current is None or not is_option(current[0]) or len(current) > 1:
            if current is not None:
                lines.append(' '.join(current))
            current = [w]
        else:
            current.append(w)
    if current is not None:
        lines.append(' '.join(current))
    return words[0] + ''.join('\n    ' + l for l in lines)


# Formats exceptions with remapping line-numbers the same way as snakemake does internally.
# Frames inside the snakeplusplus package are left out (unless all frames are), so that the
# traceback only shows the user's own code.
def format_exception_remapped(exc_type, exc_value, tb, linemaps=None, skip_internal=True):
    linemaps = linemaps or {}
    lines = []
    frames = traceback.extract_tb(tb)
    if skip_internal:
        own = [f for f in frames if not op.abspath(f.filename).startswith(_PACKAGE_DIR + op.sep)]
        frames = own or frames
    for frame in frames:
        lineno = frame.lineno
        file_map = linemaps.get(frame.filename)
        if file_map and lineno in file_map:
            lineno = file_map[lineno]
            text = linecache.getline(frame.filename, lineno).strip()
        else:
            text = frame.line
        lines.append(f'  File "{frame.filename}", line {lineno}, in {frame.name}\n    {text}\n')
    lines += traceback.format_exception_only(exc_type, exc_value)
    return lines


# Canonical single-line JSON of a parameter dict: keys sorted, so that the same
# parameters always give the same string (usable as identifier of the parameter set).
def params_to_json(params):
    return json.dumps(params, sort_keys=True, default=str, ensure_ascii=False)


# The fourth line of a log: the job's wildcards and parameters, as `[{wildcards}, {parameters}]`
# with sorted keys. Wildcards and parameters may have the same name, so they are kept apart.
def job_identity_json(wildcards, params):
    return params_to_json([dict(wildcards or {}), dict(params or {})])


_LOG_FIRST_LINE = re.compile(r'^"(\w+)(?:\((\w+)(?: v(\d+))?\)(?:<(.*)>)?)?" started at '
                             r'(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d), saving output to$')


def read_log_header(log_file):
    """What a job's log says about the job, without its Snakefile: a dict with `rule` and `cls`
    (the rule and class names; `cls` is None for a target), `code_version` (an int, or None),
    `started` (datetime),
    `prefix` (the result folder or prefix, as logged: relative to the pipeline's working directory,
    or absolute), `wildcards` and `params` (dicts, or None if the log does not say), `inputs` (the
    line that shows them, for people: a JSON text, or None), or None if the
    file is not a snakeplusplus log. Reads logs of earlier versions too, which logged only the
    parameters ('and using parameters'), and the wildcards in the first line only."""
    try:
        with open(log_file, encoding='utf-8', errors='replace') as fp:
            lines = [fp.readline().rstrip('\n') for _ in range(7)]
    except OSError:
        return None
    m = _LOG_FIRST_LINE.match(lines[0])
    if not m:
        return None
    header = dict(rule=m.group(1), cls=m.group(2), code_version=int(m.group(3)) if m.group(3) else None,
                  started=datetime.strptime(m.group(5), '%Y-%m-%d %H:%M:%S'),
                  prefix=from_logged_path(lines[1].rstrip('* ')), wildcards=None, params=None,
                  inputs=lines[6] if lines[4:6] == ['and inputs', '```json'] else None)
    try:
        if lines[2] == 'and using wildcards, parameters':
            header['wildcards'], header['params'] = json.loads(lines[3])
        elif lines[2] == 'and using parameters':
            header['params'] = json.loads(lines[3])
        elif lines[2] == '':
            header['params'] = {}
    except (ValueError, TypeError):
        pass
    if header['wildcards'] is None and m.group(4) is not None:
        # an earlier version: the wildcards only in the first line, as k=v,k=v
        pairs = [p.split('=') for p in m.group(4).split(',')]
        if all(len(p) == 2 for p in pairs):
            header['wildcards'] = dict(pairs)
    elif header['wildcards'] is None and m.group(2) is not None:
        header['wildcards'] = {}
    return header


# Builds the error message for a job that depends on failed jobs.
# `failed` is a list of (log_file, error_text) tuples, optionally with an input name as 3rd item.
def format_upstream_failures(job_name, failed):
    # group by upstream job, so that each upstream error is shown only once
    grouped = {}
    for dep, err, *label in failed:
        entry = grouped.setdefault(dep, [err, []])
        entry[1].extend(label)
    lines = [f'"{job_name}" did not run because {len(grouped)} job(s) it depends on failed:']
    for dep, (err, labels) in grouped.items():
        name = ', '.join(f"'{l}'" for l in labels)
        name = f'input {name}: ' if labels else ''
        lines.append(f'- {name}{op.splitext(dep)[0]}')
        lines.extend('    ' + l for l in str(err).rstrip('\n').splitlines())
    return '\n'.join(lines)


# Returns the error messages of a failed job (log_file is the `.log` name), or None if it did not fail.
def read_errors(log_file):
    error_file = replace_inner_extension(log_file, '.error')
    if not op.isfile(error_file):
        return None
    errors = JobResult(error_file)._errors
    return '\n'.join(errors) if errors else f'(see {error_file})'


# Paths in log files: a path inside the working directory (the pipeline folder, during a run) is
# written relative to it, e.g. results/sub-01/fit/; any other path is written as it is. Paths read
# from a log are taken as they are, so relative ones from the working directory. The logs stay
# valid when the pipeline folder moves.
_OLD_PATHVAR_REF = re.compile(r'<([a-z][a-z0-9_]*)>(/|$)')


def to_logged_path(path):
    """A path as it is written in a log: relative to the working directory if it lies inside it,
    otherwise unchanged. A trailing separator (a folder or a prefix) is kept."""
    if not isinstance(path, str) or not op.isabs(path):
        return path
    cwd = op.normpath(op.abspath(os.getcwd()))
    full = op.normpath(path)
    if full != cwd and not full.startswith(cwd.rstrip(op.sep) + op.sep):
        return path
    rel = op.relpath(full, cwd)
    return rel + (op.sep if path.endswith(op.sep) else '')


# In the output list of a log, a relative name is a file of the job's result folder (appended to
# its prefix). A file elsewhere, e.g. recorded with LoopOutput.add(), is written as ./ and its path
# relative to the working directory if it lies inside it, else in full.
_ELSEWHERE = '.' + op.sep


def to_logged_output(value):
    """A file name of the output list as it is written in a log: an own file (relative) as it is,
    without a leading ./ (which marks a file elsewhere); a full path as ./<path relative to the
    working directory> if it lies inside it, else as it is."""
    if not isinstance(value, str):
        return value
    if not op.isabs(value):
        while value.startswith(_ELSEWHERE):
            value = value[len(_ELSEWHERE):]
        return value
    rel = to_logged_path(value)
    return rel if op.isabs(rel) else _ELSEWHERE + rel


def is_elsewhere(value):
    """Whether a file name of the output list of a log is a file outside the job's result folder."""
    return isinstance(value, str) and (op.isabs(value) or value.startswith(_ELSEWHERE))


def from_logged_path(path):
    """A path read from a log, as it is; a path in the <name>/... notation of older versions is
    refused, rather than read as a folder of that name."""
    if isinstance(path, str) and path.startswith('<') and _OLD_PATHVAR_REF.match(path):
        raise ValueError(f'{path!r}: a log file in the <pathvar> notation of an older snakeplusplus; '
                         f'replace <name> by the folder of that pathvar, relative to the pipeline folder')
    return path


# The text of the output mapping per log file: {path: ((mtime_ns, size), text)}, see
# JobResult._load_mapping_from_log()
_MAPPING_TEXT = {}


def _read_mapping_text(log_file, block=65536):
    """The text of the output mapping at the end of a log file: from the last line that starts with
    '{' to the closing Markdown code fence, or None. Reads the file from the end in blocks."""
    with open(log_file, 'rb') as f:
        f.seek(0, os.SEEK_END)
        start = f.tell()
        tail = b''
        while True:
            read_from = max(0, start - block)
            f.seek(read_from)
            tail = f.read(start - read_from) + tail
            start = read_from
            # the last '{' at the start of a line; one at the very start of the block is only a
            # candidate if the block starts the file (otherwise the next round finds it)
            i = max(tail.rfind(b'\n{'), tail.rfind(b'\r{'))
            if i >= 0:
                tail = tail[i + 1:]
                break
            if start == 0:
                if not tail.startswith(b'{'):
                    return None
                break
            block *= 2
    json_str = tail.decode('ascii', errors='ignore').strip()
    if '```' in json_str:  # closing Markdown code fence, maybe followed by a note
        json_str = json_str[:json_str.rindex('```')]
    return json_str


# The previous run of a job, from its current file in any state (log_file is the `.log` name):
# (start time, result prefix, output mapping), or None if there is none or it cannot be read.
def previous_run(log_file):
    state_file = job_state_file(log_file, JOB_STATES)
    if state_file is None:
        return None
    try:
        with open(state_file, 'rt') as fp:
            m = re.search(r' started at (\d{4}-\d\d-\d\d \d\d:\d\d:\d\d), saving output to$', fp.readline().rstrip('\n'))
            prefix = from_logged_path(fp.readline().rstrip('\n'))
        if not m or not prefix:
            return None
        started = datetime.strptime(m[1], '%Y-%m-%d %H:%M:%S')
        result = JobResult.__new__(JobResult)
        result._log_file = state_file
        mapping = result._load_mapping_from_log() or {}
    except (OSError, ValueError):
        return None
    return started, prefix, mapping


class LoopOutput:
    """An output with several files from one job, declared as e.g.
    `tracts: JobLoop[Path] = Field('tract_{param}.tck')`, where `{param}` is a key within the job.
    In run(), `output.tracts(param=2)` gives the full path of one file, and records it. A tool that
    writes the files itself can get `output.tracts.prefix` or `output.tracts.pattern`; files that
    run() does not record are then found after the job by their names. `output.tracts.add(path,
    param=2)` records an existing file elsewhere, e.g. one that a checkpoint found.
    """
    def __init__(self, result, name, pattern, keys):
        self._result = result
        self._name = name
        self._pattern = pattern  # relative to the result prefix, with only the keys left as {key}
        self._keys = list(keys)
        self._files = []         # recorded in run(): (keys, file name relative to the result prefix)

    def add(self, path, **keys):
        """Record an existing file, e.g. found by a checkpoint, as the file for these keys: it is
        used where it is, and never removed by a rerun. Returns its full path."""
        keys = self._check_keys(keys)
        path = op.abspath(str(path))
        if not op.exists(path):
            raise FileNotFoundError(f"output '{self._name}': {path} does not exist")
        if (keys, path) not in self._files:
            self._files.append((keys, path))
        return Path(path)

    def _check_keys(self, keys):
        if set(keys) != set(self._keys):
            raise TypeError(f"output '{self._name}' needs the key(s) {', '.join(self._keys)}, "
                            f"got {', '.join(keys) or 'none'}")
        keys = {k: str(keys[k]) for k in self._keys}
        for k, v in keys.items():
            if not v or '/' in v:
                raise ValueError(f"output '{self._name}': key {k}={v!r} is not allowed (empty, or contains '/')")
        return keys

    def __call__(self, **keys):
        keys = self._check_keys(keys)
        name = self._pattern.format(**keys)
        if (keys, name) not in self._files:
            self._files.append((keys, name))
        return Path(self._result._resolve_value(name))

    @property
    def prefix(self):
        """The full path up to the first key, e.g. for a tool with an output prefix option."""
        return self._result._resolve_value(self._pattern.split('{', 1)[0])

    @property
    def pattern(self):
        """The full path with the keys as {key}."""
        self.prefix  # creates the folder
        return self._result._prefix + self._pattern

    def __repr__(self):
        return f'LoopOutput({self.pattern!r})'


class JobResult():
    """The outputs of a job.

    In `run()` it is the `output` argument: `output.name` is the full path of output `name`, in the
    job's result folder, and `output(name=value)` declares an output, e.g. a number or a file name
    that is only known while the job runs.

    A rule that is connected to another rule without output name gets the other job's JobResult,
    with the same attribute access: `input.tracking.tracts`.
    """
    def __init__(self, log_file, prefix=None, create=False, output_patterns=None, output_names=None,
                 value_outputs=None, file_outputs=None, base=None):
        self._log_file = log_file
        # the working directory of the pipeline that wrote the log, if it is another pipeline's:
        # the paths in a log are relative to it
        self._base = base
        self._output_names = output_names  # the outputs a rule declares (OutputModel), if known
        # Which outputs are values and which are files is decided by the OutputModel's annotations,
        # never by the Python type of a value: a list[str] is a value, not the parts of a path.
        # The value outputs are recorded in the log, so that a reader knows them too.
        self._typed = value_outputs is not None or file_outputs is not None
        self._value_outputs = set(value_outputs or ())
        self._file_outputs = set(file_outputs or ())
        self._create = create
        self._output_patterns = output_patterns or {}
        self._compiled_patterns = []
        self._named_outputs = {}
        self._numbered_outputs = []
        self._errors = []
        self._warnings = []
        self._loop_outputs = {}  # name -> LoopOutput, for outputs with several files (set by SnakeRule)
        
        if self._create:
            if prefix:
                self._prefix = prefix
            else:
                self._prefix = op.join(op.dirname(log_file),'')
            if output_patterns:
                self._compile_patterns(output_patterns)
        else:
            # a job's log is called .log on success and .error on failure
            log_file = job_state_file(log_file) or log_file
            self._log_file = log_file
            if not op.exists(log_file):
                raise FileNotFoundError(f"Log file not found: {log_file}")

            with open(log_file, 'rt') as fp:
                fp.readline()
                self._prefix = from_logged_path(fp.readline().rstrip('* \n'))
            if base and not op.isabs(self._prefix):
                self._prefix = op.join(base, self._prefix)
            
            mapping = self._load_mapping_from_log()
            if mapping:
                self._apply_mapping(mapping)


    @classmethod
    def from_checkpoint(cls,checkpoint_job,wildcards):
        """The result of a checkpoint, in the iterator function of a loop: `checkpoint_job` is
        `checkpoints.<name>` in the Snakefile. Snakemake runs the checkpoint first if needed."""
        # trigger checkpoint execution; raises snakemake's IncompleteCheckpointException
        # while the checkpoint has not run yet, which Snakemake handles itself.
        from . import _get_builder, _as_dict
        builder = _get_builder()
        rule = builder.rules[checkpoint_job.rule.name]
        log_file = rule.log_path(rule._own_wildcards(_as_dict(wildcards)))
        try:
            checkpoint_job.get(**wildcards)
        except Exception:
            # While the Snakefile is loaded, Snakemake has not looked at any checkpoint yet. To
            # find out which jobs are outdated, a checkpoint that finished is read from its log.
            if not (builder.syncing and op.exists(log_file)):
                raise
        error = read_errors(log_file)
        if error:
            raise UpstreamFailedError(f'Checkpoint `{op.splitext(log_file)[0]}` failed due to:\n{error}')
        return cls(log_file)
        
      
    @classmethod
    def __get_pydantic_core_schema__(cls, source_type, handler):
        # lets JobResult be used as a field type in pydantic models, e.g. a rule's InputModel
        from pydantic_core import core_schema
        return core_schema.is_instance_schema(cls)


    def __getattr__(self, name):
        if name.startswith('_'):
            raise AttributeError(name)

        value = None
        if name in self._loop_outputs:
            return self._loop_outputs[name]
        if name in self._named_outputs:
            value = self._named_outputs[name]
        elif self._create:
            if name in self._output_patterns:
                value = self._output_patterns[name]
                self._named_outputs[name] = value
            elif (matched_value := self._match_pattern(name)) is not None:
                value = matched_value
                self._named_outputs[name] = value
            elif self._output_names is not None:
                # a typo should not quietly give None
                if name in self._output_names:
                    raise AttributeError(f"output '{name}' has no value yet; set it with output({name}=...)")
                raise AttributeError(f"there is no output '{name}'; the outputs of this rule are: "
                                     f"{', '.join(self._output_names) or 'none (no OutputModel)'}")
        else:
            raise AttributeError(f"'{type(self).__name__}' object has no attribute '{name}'")

        if not isinstance(value, str) or name in self._value_outputs:
            return value
        path = self._resolve_value(value)
        # inside run() a file output is a Path, as its annotation says; when read, it is validated
        # against the receiving rule's InputModel
        return Path(path) if self._create else path


    def _compile_patterns(self, patterns):
        """Pre-compiles keys with {wildcards} into regex objects."""
        for pattern, template in patterns.items():
            if '{' in pattern and '}' in pattern:
                # Escape literal chars (like dots or hyphens)
                regex_str = re.escape(pattern)
                # Re-enable the brackets for wildcard replacement
                regex_str = regex_str.replace(r'\{', '{').replace(r'\}', '}')
                # Convert {name} to named capture groups
                regex_str = re.sub(r'\{(\w+)\}', r'(?P<\1>.+?)', regex_str)
                
                # Store the compiled regex along with the original template
                self._compiled_patterns.append((re.compile(f"^{regex_str}$"), template))


    def _match_pattern(self, name):
        """Uses the pre-compiled cache to find a match."""
        for regex, template in self._compiled_patterns:
            match = regex.match(name)
            if match:
                try:
                    return template.format(**match.groupdict())
                except KeyError:
                    continue
        return None
              
              
    def __getitem__(self, idx):
        if isinstance(idx, (int, slice)):
            value = self._numbered_outputs[idx]
            return self._resolve_value(value)
        elif isinstance(idx, str):
            return self.__getattr__(idx)
        else:
            raise TypeError(f"Invalid index type: {type(idx).__name__}")


    def __call__(self, *args, **kwargs):
        if len(kwargs) > 1 and not args:
            # several outputs at once, e.g. output(subjects=[...], sessions=[...])
            for name, value in kwargs.items():
                self(**{name: value})
            return None
        if len(args) + len(kwargs) > 1:
            raise TypeError(
                f"JobResult.call takes only one positional or keyword argument, got {len(args)} + {len(kwargs)}."
            )
        if kwargs and not self._typed:
            # JobMonitor used without a rule, in a plain Snakemake rule: no OutputModel to go by
            (name, value), = kwargs.items()
            self._named_outputs[name] = value
            if not isinstance(value, (str, list, tuple)):
                return value
        elif kwargs:
            (name, value), = kwargs.items()
            if name in self._file_outputs:
                if isinstance(value, (list, tuple, set, dict)):
                    raise TypeError(f"output '{name}' is a file, so output({name}=...) takes one file name, "
                                    f"got a {type(value).__name__}; for several files, declare it as "
                                    f"JobLoop[Path] with a file name pattern")
                if isinstance(value, os.PathLike):
                    value = os.fspath(value)
            elif name in self._value_outputs or not isinstance(value, os.PathLike):
                # a value: declared as one in the OutputModel, or an undeclared output (Extensible
                # OutputModel) that is not given as a Path
                self._value_outputs.add(name)
                self._named_outputs[name] = value
                return value
            else:
                value = os.fspath(value)  # an undeclared output given as a Path: a file
            self._named_outputs[name] = value
        elif args:
            value, = args
            self._numbered_outputs.append(value)
        else:
            value = ''

        return self._resolve_value(value)
    

    def _apply_mapping(self, mapping):
        self._numbered_outputs.extend(mapping.get('by_number', []))
        self._named_outputs.update(mapping.get('by_name', {}))
        self._value_outputs.update(mapping.get('values', []))
        self._errors.extend(mapping.get('errors', []))
        self._warnings.extend(mapping.get('warnings', []))


    def _load_mapping_from_log(self):
        """The output mapping at the end of the log: the JSON from the last line that starts with
        '{', up to the closing code fence. The text is remembered per log file (by its size and
        modification time), because a log can be read many times while Snakemake builds its DAG,
        e.g. a checkpoint's by every job that loops over its outputs."""
        try:
            st = os.stat(self._log_file)
            key = (st.st_mtime_ns, st.st_size)
            cached = _MAPPING_TEXT.get(self._log_file)
            if cached is not None and cached[0] == key:
                json_str = cached[1]
            else:
                json_str = _read_mapping_text(self._log_file)
                _MAPPING_TEXT[self._log_file] = (key, json_str)
            return json.loads(json_str) if json_str is not None else None
        except (OSError, json.JSONDecodeError):
            return None


    def _resolve_value(self, value):
        if isinstance(value, (list, tuple)):
            return self._file(*value)
        return self._file(value)


    def _output_mapping(self):
        def as_written(v):
            # a file elsewhere as ./<path> inside the working directory, see to_logged_output()
            if isinstance(v, str):
                return to_logged_output(v)
            if isinstance(v, dict) and isinstance(v.get('files'), list):  # an output with several files
                return {**v, 'files': [{**f, 'file': to_logged_output(f.get('file'))} for f in v['files']]}
            return v
        mapping = dict()
        if self._numbered_outputs:
            mapping['by_number'] = [as_written(v) for v in self._numbered_outputs]
        if self._named_outputs:
            mapping['by_name'] = {n: v if n in self._value_outputs else as_written(v)
                                  for n, v in self._named_outputs.items()}
            values = sorted(n for n in self._named_outputs if n in self._value_outputs)
            if values:
                mapping['values'] = values
        if self._errors:
            mapping['errors'] = self._errors        
        if self._warnings:
            mapping['warnings'] = self._warnings
        return mapping


    def _file(self, *args):
        if args:
            args = (from_logged_path(str(args[0])), *args[1:])
        if args and is_elsewhere(str(args[0])):
            # an existing file elsewhere, e.g. recorded with LoopOutput.add(): in full, or
            # ./<path> from the working directory, as written in a log
            first = str(args[0])
            if not op.isabs(first):
                first = op.normpath(op.join(self._base, first) if self._base else first)
            return op.join(first, *map(str, args[1:]))
        if args:
            # Note: str(args[0]) handles if the first arg is already a path string
            result_file = op.join(self._prefix + str(args[0]), *map(str, args[1:]))
        else:
            result_file = self._prefix
            
        if self._create:
            os.makedirs(op.dirname(result_file) or '.', exist_ok=True)
        return result_file


    def _folder(self, *args):
        return op.dirname(self._file(*args) or '.')


    def _append_error(self, msg):
        self._errors.append(msg)


    def _append_warning(self, msg):
        self._warnings.append(msg)


class JobMonitor():
    """The `job` argument of `SnakeRule.run()`: runs commands and writes the job's log file.

    There is one log file per job. Its extension shows the state of the job: `.queued`, `.running`,
    then `.log` on success or `.error` if any error was reported, or `.stale` if the job was
    cancelled. The output mapping at the end of the file lists the job's outputs.

    Errors raised inside `run()` are written to the log file and do not stop Snakemake, so that
    other jobs continue. A job that uses the output of a failed job fails as well, with the original
    error in its log, unless its input type admits `JobError`.

    `job.threads` is the number of threads that Snakemake reserved for this job; pass it on to the
    tool, e.g. `job.run(['tckgen', '-nthreads', str(job.threads), ...])`.

    It can also be used without snakeplusplus rules, in a plain Snakemake rule, as
    `with JobMonitor(log[0], 'my job') as job: ...`.
    """
    def __init__(self,log_file,job_name='Job',result_folder_or_prefix=None,output_patterns=None,output_names=None,shell_context=None,linemaps=None,params=None,wildcards=None,stamp_file=None,tmpdir_autodelete=True,threads=1,value_outputs=None,file_outputs=None):
        if isinstance(log_file,str):
            self.log_file = log_file
        else:
            # This makes it possible in a Snakefile to use JobMonitor(log)
            self.log_file = log_file[0]
        self.job_name = job_name
        self.markdown = self.log_file.endswith('.md')
        self.shell_context = shell_context or {}
        self.params = params      # dict, written to line 4 of the log as single-line JSON
        self.wildcards = wildcards  # dict, written to line 4 too, before the parameters
        # the presets this job carries, {name: {rule or class: {parameter: value}}}, as in the config
        # (only those that make its result differ from the base variant's), e.g. to record them
        self.presets = {}
        self.linemaps = linemaps  # Snakemake's line maps, to report correct line numbers in the Snakefile
        self.stamp_file = stamp_file  # file that Snakemake tracks as the job's output, written on completion

        # full_prefix is the combination of result_folder and result_prefix
        if not result_folder_or_prefix:
            result_folder_or_prefix = op.dirname(self.log_file)
        if result_folder_or_prefix.endswith('*'):
            prefix = result_folder_or_prefix[:-1]
        else:
            prefix = op.join(result_folder_or_prefix,'')
            
        self.result = JobResult(self.log_file,prefix=prefix,create=True,output_patterns=output_patterns,
                                output_names=output_names,value_outputs=value_outputs,file_outputs=file_outputs)
        
        # allow JobMonitor to be run out-of-context
        self.started = datetime.now()
        self.running_log = None
        
        self._tmpdir = None  # created by tmpdir() on first use
        self.tmpdir_autodelete = tmpdir_autodelete
        self.threads = threads  # the number of threads Snakemake reserved for this job


    def tmpdir(self):
        """The temporary folder of this job, as a Path. It is created on first use, in the system's
        temporary location (the TMPDIR environment variable), and deleted when the job ends,
        unless `tmpdir_autodelete` is False; its location is then written to the log."""
        if self._tmpdir is None:
            safe = re.sub(r'[^\w.-]+', '_', self.job_name)[:60]
            self._tmpdir = Path(tempfile.mkdtemp(prefix=f'{safe}-'))
        return self._tmpdir


    def __enter__(self):
        self.started = datetime.now()
        log_folder = op.dirname(self.log_file) or '.'
        os.makedirs(log_folder,exist_ok=True)
            
        # create .running first, so that the job always has a file (see PipelineBuilder._mark_queued)
        self.running_log = replace_inner_extension(self.log_file,'.running')
        with open(self.running_log,'wt') as fp:
            # the result prefix as it is; the folder is created when the job writes there
            fp.write(f'"{self.job_name}" started at {self.started:%Y-%m-%d %H:%M:%S}, saving output to\n{to_logged_path(self.result._prefix)}\n')
            fp.write(f'and using wildcards, parameters\n{job_identity_json(self.wildcards, self.params)}\n')

        # one file per job: remove the files of a previous run of this job
        self._remove_other_states(keep='.running')
        return self


    def _write_mapping(self):
        with open(self.running_log,'at') as fp:
            fp.write('\nOutput mapping\n\n```json\n')
            json.dump(self.result._output_mapping(),fp,indent=2,default=str)
            fp.write('\n```\n')


    def _remove_other_states(self, keep):
        for state in JOB_STATES:
            f = replace_inner_extension(self.log_file, state)
            if state != keep and op.exists(f):
                os.remove(f)


    def __exit__(self, exc_type, exc_value, tb):
        self.stopped = datetime.now()
        elapsed = self.stopped-self.started

        if self._tmpdir:
            if self.tmpdir_autodelete:
                try:
                    shutil.rmtree(self._tmpdir)
                except Exception as e:
                    self.log(f'Warning: could not remove temporary folder: {e}')
            else:
                self.log(f'Temporary folder kept: {self._tmpdir}')
            self._tmpdir = None

        if exc_type is not None and not issubclass(exc_type, Exception):
            # KeyboardInterrupt/SystemExit: the job was cancelled. No stamp file is written,
            # so Snakemake will rerun the job next time.
            self.log(f'"{self.job_name}" was cancelled after {format_elapsed(elapsed)} (h:mm:ss, {exc_type.__name__}){_job_memory_text(getattr(self, "_commands_peak", None))}.')
            self._write_mapping()  # so that partial outputs can be cleaned up when the job reruns
            stale_log = replace_inner_extension(self.log_file, '.stale')
            os.rename(self.running_log, stale_log)
            self.running_log = stale_log
            return False

        if exc_type is None:
            # Process is ready.
            self.log(f'"{self.job_name}" completed in {format_elapsed(elapsed)} (h:mm:ss){_job_memory_text(getattr(self, "_commands_peak", None))}.')
        else:
            # An error occured. Report it: the message first, then where it happened in the
            # user's code (with line numbers of the Snakefile, via Snakemake's linemaps).
            if isinstance(exc_value, JobError) and not isinstance(exc_value, CommandFailedError):
                # no traceback needed, the message says it all
                err = str(exc_value)
            else:
                where = format_exception_remapped(exc_type, exc_value, tb, linemaps=self.linemaps)[:-1]
                if isinstance(exc_value, CommandFailedError):
                    message = str(exc_value)
                else:
                    message = ''.join(traceback.format_exception_only(exc_type, exc_value)).rstrip()
                if isinstance(exc_value, PermissionError) and exc_value.filename:
                    try:
                        blocked = blocked_paths(str(exc_value.filename))
                        if blocked:
                            message += '\n' + permission_advice(blocked, 'This job failed because')
                    except Exception:
                        pass  # the advice is a bonus; the error itself is reported anyway
                err = message + '\n' + ''.join(where).rstrip()
            self.error(err)
            self.log(f'"{self.job_name}" failed after {format_elapsed(elapsed)} (h:mm:ss){_job_memory_text(getattr(self, "_commands_peak", None))}.')

        self._write_mapping()
        final_log = replace_inner_extension(self.log_file, '.error') if self.result._errors else self.log_file
        os.rename(self.running_log, final_log)
        self.running_log = final_log
        self._remove_other_states(keep=op.splitext(final_log)[1])  # e.g. a .queued created meanwhile

        if self.stamp_file:
            # Snakemake's output. New content each time, so that downstream jobs see a changed checksum.
            os.makedirs(op.dirname(self.stamp_file), exist_ok=True)
            with open(self.stamp_file, 'wt') as fp:
                fp.write(f'{final_log}\n{datetime.now().isoformat()}\n')

        # Swallow ordinary errors: they are in the .error file now,
        # and for Snakemake the job succeeded.
        return True

            
    # For JobMonitor without snakeplusplus rules (which check their inputs themselves):
    # fail this job if any of the upstream jobs with these log files has failed.
    # Only files ending with .log are checked. All failures are reported at once.
    def check_dependencies(self,dependencies):
        failed = [(dep, read_errors(dep)) for dep in dependencies if dep.endswith('.log')]
        failed = [(dep, err) for dep, err in failed if err]
        if failed:
            raise UpstreamFailedError(format_upstream_failures(self.job_name, failed))


    def _log_inputs(self, text):
        """Lines 5 to 8 of the log: `and inputs`, and a summary of them in a JSON block, for people
        only. Inserted after the header, also when other lines were written since."""
        with open(self.running_log, encoding='utf-8') as fp:
            lines = fp.readlines()
        lines[4:4] = ['and inputs\n', '```json\n', text + '\n', '```\n']
        with open(self.running_log, 'wt', encoding='utf-8') as fp:
            fp.writelines(lines)


    def log(self,msg,time_it=True):
        """Write a message to the log file, by default with the time since the job started."""
        with open(self.running_log,'at') as fp:
            if time_it:
                elapsed = datetime.now()-self.started
                fp.write(f'[{format_elapsed(elapsed)}] {msg}\n')
            else:
                fp.write(f'{msg}\n')


    def error(self, msg):
        """Report an error without stopping `run()`; the job ends as failed (`.error`).
        To stop the job right away, raise `JobError` instead."""
        if isinstance(msg, BaseException):
            tb = "".join(traceback.format_exception(type(msg), msg, msg.__traceback__))
            msg = f"{msg}\n{tb}"
        else:
            msg = str(msg)

        self.log(f"Errors occurred:\n\n```\n{escape_fences(msg.rstrip())}\n```\n")

        # recorded in the output mapping; any error turns the log into an `.error` file
        self.result._append_error(msg)


    def _periodic_log(self,p_stdout,interval,formatter):
        lines = []
        def flush():
            if formatter is None:
                formatted = '\n'.join(lines)
            else:
                formatted = formatter(lines)

            if formatted:
                self.log(escape_fences(formatted), time_it=False)

            lines.clear()        
            return formatted
                    
        last_flush = time.time()
        output = []
        for line in iter(p_stdout.readline, ''):
            lines.append(line.rstrip('\n'))

            if (time.time()-last_flush >= interval):
                output.append( flush() )
                last_flush = time.time()
                    
        if len(lines):
            output.append( flush() )
            
        return '\n'.join(output)
      

    def run(self, cmd, cwd=None, timeout=None, env=None, extra_env=None,
            fail_on_error=True, update_interval=None, formatter=None):
        """Run a command, with its output in the log file.

        Args:
            cmd: The command as a list, e.g. `['mrconvert', input.dwi, output.mif]`; each argument
                is passed as it is, so no quoting is needed.
            cwd: Folder to run the command in.
            timeout: Maximum run time in seconds.
            env: The environment of the command, replacing that of the job, as in `subprocess`
                (default: the job's environment).
            extra_env: Variables added to the environment, e.g. `{'OMP_NUM_THREADS': job.threads}`;
                values are converted to strings, and None removes a variable. They are written
                to the log with the command.
            fail_on_error: If True, a nonzero exit code fails the job. If False, it is reported
                as an error in the log, and `run()` continues.
            update_interval: For long commands: write their output to the log every this many
                seconds while they run, instead of when they finish.
            formatter: Function that gets a list of output lines and returns the text to log,
                e.g. to leave out progress bars. Only used with `update_interval`.

        In a job of a rule with a conda environment (`conda_env`, with Snakemake's `--use-conda`),
        the command runs in that environment, as with Snakemake's `shell()`. Python code of the
        rule's `run()` itself still runs in the environment of Snakemake.

        Returns:
            The exit code and the output (stdout and stderr) of the command.
        """

        conda_env = self.shell_context.get('conda_env')
        in_env = f' (in conda environment {conda_env})' if conda_env else ''
        print(f'Running process `{subprocess.list2cmdline([str(c) for c in cmd])}`{in_env},\n=> output to {self.log_file}.')
        extra = _check_extra_env(extra_env)
        if extra:
            env = dict(os.environ if env is None else env)
            for k, v in extra.items():
                if v is None:
                    env.pop(k, None)
                else:
                    env[k] = v
        self.log(f'Running command{in_env}{_extra_env_text(extra)}:\n\n```\n{format_command(cmd)}\n```\n')

        # the command's output goes into a Markdown code block, closed even if the command
        # raises (e.g. a timeout), so that whatever follows is not swallowed by the block
        start = self._open_output_block()
        begin = datetime.now()
        try:
            started = _in_conda_env(conda_env, cmd) if conda_env else cmd
            return_code, output, peak = self._run_process(started, cwd, timeout, env, update_interval, formatter)
        finally:
            self._close_output_block(start)
        self._command_finished(begin, return_code, peak)

        if return_code != 0:
            # the command's output is already in the log; the error only says what failed
            # this job will end as .error, so that is the file the reader should open
            log_name = op.basename(replace_inner_extension(self.log_file, '.error'))
            error = f'{op.basename(str(cmd[0]))} exited with code {return_code} (log-file: {log_name})'
            if fail_on_error:
                raise CommandFailedError(error)
            else:
                self.error(error)

        return return_code, output


    def _run_process(self, cmd, cwd, timeout, env, update_interval, formatter):
        """Run the command; returns its exit code, its output (stdout and stderr together) and its
        peak memory in bytes (of the process and the processes it started), or None."""
        import signal
        import threading
        report = tempfile.NamedTemporaryFile(prefix='snakeplusplus-peak-', delete=False)
        report.close()
        p = subprocess.Popen(_measured(report.name, [str(c) for c in cmd]), stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, text=True, cwd=cwd, env=env, bufsize=1)
        result = {}

        def read():
            if update_interval is not None:
                result['output'] = self._periodic_log(p.stdout, update_interval, formatter)
            else:
                result['output'] = p.stdout.read()
        reader = threading.Thread(target=read, daemon=True)
        reader.start()
        timer, timed_out = None, threading.Event()
        if timeout is not None:
            def kill():
                timed_out.set()
                p.send_signal(signal.SIGTERM)  # the launcher passes it on to the command
            timer = threading.Timer(timeout, kill)
            timer.start()
        try:
            p.wait()
        finally:
            if timer is not None:
                timer.cancel()
        reader.join()
        p.stdout.close()
        peak = _read_peak(report.name)
        output = result.get('output', '')
        if update_interval is None and output:
            self.log(escape_fences(output.rstrip("\n")), time_it=False)
        if timed_out.is_set():
            raise subprocess.TimeoutExpired(cmd, timeout, output=output)
        return p.returncode, output, peak


    def _command_finished(self, begin, return_code, peak):
        """The line after a command: its duration, exit code and peak memory. The timeline reads it."""
        if peak is not None:
            self._commands_peak = max(getattr(self, '_commands_peak', 0), peak)
        memory = 'unknown' if peak is None else format_memory(peak)
        self.log(f'Command finished in {format_elapsed(datetime.now() - begin)}: '
                 f'exit code {return_code}, peak memory {memory}')
                
    
    _OUTPUT_HEADER = 'Output:\n\n```\n'

    def _open_output_block(self):
        """Start the code block for a command's output; returns where it starts in the log."""
        start = os.path.getsize(self.running_log)
        with open(self.running_log, 'at') as fp:
            fp.write(self._OUTPUT_HEADER)
        return start

    def _close_output_block(self, start):
        """Close the code block, or leave it out if the command wrote nothing."""
        if os.path.getsize(self.running_log) == start + len(self._OUTPUT_HEADER):
            with open(self.running_log, 'r+') as fp:
                fp.truncate(start)
        else:
            self.log('```\n', time_it=False)


    def shell(self, script, extra_env=None):
        """Run a shell script, e.g. a command with pipes or redirection, with its output in the log
        file. If the script exits with a nonzero code (that of its last command), the job fails.
        The script is run as it is: braces are not filled in, so `awk '{print $1}'` works as in a
        terminal; use an f-string to put in file names. `extra_env` adds environment variables, as
        in `run()`.

        Example:
            ```python
            job.shell(f"zcat {input.table} | cut -f1 > {output.ids}")
            ```
        """
        from snakemake import shell as sh
        extra = _check_extra_env(extra_env)
        self.log(f'Running shell script{_extra_env_text(extra)}:\n\n```\n{escape_fences(script.strip())}\n```\n')
        exports = ''.join(f'unset {k}; ' if v is None else f'export {k}={shlex.quote(v)}; '
                          for k, v in extra.items())
        start = self._open_output_block()
        report = tempfile.NamedTemporaryFile(prefix='snakeplusplus-peak-', delete=False)
        report.close()
        begin = datetime.now()
        return_code = 0
        try:
            # the script is used as it is (usually an f-string): braces are escaped, so that
            # Snakemake's shell() does not fill them in a second time, e.g. in awk '{print $1}'
            measured = shlex.join(_measured(report.name, ['bash', '-c', exports + script]))
            command = f'set +euo pipefail; exec >> {shlex.quote(self.running_log)} 2>&1; ' + measured
            sh(command.replace('{', '{{').replace('}', '}}'), **self.shell_context)
        except subprocess.CalledProcessError as e:
            return_code = e.returncode
            raise
        finally:
            self._close_output_block(start)
            self._command_finished(begin, return_code, _read_peak(report.name))
