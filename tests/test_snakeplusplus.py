"""End-to-end tests: run tests/test_pipeline.smk with Snakemake in a temporary directory.

    pytest tests/
"""
import json
import os
import subprocess
import re
import shutil
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).parent
SNAKEFILE = HERE / 'test_pipeline.smk'


def jobs_run(p):
    """Names of the rules that were executed, from Snakemake's output."""
    import re
    return sorted(re.findall(r'^(?:local)?(?:rule|checkpoint) (\w+):', p.stdout + p.stderr, re.M))


def run_snakemake(workdir, params=None, *extra):
    cmd = [sys.executable, '-m', 'snakemake', '-s', str(SNAKEFILE), '-c4', '--directory', str(workdir)]
    if params:
        cmd += ['--config', f'params={json.dumps(params)}']
    cmd += list(extra)
    return subprocess.run(cmd, capture_output=True, text=True)


def test_all_succeed(tmp_path):
    p = run_snakemake(tmp_path)
    assert p.returncode == 0, p.stderr
    assert not list((tmp_path / 'logs').glob('*.error'))
    summary = json.loads((tmp_path / 'results/tolerant_summary/summary.json').read_text())
    # parser without wildcards (read_int) and with wildcards (tag_subject)
    assert summary['ok'][0] == {'double': 2 * ord('a'), 'tagged': f"a={ord('a')}"}
    assert len(summary['ok']) == 3 and summary['failed'] == []


def test_failure_propagates_but_snakemake_continues(tmp_path):
    p = run_snakemake(tmp_path, {'Measure': {'fail_on': ['b']}})
    assert p.returncode == 0, p.stderr
    errors = {f.name for f in (tmp_path / 'logs').glob('*.error')}
    assert errors == {'sub-b_measure.error', 'sub-b_double.error', 'strict_summary.error', 'runall.error'}
    # the root cause is visible downstream
    assert 'measurement failed for subject b' in (tmp_path / 'logs/runall.error').read_text()
    # list[Path | JobError]: runs anyway and knows what failed, and why
    summary = json.loads((tmp_path / 'results/tolerant_summary/summary.json').read_text())
    assert len(summary['ok']) == 2
    [failed] = summary['failed']
    assert 'measurement failed for subject b' in failed and 'sub-b_double.error' in failed
    assert 'passed on as JobError' in (tmp_path / 'logs/tolerant_summary.log').read_text()


def test_job_error_type():
    from pydantic import TypeAdapter
    from snakeplusplus import JobError
    from snakeplusplus import _admits_job_error
    e = JobError('boom')
    assert isinstance(e, Exception) and str(e) == 'boom' and repr(e) == "JobError('boom')"
    # never converted by pydantic, in whatever position of a union
    for ann in (Path | JobError, JobError | Path, str | JobError, list[Path | JobError]):
        value = [e] if typing_list(ann) else e
        out = TypeAdapter(ann).validate_python(value)
        assert type(out[0] if typing_list(ann) else out) is JobError
    assert _admits_job_error(list[Path | JobError]) and _admits_job_error(JobError | None)
    assert not _admits_job_error(list[Path]) and not _admits_job_error(str)


def typing_list(ann):
    import typing
    return typing.get_origin(ann) is list


def test_input_type_mismatch_fails_job(tmp_path):
    snakefile = tmp_path / 'Snakefile'
    snakefile.write_text(f"""
import snakeplusplus
from snakeplusplus import SnakeRule, target, Fixed, Field
pathvars:
    logs = 'logs',
    results = 'results'
snakeplusplus.configure(workflow.pathvars)

from pathlib import Path

class Make(SnakeRule):
    class OutputModel(Fixed):
        out: Path = Field('out.txt')
    def run(self, job, input, output, params, wildcards):
        open(output.out, 'w').write('not a number')

def read(path: Path) -> int:  # the annotation promises an int, but it returns a str
    return open(path).read()

class Count(SnakeRule):
    class InputModel(Fixed):
        n: int
    def run(self, job, input, output, params, wildcards):
        pass

make = Make()
count = Count().set_input(n=make.get_output('out', parser=read))
runall = target(count)

snakeplusplus.build(locals())
""")
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-s', str(snakefile), '-c1', '--directory', str(tmp_path)],
                       capture_output=True, text=True)
    assert p.returncode == 0, p.stderr
    error = (tmp_path / 'logs/count.error').read_text()
    assert 'these inputs of Count have a wrong type:' in error and "n: " in error
    assert 'File "' not in error  # a JobError is logged without traceback


def test_failed_checkpoint(tmp_path):
    p = run_snakemake(tmp_path, {'MakeSubjectList': {'fail': True}})
    assert p.returncode == 0, p.stderr
    errors = {f.name for f in (tmp_path / 'logs').glob('*.error')}
    assert {'make_subject_list.error', 'tolerant_summary.error', 'strict_summary.error'} <= errors
    assert 'checkpoint failed on purpose' in (tmp_path / 'logs/strict_summary.error').read_text()


def test_params_in_log(tmp_path):
    p = run_snakemake(tmp_path, {'Measure': {'fail_on': ['x']}})
    assert p.returncode == 0, p.stderr
    lines = (tmp_path / 'logs/sub-a_measure.log').read_text().splitlines()
    assert lines[2] == 'and using wildcards, parameters' and lines[3].endswith(', {"fail_on": ["x"]}]')
    lines = (tmp_path / 'logs/runall.log').read_text().splitlines()
    assert lines[2:4] == ['and using wildcards, parameters', '[{}, {}]']  # no wildcards, no parameters


def test_nothing_to_do_after_success(tmp_path):
    run_snakemake(tmp_path)
    p = run_snakemake(tmp_path)
    assert jobs_run(p) == [], jobs_run(p)


def test_retry_failed_jobs(tmp_path):
    (tmp_path / 'fail_b').touch()  # failure that does not depend on parameters
    run_snakemake(tmp_path)
    assert (tmp_path / 'logs/sub-b_measure.error').exists()

    # opt-out: nothing is retried
    p = run_snakemake(tmp_path, None, '--config', 'retry_failed=False')
    assert jobs_run(p) == []

    # default: only the failed job and what depends on it are retried
    (tmp_path / 'fail_b').unlink()
    p = run_snakemake(tmp_path)
    assert p.returncode == 0, p.stderr
    assert jobs_run(p) == ['double', 'measure', 'runall', 'strict_summary', 'tolerant_summary']
    assert not list((tmp_path / 'logs').glob('*.error'))

    # and then it converges
    assert jobs_run(run_snakemake(tmp_path)) == []


def test_one_file_per_job(tmp_path):
    (tmp_path / 'fail_b').touch()
    run_snakemake(tmp_path)
    files = sorted(f.name for f in (tmp_path / 'logs').iterdir())
    jobs = {f.rsplit('.', 1)[0] for f in files}
    assert len(files) == len(jobs), files
    assert 'sub-b_measure.error' in files and 'sub-a_measure.log' in files


def test_retry_when_only_tolerant_rule_depends_on_failure(tmp_path):
    # the failure does not propagate to the target, so nothing downstream forces a rerun
    (tmp_path / 'fail_c').touch()
    run_snakemake(tmp_path, None, 'tolerant_summary')
    assert (tmp_path / 'logs/sub-c_double.error').exists()
    assert (tmp_path / 'logs/tolerant_summary.log').exists()
    (tmp_path / 'fail_c').unlink()
    p = run_snakemake(tmp_path, None, 'tolerant_summary')
    assert jobs_run(p) == ['double', 'measure', 'tolerant_summary']


def test_delete_log_reruns_that_job(tmp_path):
    run_snakemake(tmp_path)
    (tmp_path / 'logs/sub-c_measure.log').unlink()
    p = run_snakemake(tmp_path)
    assert jobs_run(p) == ['double', 'measure', 'runall', 'strict_summary', 'tolerant_summary']


def test_delete_log_then_dry_run_then_run(tmp_path):
    # a dry run must not change what the real run does afterwards
    run_snakemake(tmp_path)
    (tmp_path / 'logs/sub-c_measure.log').unlink()
    expected = ['double', 'measure', 'runall', 'strict_summary', 'tolerant_summary']
    assert jobs_run(run_snakemake(tmp_path, None, '-n')) == expected
    assert jobs_run(run_snakemake(tmp_path, None, '-n')) == expected
    assert jobs_run(run_snakemake(tmp_path)) == expected
    assert jobs_run(run_snakemake(tmp_path)) == []


def test_foreign_files_in_log_folder_are_ignored(tmp_path):
    # e.g. another Snakefile using the same log folder
    run_snakemake(tmp_path)
    logs = tmp_path / 'logs'
    (logs / 'other_pipeline_job.running').write_text('busy')
    (logs / 'other_pipeline_job2.error').write_text('failed')
    assert jobs_run(run_snakemake(tmp_path)) == []
    assert (logs / 'other_pipeline_job.running').exists()


def test_deleting_snakemake_folder_reruns_nothing(tmp_path):
    import shutil
    run_snakemake(tmp_path)
    shutil.rmtree(tmp_path / '.snakemake')
    assert jobs_run(run_snakemake(tmp_path)) == []


def test_interrupted_job_becomes_stale_and_reruns(tmp_path):
    run_snakemake(tmp_path)
    logs = tmp_path / 'logs'
    (logs / 'sub-a_double.log').rename(logs / 'sub-a_double.running')  # as if the job was killed
    run_snakemake(tmp_path, None, '-n')
    assert (logs / 'sub-a_double.stale').exists() and not (logs / 'sub-a_double.running').exists()
    p = run_snakemake(tmp_path)
    assert 'double' in jobs_run(p) and 'measure' not in jobs_run(p)
    assert (logs / 'sub-a_double.log').exists() and not (logs / 'sub-a_double.stale').exists()


def test_queued_during_run(tmp_path):
    (tmp_path / 'snapshot_logs').touch()
    run_snakemake(tmp_path, None, '-c1')
    # while the first measure job ran (after the checkpoint), every job still to come was queued,
    # including the ones that only became known through the checkpoint
    snapshots = [json.loads(f.read_text()) for f in tmp_path.glob('snapshot_*.json')]
    first = max(snapshots, key=lambda snap: sum(f.endswith('.queued') for f in snap))
    running = [f for f in first if f.endswith('.running')]
    assert len(running) == 1 and running[0].endswith('_measure.running')
    assert sorted(first) == sorted(
        ['make_subject_list.log', running[0], 'runall.queued', 'strict_summary.queued', 'tolerant_summary.queued']
        + [f'sub-{s}_{r}.queued' for s in 'abc' for r in ('measure', 'double')
           if f'sub-{s}_{r}.running' != running[0]])
    # after the run: one file per job, nothing queued
    files = os.listdir(tmp_path / 'logs')
    assert not [f for f in files if f.endswith('.queued')] and len(files) == 10

    # rerun one job: its previous log becomes .queued, jobs that do not rerun keep their .log
    (tmp_path / 'logs' / 'sub-b_measure.log').unlink()
    for f in tmp_path.glob('snapshot_*.json'):
        f.unlink()
    run_snakemake(tmp_path, None, '-c1')
    snapshot = json.loads((tmp_path / 'snapshot_b.json').read_text())
    assert {'sub-b_double.queued', 'runall.queued', 'sub-a_double.log', 'sub-a_measure.log'} <= set(snapshot)


def test_dry_run_creates_no_queued_files(tmp_path):
    run_snakemake(tmp_path)
    (tmp_path / 'logs' / 'sub-b_measure.log').unlink()
    run_snakemake(tmp_path, None, '-n')
    assert not [f for f in os.listdir(tmp_path / 'logs') if f.endswith('.queued')]


def test_leftover_queued_files_are_cleaned_up(tmp_path):
    run_snakemake(tmp_path)
    logs = tmp_path / 'logs'
    (logs / 'sub-a_double.log').rename(logs / 'sub-a_double.queued')   # rerun was pending, then stopped
    (logs / 'sub-b_double.log').unlink()
    (logs / 'sub-b_double.queued').touch()                             # never ran, then stopped
    run_snakemake(tmp_path, None, '-n')
    assert (logs / 'sub-a_double.stale').exists() and not (logs / 'sub-b_double.queued').exists()


def test_cancel_inside_job_gives_stale(tmp_path):
    from snakeplusplus.jobmonitor import JobMonitor
    log = tmp_path / 'logs' / 'x.log'
    with pytest.raises(KeyboardInterrupt):
        with JobMonitor(str(log), 'x', params={'b': 2, 'a': 1}):
            raise KeyboardInterrupt
    assert [f.name for f in log.parent.iterdir()] == ['x.stale']
    lines = (log.parent / 'x.stale').read_text().splitlines()
    assert lines[2] == 'and using wildcards, parameters' and lines[3].endswith(', {"a": 1, "b": 2}]')


def test_rerun_on_param_change(tmp_path):
    run_snakemake(tmp_path)
    p = run_snakemake(tmp_path, {'Measure': {'fail_on': ['x']}})
    # all three subjects of measure, plus everything downstream
    assert jobs_run(p).count('measure') == 3
    assert 'make_subject_list' not in jobs_run(p)


def test_dry_run(tmp_path):
    p = run_snakemake(tmp_path, None, '-n')
    assert p.returncode == 0, p.stderr
    assert not (tmp_path / 'logs').exists()


def test_documentation(tmp_path):
    out = tmp_path / 'pipeline.html'
    p = subprocess.run(['snakeplusplus-diagram', str(SNAKEFILE), '-o', str(out)],
                       capture_output=True, text=True, cwd=tmp_path)
    assert p.returncode == 0, p.stderr
    page = out.read_text()
    assert ':::checkpointStyle' in page and 'defines items' in page
    assert not (tmp_path / 'logs').exists()  # nothing was executed


def test_parser_wildcards_detection():
    from snakeplusplus import _parser_wants_wildcards

    def one(x: str) -> str: ...
    def two(x: str, wildcards) -> str: ...
    def with_default(x: str, sep: str = ',') -> str: ...
    def named_default(x: str, wildcards=None) -> str: ...
    assert not _parser_wants_wildcards(one)
    assert _parser_wants_wildcards(two)
    assert not _parser_wants_wildcards(with_default)
    assert _parser_wants_wildcards(named_default)


def test_comparison_example(tmp_path):
    example = HERE.parent / 'examples' / 'comparison'
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-s', str(example / 'snakeplusplus' / 'Snakefile'),
                        '-c1', '--directory', str(tmp_path), '--config', f"input={example / 'greetings.csv'}"],
                       capture_output=True, text=True)
    assert p.returncode == 0, p.stderr
    result = tmp_path / 'results' / 'collect_greetings'
    assert (result / 'COLLECTED-output.txt').read_text() == 'HELLO\nBONJOUR\nHOLA\n'
    assert (result / 'report.txt').read_text() == 'There were 3 greetings in this batch.\n'


def test_readme_example(tmp_path):
    import re
    readme = (HERE.parent / 'README.md').read_text()
    (tmp_path / 'Snakefile').write_text(re.search(r"```python\n(.*?)```", readme, re.S).group(1))
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1', '--directory', str(tmp_path)],
                       capture_output=True, text=True, cwd=tmp_path)
    assert p.returncode == 0, p.stderr
    assert (tmp_path / 'results' / 'Bonjour' / 'say_hello' / 'Bonjour-output.txt').read_text() == 'Bonjour\n'
    assert sorted(f.name for f in (tmp_path / 'logs').iterdir()) == [
        'Bonjour_say_hello.log', 'Hello_say_hello.log', 'Hola_say_hello.log', 'runall.log']


def test_jobresult_as_input_type():
    import pydantic
    from snakeplusplus import SnakeRule, Fixed, Field, JobResult

    class Upstream(SnakeRule):
        result_template = 'sub-{subject}'

    class Downstream(SnakeRule):
        class InputModel(Fixed):
            one: JobResult
            many: list[JobResult]

    class Mismatch(SnakeRule):
        class InputModel(Fixed):
            one: JobResult

    up = Upstream()
    Downstream().set_input(one=up.where(subject='a'), many=up.foreach(subject=['a', 'b']))   # one job / loop -> JobResult(s)
    with pytest.raises(TypeError, match='neither the connection nor Downstream provides'):
        Downstream().set_input(one=up, many=up.foreach(subject=['a', 'b']))   # which subject?
    with pytest.raises(TypeError):
        Mismatch().set_input(one=up.foreach(subject=['a', 'b']))          # list where one is expected

    class PlainModel(pydantic.BaseModel):                                  # also outside Snake++ models
        result: JobResult
    with pytest.raises(pydantic.ValidationError):
        PlainModel(result='not a JobResult')


def test_jobresult_input_end_to_end(tmp_path):
    (tmp_path / 'Snakefile').write_text('''
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field, Fixed, JobResult

pathvars:
    logs = 'logs',
    results = 'results'

snakeplusplus.configure(workflow.pathvars)

class Write(SnakeRule):
    result_template = '{name}'
    class OutputModel(Fixed):
        text: Path = Field('{name}.txt')
    def run(self, job, input, output, params, wildcards):
        Path(output.text).write_text(wildcards.name)

class Concat(SnakeRule):
    class InputModel(Fixed):
        results: list[JobResult]
    class OutputModel(Fixed):
        joined: Path = Field('joined.txt')
    def run(self, job, input, output, params, wildcards):
        Path(output.joined).write_text(''.join(Path(r.text).read_text() for r in input.results))

write = Write()
concat = Concat().set_input(results=write.foreach(name=['x', 'y']))
runall = target(concat)

snakeplusplus.build(locals())
''')
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1'], capture_output=True, text=True, cwd=tmp_path)
    assert p.returncode == 0, p.stderr
    assert not list((tmp_path / 'logs').glob('*.error')), [f.read_text() for f in (tmp_path / 'logs').glob('*.error')]
    assert (tmp_path / 'results' / 'concat' / 'joined.txt').read_text() == 'xy'


BROKEN_LOOP_SNAKEFILE = '''
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field, Fixed

pathvars:
    logs = 'logs',
    results = 'results'

snakeplusplus.configure(workflow.pathvars)

def subjects(wildcards):
    raise FileNotFoundError('subjects.tsv not found')
    yield

class Step(SnakeRule):
    result_template = '{subject}'
    def run(self, job, input, output, params, wildcards):
        pass

step = Step()
runall = target(step.foreach(subjects))

include: snakeplusplus.SNAKEFILE
snakeplusplus.build(locals())
'''


@pytest.mark.parametrize('dry_run', [True, False])
def test_loop_error_before_execution_stops_snakemake(tmp_path, dry_run):
    (tmp_path / 'Snakefile').write_text(BROKEN_LOOP_SNAKEFILE)
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1'] + (['-n'] if dry_run else []),
                       capture_output=True, text=True, cwd=tmp_path)
    assert p.returncode != 0
    assert 'subjects.tsv not found' in p.stdout + p.stderr
    assert not (tmp_path / 'logs').exists() or not os.listdir(tmp_path / 'logs')  # nothing ran


def test_invalid_param_value_is_reported_before_execution(tmp_path):
    p = run_snakemake(tmp_path, {'Measure': {'fail_on': 5}}, '-n')
    assert p.returncode != 0
    out = p.stdout + p.stderr
    assert 'invalid parameters' in out and 'fail_on' in out


UNDEFINED_NAMES_SNAKEFILE = '''
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field, Fixed

pathvars:
    logs = 'logs',
    results = 'results'

snakeplusplus.configure(workflow.pathvars)

class Step(SnakeRule):
    def run(self, job, input, output, params, wildcards):
        import json                                      # local import: fine
        values = [len(str(x)) for x in range(3)]         # comprehension and builtins: fine
        helper_defined_later(values)                     # defined further down: fine
        print(np.mean(values), json.dumps(values))       # np was never imported
        self.helper()

    def helper(self):
        return undefined_function()                      # never defined

def helper_defined_later(values):
    return values

step = Step()
runall = target(step)

snakeplusplus.build(locals())
'''


def test_undefined_names_reported_before_execution(tmp_path):
    (tmp_path / 'Snakefile').write_text(UNDEFINED_NAMES_SNAKEFILE)
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1', '-n'], capture_output=True, text=True, cwd=tmp_path)
    out = p.stdout + p.stderr
    assert p.returncode != 0
    assert "Step.run" in out and "name 'np' is not defined" in out and 'line 17' in out
    assert "Step.helper" in out and "name 'undefined_function' is not defined" in out
    for fine in ('json', 'helper_defined_later', 'range', "'x'"):
        assert f"name {fine!r} is not defined" not in out if not fine.startswith("'") else f"name {fine} is not" not in out


def test_stamp_paths_one_level_per_wildcard(tmp_path):
    run_snakemake(tmp_path)
    stamps = tmp_path / '.snakemake' / 'snakeplusplus' / 'stamps'
    found = {str(f.relative_to(stamps)) for f in stamps.rglob('*') if f.is_file()}
    assert {'measure/a/job', 'double/c/job', 'make_subject_list/job', 'runall/job'} <= found
    assert len(found) == len(list((tmp_path / 'logs').iterdir()))  # one stamp per job


def test_rule_names_ending_alike_are_not_confused(tmp_path):
    snakefile = """
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field
pathvars:
    logs = 'logs',
    results = 'results'
snakeplusplus.configure(workflow.pathvars)

class Step(SnakeRule):
    result_template = 'sub-{subject}'
    class OutputModel:
        out: Path = Field('out.txt')
    def run(self, job, input, output, params, wildcards):
        open(output.out, 'w').write(self.name + ' ' + wildcards.subject)

clean = Step()
tck_clean = Step()
everything = target(tck_clean.foreach(subject=['1']), clean.foreach(subject=['2_tck']))
"""
    # the log names differ (sub-1_tck_clean, sub-2_tck_clean), but with the old stamps Snakemake
    # found sub-1_tck_clean ambiguous: rule tck_clean with subject 1, or rule clean with subject 1_tck
    p = run_targets(tmp_path, snakefile)
    assert p.returncode == 0, p.stdout + p.stderr
    assert (tmp_path / 'results/sub-1/tck_clean/out.txt').read_text() == 'tck_clean 1'
    assert (tmp_path / 'results/sub-2_tck/clean/out.txt').read_text() == 'clean 2_tck'
    # really the same log name: reported before anything runs
    p = run_targets(tmp_path, snakefile.replace("'2_tck'", "'1_tck'"), '-n')
    assert p.returncode != 0
    assert "Two jobs would use the same log file" in p.stdout + p.stderr


def test_params_as_keyword_arguments():
    from snakeplusplus import SnakeRule, Fixed, Field

    class Rule_n4bfc(SnakeRule):
        class ParamModel(Fixed):
            modality: str = Field('anat')
            iterations: int = 50

    assert Rule_n4bfc(modality='T1w').params == {'modality': 'T1w'}
    assert Rule_n4bfc(params=dict(modality='T1w')).params == {'modality': 'T1w'}   # still accepted
    assert Rule_n4bfc().params == {}
    assert Rule_n4bfc(iterations=lambda wildcards: 10).params['iterations']        # functions: checked per job
    with pytest.raises(TypeError, match='not both'):
        Rule_n4bfc(params=dict(modality='T1w'), iterations=10)
    with pytest.raises(TypeError, match=r"unknown parameter\(s\) \['modaliti'\]"):
        Rule_n4bfc(modaliti='T1w')
    with pytest.raises(ValueError, match="invalid value for parameter 'iterations'"):
        Rule_n4bfc(iterations='many')


def test_param_error_points_at_constructor_line(tmp_path):
    (tmp_path / 'Snakefile').write_text('''
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field, Fixed

pathvars:
    logs = 'logs',
    results = 'results'

snakeplusplus.configure(workflow.pathvars)

class Step(SnakeRule):
    class ParamModel(Fixed):
        modality: str = 'anat'
    def run(self, job, input, output, params, wildcards):
        pass

step = Step(modaliti='T1w')
runall = target(step)

snakeplusplus.build(locals())
''')
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1', '-n'], capture_output=True, text=True, cwd=tmp_path)
    out = p.stdout + p.stderr
    assert p.returncode != 0
    assert "unknown parameter(s) ['modaliti']" in out and 'line 17' in out


OUTPUTS_SNAKEFILE = '''
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field, Fixed

pathvars:
    logs = 'logs',
    results = 'results'

snakeplusplus.configure(workflow.pathvars)

class Produce(SnakeRule):
    result_template = '{case}'
    class OutputModel(Fixed):
        main: Path = Field('main.txt')
        extra: Path = Field('extra.txt')           # written by "a tool", never referenced in run()
        mask: Path | None = Field('mask.txt')      # optional
        n_lines: int                               # plain value, must be declared
        label: str = 'default label'               # plain value with default: optional
    def run(self, job, input, output, params, wildcards):
        if wildcards.case == 'with_mask':
            output(label='custom')
        if wildcards.case != 'nothing':
            output(n_lines=3)
        if wildcards.case != 'nothing':
            Path(output.main).write_text('main')
            (Path(output()) / 'extra.txt').write_text('extra')
        if wildcards.case == 'with_mask':
            Path(output.mask).write_text('mask')
        else:
            output.mask                            # referenced, but not created

class Consume(SnakeRule):
    result_template = '{case}'
    class InputModel(Fixed):
        mask: Path | None
        n_lines: int
        label: str
    class OutputModel(Fixed):
        seen: Path = Field('seen.txt')
    def run(self, job, input, output, params, wildcards):
        Path(output.seen).write_text(f'{input.mask} {input.n_lines} {input.label}')

produce = Produce()
consume = Consume().set_input(mask=produce.get_output('mask'), n_lines=produce.get_output('n_lines'),
                              label=produce.get_output('label'))
runall = target(consume.foreach(case=['with_mask', 'without_mask', 'nothing']))

snakeplusplus.build(locals())
'''


def test_promised_outputs(tmp_path):
    (tmp_path / 'Snakefile').write_text(OUTPUTS_SNAKEFILE)
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1'], capture_output=True, text=True, cwd=tmp_path)
    assert p.returncode == 0, p.stdout + p.stderr
    from snakeplusplus.jobmonitor import JobResult
    logs = tmp_path / 'logs'

    # all present: the unreferenced but existing output is added to the log
    res = JobResult(str(logs / 'with_mask_produce.log'))
    assert sorted(res._named_outputs) == ['extra', 'label', 'main', 'mask', 'n_lines']
    # plain values arrive downstream as values; an undeclared value with a default gets the default
    assert (tmp_path / 'results/with_mask/consume/seen.txt').read_text().endswith(' 3 custom')

    # optional output missing: no error, left out of the log, None downstream
    res = JobResult(str(logs / 'without_mask_produce.log'))
    assert sorted(res._named_outputs) == ['extra', 'main', 'n_lines']
    assert (tmp_path / 'results/without_mask/consume/seen.txt').read_text() == 'None 3 default label'

    # required outputs missing: the job fails and says which
    error = (logs / 'nothing_produce.error').read_text()
    assert 'these required outputs of Produce are missing' in error and 'main:' in error and 'extra:' in error
    assert 'n_lines: not declared' in error
    listed = error.split('are missing')[1].split('(a file output')[0]
    assert 'mask' not in listed and 'label' not in listed


def test_declared_output_with_wrong_type(tmp_path):
    (tmp_path / 'Snakefile').write_text(OUTPUTS_SNAKEFILE.replace("output(n_lines=3)", "output(n_lines='three')"))
    subprocess.run([sys.executable, '-m', 'snakemake', '-c1'], capture_output=True, text=True, cwd=tmp_path)
    error = (tmp_path / 'logs' / 'with_mask_produce.error').read_text()
    assert 'these outputs of Produce have a wrong type' in error and "n_lines" in error and "'three'" in error


def test_optional_output_needs_optional_input(tmp_path):
    from snakeplusplus import SnakeRule, Fixed, Field

    class Produce(SnakeRule):
        class OutputModel(Fixed):
            mask: Path | None = Field('mask.txt')

    class Strict(SnakeRule):
        class InputModel(Fixed):
            mask: Path

    with pytest.raises(TypeError, match='Type mismatch'):
        Strict().set_input(mask=Produce().get_output('mask'))


def test_format_command():
    from snakeplusplus.jobmonitor import format_command
    cmd = ['tckgen', 'in.mif', '-force', '-seed_image', 'seed.nii.gz', 'out.tck', '-angle', '-45',
           '-include', 'a b.nii.gz']
    assert format_command(cmd).splitlines() == [
        'tckgen', '    in.mif', '    -force', '    -seed_image seed.nii.gz', '    out.tck',
        '    -angle -45', "    -include 'a b.nii.gz'"]


def test_failed_command_log(tmp_path):
    from snakeplusplus.jobmonitor import JobMonitor, JobResult
    log = tmp_path / 'logs' / 'x.log'
    script = tmp_path / 'tool.sh'
    script.write_text('echo "tool: [ERROR] image is empty"\nexit 3\n')
    with JobMonitor(str(log), 'x') as job:
        job.run(['sh', str(script)])
    text = (tmp_path / 'logs' / 'x.error').read_text()
    assert text.count('image is empty') == 1                     # the output appears once
    assert 'sh exited with code 3' in text
    assert 'jobmonitor.py' not in text and '__init__.py' not in text   # no internal frames
    assert 'test_snakeplusplus.py' in text                       # but the caller's line is there
    assert JobResult(str(tmp_path / 'logs' / 'x.error'))._errors[0].startswith('sh exited with code 3')


def test_escape_fences():
    from snakeplusplus.jobmonitor import escape_fences
    assert escape_fences('a\n```\n  ````  \nx ```\n```python') == 'a\n    ```\n      ````  \nx ```\n```python'


def test_log_is_valid_markdown_structure(tmp_path):
    # every code block that is opened is closed, also with fence-like lines in the tool output,
    # and the output mapping is still read back correctly
    from snakeplusplus.jobmonitor import JobMonitor, JobResult
    script = tmp_path / 'tool.sh'
    script.write_text("echo 'line 1'\necho '```'\necho 'tool: [ERROR] failed'\nexit 2\n")
    log = tmp_path / 'logs' / 'x.log'
    with JobMonitor(str(log), 'x') as job:
        job.result(n=1)
        job.run(['sh', str(script)])
    text = (tmp_path / 'logs' / 'x.error').read_text()
    fences = [l for l in text.splitlines() if l.startswith('```')]
    assert len(fences) % 2 == 0, fences                       # balanced
    assert '\n    ```\n' in text                              # the tool's fence line was escaped
    assert '(log-file: x.error)' in text
    assert '```json' in text
    res = JobResult(str(tmp_path / 'logs' / 'x.error'))
    assert res._named_outputs == {'n': 1} and res._errors[0].startswith('sh exited with code 2')


CLEANUP_SNAKEFILE = """
import os, json
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Fixed, Field
pathvars:
    logs = 'logs',
    results = 'results'
snakeplusplus.configure(workflow.pathvars, config.get('params', {}))

class Clean(SnakeRule):
    class InputModel(Fixed):
        data: Path
    class OutputModel(Fixed):
        main: Path = Field('main.txt')
        opt: Path | None = Field('opt.txt')
        leftover: Path | None = Field('leftover.txt')  # never mentioned by run()
        figs: Path = Field('figs')
        data: Path = Field('data.txt')                 # an input that is edited in place
    class ParamModel(Fixed):
        make_opt: bool = True
        version: int = 1
    def run(self, job, input, output, params, wildcards):
        open(output.main, 'w').write(str(params.version))
        if params.make_opt:
            open(output.opt, 'w').write('x')
        os.makedirs(output.figs, exist_ok=True)
        open(os.path.join(output.figs, 'f.png'), 'w').write('x')
        with open(output.data, 'a') as fp:
            fp.write('+')

clean = Clean().set_input(data='results/clean/data.txt')
runall = target(clean)

snakeplusplus.build(locals())
"""


def test_rerun_removes_previous_outputs_only(tmp_path):
    import os, time
    (tmp_path / 'Snakefile').write_text(CLEANUP_SNAKEFILE)
    res = tmp_path / 'results' / 'clean'
    res.mkdir(parents=True)
    (res / 'data.txt').write_text('d')
    old = time.time() - 3600
    (res / 'leftover.txt').write_text('old')
    os.utime(res / 'leftover.txt', (old, old))

    def run(params):
        return subprocess.run([sys.executable, '-m', 'snakemake', '-s', str(tmp_path / 'Snakefile'), '-c1',
                               '--directory', str(tmp_path), '--config', f'params={json.dumps(params)}'],
                              capture_output=True, text=True)

    assert run({}).returncode == 0
    log = (tmp_path / 'logs/clean.log').read_text()
    assert '"leftover"' not in log  # an old file that run() did not mention is not an output
    assert (res / 'opt.txt').exists()

    (res / 'precious.txt').write_text('mine')        # not an output: never touched
    os.utime(res / 'main.txt', (old, old))           # listed, but older than the previous run
    p = run({'Clean': {'make_opt': False}})
    assert p.returncode == 0, p.stderr
    log = (tmp_path / 'logs/clean.log').read_text()
    assert 'Removed outputs of the previous run: opt.txt, figs/' in log
    assert 'f.png' not in log  # files inside a removed folder are not listed
    assert 'Kept outputs of the previous run that it may not have created: main.txt, data.txt' in log
    assert not (res / 'opt.txt').exists() and (res / 'figs/f.png').exists()
    assert (res / 'precious.txt').read_text() == 'mine' and (res / 'leftover.txt').read_text() == 'old'
    assert (res / 'data.txt').read_text() == 'd++'


TARGETS_SNAKEFILE = """
import os
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Fixed, Field
pathvars:
    logs = 'logs',
    results = 'results'
snakeplusplus.configure(workflow.pathvars)

class Prep(SnakeRule):
    result_template = 'sub-{subject}'
    class OutputModel(Fixed):
        out: Path = Field('prep.txt')
    def run(self, job, input, output, params, wildcards):
        scratch = job.tmpdir() / 'scratch.txt'
        scratch.write_text('tmp')
        open(output.out, 'w').write(str(scratch))

class Report(SnakeRule):
    class OutputModel(Fixed):
        out: Path = Field('report.txt')
    def run(self, job, input, output, params, wildcards):
        open(output.out, 'w').write('report')

prep = Prep()
prep.tmpdir_autodelete = False
summary = Report()

preprocessing = target(prep.foreach(subject=['a', 'b']))
everything = target(prep.foreach(subject=['a', 'b']), summary)
"""


def run_targets(tmp_path, snakefile, *targets):
    (tmp_path / 'Snakefile').write_text(snakefile + "\nsnakeplusplus.build(locals())\n")
    return subprocess.run([sys.executable, '-m', 'snakemake', '-s', str(tmp_path / 'Snakefile'), '-c1',
                           '--directory', str(tmp_path), *targets], capture_output=True, text=True)


def test_targets(tmp_path):
    # the first target is the default
    p = run_targets(tmp_path, TARGETS_SNAKEFILE)
    assert p.returncode == 0, p.stderr
    assert jobs_run(p) == ['prep', 'prep', 'preprocessing']
    # tmpdir_autodelete = False on the instance: the folder is kept and its location logged
    log = (tmp_path / 'logs/sub-a_prep.log').read_text()
    assert 'Temporary folder kept: ' in log
    assert Path((tmp_path / 'results/sub-a/prep/prep.txt').read_text()).exists()
    # a named target
    p = run_targets(tmp_path, TARGETS_SNAKEFILE, 'everything')
    assert p.returncode == 0, p.stderr
    assert jobs_run(p) == ['everything', 'summary']


def test_target_needs_foreach_for_wildcards(tmp_path):
    p = run_targets(tmp_path, TARGETS_SNAKEFILE.replace("preprocessing = target(prep.foreach(subject=['a', 'b']))",
                                                        "preprocessing = target(prep)"))
    assert p.returncode != 0
    assert 'target(): rule Prep has wildcards {subject}; use foreach(...)' in p.stderr


def test_read_log_header(tmp_path):
    from snakeplusplus.jobmonitor import read_log_header
    new = tmp_path / 'new.log'
    new.write_text('"qsiprep(Qsiprep)<subject=01,session=1>" started at 2026-12-01 14:55:27, saving output to\n'
                   'results/sub-01/ses-1/qsiprep/\nand using wildcards, parameters\n'
                   '[{"session": "1", "subject": "01"}, {"resolution": 2.0}]\n')
    h = read_log_header(new)
    assert (h['rule'], h['cls'], h['prefix']) == ('qsiprep', 'Qsiprep', 'results/sub-01/ses-1/qsiprep/')
    assert h['wildcards'] == {'session': '1', 'subject': '01'} and h['params'] == {'resolution': 2.0}
    assert h['started'].isoformat() == '2026-12-01T14:55:27'
    old = tmp_path / 'old.log'   # logged by earlier versions: parameters only, or two empty lines
    old.write_text('"qsiprep(Qsiprep)<subject=01>" started at 2026-10-01 10:00:00, saving output to\n'
                   'results/sub-01/qsiprep/\nand using parameters\n{"resolution": 2.0}\n')
    h = read_log_header(old)   # the wildcards from the first line
    assert (h['cls'], h['wildcards'], h['params']) == ('Qsiprep', {'subject': '01'}, {'resolution': 2.0})
    old.write_text('"everything" started at 2026-10-01 10:00:00, saving output to\nresults/everything/\n\n\n')
    h = read_log_header(old)
    assert (h['rule'], h['cls'], h['wildcards'], h['params']) == ('everything', None, None, {})
    assert h['code_version'] is None and h['inputs'] is None
    versioned = tmp_path / 'versioned.log'
    versioned.write_text('"qsiprep(Qsiprep v12)<subject=01>" started at 2026-12-01 14:55:27, saving output to\n'
                         'results/sub-01/qsiprep/\nand using wildcards, parameters\n[{"subject": "01"}, {}]\n'
                         'and inputs\n```json\n{"t1w": "../anat/t1w.nii"}\n```\n[0:00:00] Running command:\n')
    h = read_log_header(versioned)
    assert (h['rule'], h['cls'], h['code_version'], h['wildcards']) == ('qsiprep', 'Qsiprep', 12, {'subject': '01'})
    assert h['inputs'] == '{"t1w": "../anat/t1w.nii"}'
    other = tmp_path / 'other.log'
    other.write_text('Building DAG of jobs...\n')
    assert read_log_header(other) is None and read_log_header(tmp_path / 'missing.log') is None


REUSE_RULE = """
from pathlib import Path
from snakeplusplus import SnakeRule, Field
class Prep(SnakeRule):
    result_template = 'sub-{subject}/{rule}'
    class ParamModel:
        resolution: float = 2.0
    class OutputModel:
        dwi: Path = Field('dwi.txt')
    def run(self, job, input, output, params, wildcards):
        output.dwi.write_text(f'{wildcards.subject} {params.resolution}')
"""

REUSE_OLD = """
import snakeplusplus
from snakeplusplus import target
from prep_rule import Prep
snakeplusplus.configure(dict(logs='logs', results='results'), config.get('params'))
prep = Prep()
everything = target(prep.foreach(subject=['01', '02']))
snakeplusplus.build(locals())
"""

REUSE_NEW = """
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, Field, target
from prep_rule import Prep
snakeplusplus.configure(dict(logs='logs', results='results'), config.get('params'))

class Fod(SnakeRule):
    result_template = 'sub-{subject}/{rule}'
    class InputModel:
        dwi: Path
    class OutputModel:
        fod: Path = Field('fod.txt')
    def run(self, job, input, output, params, wildcards):
        output.fod.write_text(str(input.dwi) + ': ' + input.dwi.read_text())

prep = Prep().reuse_from(OLD)
fod = Fod().set_input(dwi=prep.get_output('dwi'))
everything = target(fod.foreach(subject=['01', '02', '03']))
snakeplusplus.build(locals())
"""


def test_reuse_from(tmp_path):
    old, new = tmp_path / 'old', tmp_path / 'new'
    for folder in (old, new):
        folder.mkdir()
        (folder / 'prep_rule.py').write_text(REUSE_RULE)
    (old / 'Snakefile').write_text(REUSE_OLD)
    (new / 'Snakefile').write_text(REUSE_NEW.replace('OLD', repr(str(old))))
    snakemake = lambda cwd, *args: subprocess.run([sys.executable, '-m', 'snakemake', '-c1', *args],
                                                  capture_output=True, text=True, cwd=cwd)
    p = snakemake(old)
    assert p.returncode == 0, p.stdout + p.stderr
    before = {f: f.stat().st_mtime_ns for f in old.rglob('*') if f.is_file()}

    # 01 and 02 are reused, 03 runs here
    p = snakemake(new)
    assert p.returncode == 0, p.stdout + p.stderr
    assert jobs_run(p) == ['everything', 'fod', 'fod', 'fod', 'prep']
    assert (f"Note: job sub-03_prep is not reused from {old}, because it has not completed there; "
            f"it runs here") in p.stderr
    assert (new / 'results/sub-01/fod/fod.txt').read_text() == f'{old}/results/sub-01/prep/dwi.txt: 01 2.0'
    assert (new / 'results/sub-03/fod/fod.txt').read_text() == 'results/sub-03/prep/dwi.txt: 03 2.0'
    assert not (new / 'logs/sub-01_prep.log').exists()
    assert {f: f.stat().st_mtime_ns for f in old.rglob('*') if f.is_file()} == before   # read-only

    # other parameters: not reused
    p = snakemake(new, '-n', '--config', 'params={"Prep": {"resolution": 1.25}}')
    assert ("Note: job sub-01_prep is not reused from " + str(old) +
            ", because its parameters differ: resolution 2.0 there, 1.25 here; it runs here") in p.stderr

    # another code version: not reused
    (new / 'prep_rule.py').write_text(REUSE_RULE.replace("class Prep(SnakeRule):", "class Prep(SnakeRule):\n    code_version = 2"))
    p = snakemake(new, '-n')
    assert ("Note: job sub-01_prep is not reused from " + str(old) +
            ", because its code version differs: no version there, v2 here; it runs here") in p.stderr
    (new / 'prep_rule.py').write_text(REUSE_RULE)

    # a job there that runs again makes the jobs here that use it outdated
    import time
    time.sleep(1)
    p = snakemake(old, '--forcerun', 'prep', '--until', 'prep')
    assert p.returncode == 0, p.stdout + p.stderr
    p = snakemake(new)
    assert p.returncode == 0, p.stdout + p.stderr
    assert jobs_run(p) == ['everything', 'fod', 'fod']

    # a job that failed there runs here
    (old / 'logs/sub-02_prep.log').rename(old / 'logs/sub-02_prep.error')
    p = snakemake(new, '-n')
    assert "Note: job sub-02_prep is not reused" in p.stderr and 'because it has not completed there' in p.stderr


CODE_VERSION_SNAKEFILE = """
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, Field, JobLoop, target
snakeplusplus.configure(dict(logs='logs', results='results'))

class Up(SnakeRule):
    result_template = 'sub-{subject}'
    class OutputModel:
        x: Path = Field('x.txt')
        n: int
    def run(self, job, input, output, params, wildcards):
        output.x.write_text(wildcards.subject)
        output(n=len(wildcards.subject))

class Down(SnakeRule):
    VERSION
    result_template = 'sub-{subject}'
    class InputModel:
        x: Path
        n: int
        all: JobLoop[Path]
        text: Path
        nothing: Path | None = None
    class OutputModel:
        y: Path = Field('y.txt')
    def run(self, job, input, output, params, wildcards):
        output.y.write_text(input.x.read_text())

up = Up()
down = Down().set_input(x=up.get_output('x'), n=up.get_output('n'),
                        all=up.foreach(subject=['01', '02', '03', '04']).get_output('x'), text='data.txt')
everything = target(down.foreach(subject=['01']))
snakeplusplus.build(locals())
"""


def test_code_version(tmp_path):
    (tmp_path / 'data.txt').write_text('data')
    def run(version, *args):
        (tmp_path / 'Snakefile').write_text(CODE_VERSION_SNAKEFILE.replace('VERSION', version))
        p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1', *args], cwd=tmp_path,
                           capture_output=True, text=True)
        return p, sorted(j for j in jobs_run(p) if j != 'everything')
    p, jobs = run('pass')
    assert p.returncode == 0, p.stdout + p.stderr
    log = (tmp_path / 'logs/sub-01_down.log').read_text().splitlines()
    assert log[0].startswith('"down(Down)<subject=01>" started at')
    # the inputs, for people: relative to the job's result folder, a list cut short
    assert log[4:8] == ['and inputs', '```json', '{"x": "../up/x.txt", "n": 2, "all": ["../up/x.txt", '
                        '"../../sub-02/up/x.txt", "… 2 more"], "text": "data.txt"}', '```'], log[:8]
    assert log[8].startswith('[0:00:')   # the body follows
    # a code version reruns the jobs of the class, and what depends on them; not those upstream
    p, jobs = run('code_version = 1')
    assert p.returncode == 0 and jobs == ['down'], p.stdout + p.stderr
    assert (tmp_path / 'logs/sub-01_down.log').read_text().startswith('"down(Down v1)<subject=01>" started at')
    from snakeplusplus.jobmonitor import read_log_header
    assert read_log_header(tmp_path / 'logs/sub-01_down.log')['code_version'] == 1
    p, jobs = run('code_version = 1')
    assert p.returncode == 0 and jobs == [], p.stdout + p.stderr        # no change: nothing to do
    p, jobs = run('code_version = 2')
    assert p.returncode == 0 and jobs == ['down'], p.stdout + p.stderr
    p, _ = run('code_version = 0', '-n')
    assert "Down.code_version must be a positive whole number, e.g. 2, or None; got 0" in p.stdout + p.stderr


def test_reuse_from_with_presets(tmp_path):
    old, new = tmp_path / 'old', tmp_path / 'new'
    for folder in (old, new):
        folder.mkdir()
        (folder / 'prep_rule.py').write_text(REUSE_RULE)
    with_presets = lambda snakefile: snakefile.replace(
        "config.get('params'))", "config.get('params'), presets=config.get('presets'), variants=config.get('variants'))")
    (old / 'Snakefile').write_text(with_presets(REUSE_OLD))
    (new / 'Snakefile').write_text(with_presets(REUSE_NEW.replace('OLD', repr(str(old)))))

    def run(cwd, config, *args):
        (cwd / 'config.yaml').write_text(config)
        p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1', '--configfile', 'config.yaml', *args],
                           capture_output=True, text=True, cwd=cwd)
        return p, sorted(jobs_run(p))
    # the other pipeline: the base variant, and a preset that it calls 'fine'
    p, _ = run(old, 'presets:\n  fine: {Prep: {resolution: 1.25}}\nvariants: [[], fine]\n')
    assert p.returncode == 0, p.stdout + p.stderr
    assert (old / 'results/sub-01/prep(fine)/dwi.txt').read_text() == '01 1.25'
    # here, the same parameters under another name: reused; a preset that does not change Prep:
    # its jobs are the base variant's, reused too; other parameters: they run here
    p, jobs = run(new, 'presets:\n  hires: {Prep: {resolution: 1.25}}\n  coarse: {Prep: {resolution: 3.0}}\n'
                       'variants: [[], hires, coarse]\n')
    assert p.returncode == 0, p.stdout + p.stderr
    # here: the 'coarse' jobs of subjects 01-03, and subject 03 (not there) for the base and 'hires'
    assert jobs.count('prep') == 5
    assert 'Note: job sub-01_prep(coarse) is not reused' in p.stderr and 'resolution 2.0 there, 3.0 here' in p.stderr
    assert 'sub-01_prep(hires) is not reused' not in p.stderr and 'sub-01_prep is not reused' not in p.stderr
    assert (new / 'results/sub-01/fod(hires)/fod.txt').read_text() == f'{old}/results/sub-01/prep(fine)/dwi.txt: 01 1.25'
    assert (new / 'results/sub-01/fod/fod.txt').read_text() == f'{old}/results/sub-01/prep/dwi.txt: 01 2.0'


def test_reuse_from_is_checked(tmp_path):
    old, new = tmp_path / 'old', tmp_path / 'new'
    for folder in (old, new):
        folder.mkdir()
        (folder / 'prep_rule.py').write_text(REUSE_RULE)
    (old / 'Snakefile').write_text(REUSE_OLD.replace("prep = Prep()", "prep = Prep()\nprep_fine = Prep(resolution=1.0)")
                                   .replace("prep.foreach(subject=['01', '02'])",
                                            "prep.foreach(subject=['01']), prep_fine.foreach(subject=['01'])"))
    snakemake = lambda cwd, *args: subprocess.run([sys.executable, '-m', 'snakemake', '-c1', *args],
                                                  capture_output=True, text=True, cwd=cwd)
    p = snakemake(old)
    assert p.returncode == 0, p.stdout + p.stderr
    snakefile = REUSE_NEW.replace('OLD', repr(str(old)))
    cases = [
        (snakefile, f"Prep().reuse_from('{old}'): the pipeline there has several rules of class Prep: prep, "
                    f"prep_fine; choose one with instance=..."),
        (snakefile.replace("reuse_from(OLD)".replace('OLD', repr(str(old))),
                           f"reuse_from({str(old)!r}, logs='journal')"),
         f"the log folder {old}/journal does not exist"),
        (f"""
import snakeplusplus
from snakeplusplus import target
from prep_rule import Prep
snakeplusplus.configure(dict(logs='logs', results='results'))
Prep.result_template = 'sub-{{subject}}/ses-{{session}}/{{rule}}'
prep = Prep().reuse_from({str(old)!r}, instance='prep')
everything = target(prep.foreach(subject=['01']).foreach(session=['1']))
snakeplusplus.build(locals())
""", "its Prep jobs have the wildcard(s) subject, this rule has session, subject: their results cannot be matched"),
    ]
    for code, message in cases:
        (new / 'Snakefile').write_text(code)
        p = snakemake(new, '-n')
        assert p.returncode != 0, code
        assert message in p.stdout + p.stderr, (message, (p.stdout + p.stderr)[-800:])
    # with instance=, the other rule's jobs are reused
    (new / 'Snakefile').write_text(snakefile.replace(f"reuse_from({str(old)!r})", f"reuse_from({str(old)!r}, instance='prep_fine')")
                                   .replace("params={\"Prep\"", "x").replace("config.get('params')", "{'Prep': {'resolution': 1.0}}"))
    p = snakemake(new, '-n')
    assert p.returncode == 0, p.stdout + p.stderr
    assert 'sub-01_prep is not reused' not in p.stderr and 'sub-02_prep is not reused' in p.stderr


CONDA_SNAKEFILE = """
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, Field, target
snakeplusplus.configure(dict(logs='logs', results='results'))
class Tool(SnakeRule):
    conda_env = 'envs/tool.yaml'
    class OutputModel:
        out: Path = Field('out.txt')
    def run(self, job, input, output, params, wildcards):
        job.run(['touch', output.out])
tool = Tool()
snakeplusplus.build(locals())
"""


def test_conda_env_needs_conda(tmp_path):
    (tmp_path / 'Snakefile').write_text(CONDA_SNAKEFILE)
    (tmp_path / 'envs').mkdir()
    (tmp_path / 'envs/tool.yaml').write_text('dependencies: [python]\n')
    snakemake = lambda *args: subprocess.run([sys.executable, '-m', 'snakemake', '-c1', '-n', *args],
                                             capture_output=True, text=True, cwd=tmp_path)
    p = snakemake()
    assert p.returncode != 0
    assert ("Rule(s) tool have a conda_env, but Snakemake runs without conda, so their commands would run "
            "in the current environment instead. Add `use-conda: true` to the pipeline's profile, "
            "workflow/profiles/default/config.yaml, or run snakemake with --use-conda.") in p.stdout + p.stderr
    for args in (['--use-conda'], ['--sdm', 'conda', 'apptainer']):
        p = snakemake(*args)
        assert 'have a conda_env, but Snakemake runs without conda' not in p.stdout + p.stderr, args


def test_named_targets(tmp_path):
    # targets made in a loop, named with name=; the first target made stays the default
    loop = ("for s in ['a', 'b']:\n"
            "    target(prep.where(subject=s), name=f'subject_{s}')\n")
    snakefile = TARGETS_SNAKEFILE + loop + "named = target(summary, name='summary_only')\n"
    p = run_targets(tmp_path, snakefile, 'subject_b')
    assert p.returncode == 0, p.stderr
    assert jobs_run(p) == ['prep', 'subject_b']
    assert (tmp_path / 'results/subject_b/timeline.html').exists()
    assert (tmp_path / 'logs/subject_b.log').exists()
    # stored in a variable as well: known by its name only
    p = run_targets(tmp_path, snakefile, 'summary_only')
    assert p.returncode == 0, p.stderr
    p = run_targets(tmp_path, snakefile, 'named', '-n')
    assert p.returncode != 0
    # the default target is still the first one made
    p = run_targets(tmp_path, snakefile, '-n')
    assert p.returncode == 0, p.stderr
    assert 'preprocessing' in p.stdout and 'subject_a' not in p.stdout
    # a named target before the others becomes the default
    first = TARGETS_SNAKEFILE.replace("preprocessing = target(",
                                      "target(summary, name='early')\npreprocessing = target(")
    p = run_targets(tmp_path, first, '-n')
    assert p.returncode == 0, p.stderr
    assert 'early' in p.stdout and 'preprocessing' not in p.stdout


def test_named_targets_are_checked(tmp_path):
    cases = [("target(summary, name='everything')", "target(name='everything'): this name is already the name of a rule or target"),
             ("target(summary, name='x')\ntarget(summary, name='x')", "target(name='x'): there is already a target with this name"),
             ("target(summary, name='cohort-A')", "target(name='cohort-A'): a target name must be a valid Python name"),
             ("target(summary, name='all')", "'all' would hide Python's built-in all()")]
    for code, message in cases:
        p = run_targets(tmp_path, TARGETS_SNAKEFILE + code + "\n", '-n')
        assert p.returncode != 0, code
        assert message in p.stdout + p.stderr, (code, p.stderr[-500:])


def test_rule_names_that_would_break_snakemake(tmp_path):
    p = run_targets(tmp_path, TARGETS_SNAKEFILE.replace('everything =', 'all =').replace('summary', 'touch'), '-n')
    assert p.returncode != 0
    out = p.stdout + p.stderr
    assert "'all' would hide Python's built-in all()" in out
    assert "'touch' would replace Snakemake's own 'touch'" in out


def test_tmpdir_is_removed_by_default(tmp_path):
    p = run_targets(tmp_path, TARGETS_SNAKEFILE.replace('prep.tmpdir_autodelete = False\n', ''))
    assert p.returncode == 0, p.stderr
    assert 'Temporary folder' not in (tmp_path / 'logs/sub-a_prep.log').read_text()
    assert not Path((tmp_path / 'results/sub-a/prep/prep.txt').read_text()).exists()


PREFIX_SNAKEFILE = """
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Fixed, Field, PathPrefix
pathvars:
    logs = 'logs',
    results = 'results'
snakeplusplus.configure(workflow.pathvars, config.get('params', {}))

class Track(SnakeRule):
    result_template = '{tract}/{hemi}'
    class OutputModel(Fixed):
        prefix: PathPrefix = Field('{tract}({hemi})_')
    class ParamModel(Fixed):
        files: list[str] = ['tracts.tck', 'stats.txt']
    def run(self, job, input, output, params, wildcards):
        for name in params.files:
            open(f'{output.prefix}{name}', 'w').write(name)

class Count(SnakeRule):
    class InputModel(Fixed):
        prefix: PathPrefix
    class OutputModel(Fixed):
        n: Path = Field('n.txt')
    def run(self, job, input, output, params, wildcards):
        open(output.n, 'w').write(str(len(input.prefix.matches())))

track = Track()
count = Count().set_input(prefix=track.where(tract='AF', hemi='L').get_output('prefix'))
everything = target(count)
"""


def test_path_prefix(tmp_path):
    def run(params=None):
        return run_targets(tmp_path, PREFIX_SNAKEFILE, '--config', f'params={json.dumps(params or {})}')
    p = run()
    assert p.returncode == 0, p.stderr
    res = tmp_path / 'results/AF/L/track'
    assert sorted(f.name for f in res.iterdir()) == ['AF(L)_stats.txt', 'AF(L)_tracts.tck']
    assert (tmp_path / 'results/count/n.txt').read_text() == '2'
    assert '"prefix": "AF(L)_"' in (tmp_path / 'logs/AF_L_track.log').read_text()

    # rerun with fewer files: the files of the previous run are removed first
    p = run({'Track': {'files': ['tracts.tck']}})
    assert p.returncode == 0, p.stderr
    assert sorted(f.name for f in res.iterdir()) == ['AF(L)_tracts.tck']
    assert 'Removed outputs of the previous run: AF(L)_stats.txt, AF(L)_tracts.tck' in (tmp_path / 'logs/AF_L_track.log').read_text()
    assert (tmp_path / 'results/count/n.txt').read_text() == '1'

    # no files at all: the prefix output is missing
    p = run({'Track': {'files': []}})
    assert p.returncode == 0, p.stderr
    assert 'prefix: results/AF/L/track/AF(L)_* (no files with this prefix were created)' in (tmp_path / 'logs/AF_L_track.error').read_text()


DYNAMIC_SNAKEFILE = """
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field
pathvars:
    logs = 'logs',
    results = 'results'
snakeplusplus.configure(workflow.pathvars)

class Track(SnakeRule):
    class OutputModel:                       # no base class: becomes a Fixed model
        DRT_L: Path = Field('left.txt')
        DRT_R: Path = Field('right.txt')
    def run(self, job, input, output, params, wildcards):
        open(output.DRT_L, 'w').write('L')
        open(output.DRT_R, 'w').write('R')

class Filter(SnakeRule):
    result_template = '{hemi}'
    class InputModel:
        tck: Path
    class OutputModel:
        out: Path = Field('out.txt')
    def run(self, job, input, output, params, wildcards):
        open(output.out, 'w').write(open(input.tck).read())

track = Track()
filter_ = Filter().set_input(
    tck=lambda wildcards: track.get_output(f'DRT_{wildcards.hemi}'),  # a connection chosen per job
)
everything = target(filter_.foreach(hemi=['L', 'R']))
"""


def test_dynamic_connection_and_plain_model_classes(tmp_path):
    p = run_targets(tmp_path, DYNAMIC_SNAKEFILE)
    assert p.returncode == 0, p.stderr
    assert (tmp_path / 'results/L/filter_/out.txt').read_text() == 'L'
    assert (tmp_path / 'results/R/filter_/out.txt').read_text() == 'R'
    # the connection is part of the job graph: deleting the upstream log reruns the downstream jobs
    (tmp_path / 'logs/track.log').unlink()
    p = run_targets(tmp_path, DYNAMIC_SNAKEFILE)
    assert jobs_run(p) == ['everything', 'filter_', 'filter_', 'track']


def test_output_key_pattern(tmp_path):
    snakefile = DYNAMIC_SNAKEFILE.replace(
        "tck=lambda wildcards: track.get_output(f'DRT_{wildcards.hemi}'),  # a connection chosen per job",
        "tck=track.get_output('DRT_{hemi}'),")
    p = run_targets(tmp_path, snakefile)
    assert p.returncode == 0, p.stderr
    assert (tmp_path / 'results/L/filter_/out.txt').read_text() == 'L'
    assert (tmp_path / 'results/R/filter_/out.txt').read_text() == 'R'
    # checked when the Snakefile is loaded
    p = run_targets(tmp_path, snakefile.replace("'DRT_{hemi}'", "'DRT_{side}'"), '-n')
    assert "Filter.tck: get_output('DRT_{side}') uses {side}, which is not a wildcard of Filter" in p.stdout + p.stderr
    p = run_targets(tmp_path, snakefile.replace("'DRT_{hemi}'", "'FOD_{hemi}'"), '-n')
    assert "Track has no output that matches 'FOD_{hemi}'" in p.stdout + p.stderr
    # a wildcard value without matching output: reported in the job's log
    p = run_targets(tmp_path, snakefile.replace("hemi=['L', 'R']", "hemi=['L', 'X']"))
    assert p.returncode == 0, p.stderr
    assert "Track has no output 'DRT_X'" in (tmp_path / 'logs/X_filter_.error').read_text()


def test_model_with_other_base_class_is_rejected(tmp_path):
    p = run_targets(tmp_path, DYNAMIC_SNAKEFILE.replace('class InputModel:', 'class InputModel(dict):'), '-n')
    assert p.returncode != 0
    assert 'Filter.InputModel must be a class without base class, or derive from Fixed or Extensible' in p.stdout + p.stderr


def test_output_missing_from_log_uses_default_name(tmp_path):
    # e.g. a log written by an older version, which only listed the outputs that run() referred to
    snakefile = DYNAMIC_SNAKEFILE.replace(
        "tck=lambda wildcards: track.get_output(f'DRT_{wildcards.hemi}'),  # a connection chosen per job",
        "tck=track.get_output('DRT_{hemi}'),")
    assert run_targets(tmp_path, snakefile).returncode == 0
    log = tmp_path / 'logs/track.log'
    log.write_text(log.read_text().replace('"DRT_L": "left.txt",', ''))
    assert '"DRT_L"' not in log.read_text()
    for f in (tmp_path / 'logs').glob('*filter_*'):
        f.unlink()
    p = run_targets(tmp_path, snakefile)
    assert p.returncode == 0, p.stderr
    assert jobs_run(p) == ['everything', 'filter_', 'filter_']  # track itself is not rerun
    assert (tmp_path / 'results/L/filter_/out.txt').read_text() == 'L'

    # and if the file is not there either: a clear message
    (tmp_path / 'results/track/left.txt').unlink()
    (tmp_path / 'logs/L_filter_.log').unlink()
    p = run_targets(tmp_path, snakefile)
    assert p.returncode == 0, p.stderr
    error = (tmp_path / 'logs/L_filter_.error').read_text()
    assert "Track did not produce its output 'DRT_L' (expected " in error and 'results/track/left.txt; log-file: ' in error


TEMPLATE_SNAKEFILE = """
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field
pathvars:
    logs = 'logs',
    results = 'results'
snakeplusplus.configure(workflow.pathvars)

class Track(SnakeRule):
    result_template = 'sub-{subject}/tract-{tract}/{hemi}_*'
    class OutputModel:
        tracts: Path = Field('tracts.tck')
    def run(self, job, input, output, params, wildcards):
        open(output.tracts, 'w').write('x')

track = Track()
everything = target(track.where(subject='01', tract='AF').foreach(hemi=['L', 'R']))
"""


def test_result_template_with_prefix(tmp_path):
    p = run_targets(tmp_path, TEMPLATE_SNAKEFILE)
    assert p.returncode == 0, p.stdout + p.stderr
    assert sorted(f.name for f in (tmp_path / 'results/sub-01/tract-AF').iterdir()) == \
        ['L_track_tracts.tck', 'R_track_tracts.tck']
    assert (tmp_path / 'logs/sub-01_tract-AF_L_track.log').exists()


def test_log_template(tmp_path):
    p = run_targets(tmp_path, TEMPLATE_SNAKEFILE.replace(
        "    result_template = 'sub-{subject}/tract-{tract}/{hemi}_*'",
        "    result_template = 'sub-{subject}/tract-{tract}/{hemi}_*'\n    log_template = 'sub-{subject}/{rule}_{tract}{hemi}'"))
    assert p.returncode != 0  # two wildcards next to each other
    assert "two wildcards without anything between them" in p.stdout + p.stderr
    p = run_targets(tmp_path, TEMPLATE_SNAKEFILE.replace(
        "    result_template = 'sub-{subject}/tract-{tract}/{hemi}_*'",
        "    result_template = 'sub-{subject}/tract-{tract}/{hemi}_*'\n    log_template = 'sub-{subject}/{rule}_{tract}'"), '-n')
    assert "must have the same wildcards as result_template" in p.stdout + p.stderr
    p = run_targets(tmp_path, TEMPLATE_SNAKEFILE.replace(
        "    result_template = 'sub-{subject}/tract-{tract}/{hemi}_*'",
        "    result_template = 'sub-{subject}/tract-{tract}/{hemi}_*'\n    log_template = 'sub-{subject}/{rule}_{tract}_{hemi}'"))
    assert p.returncode == 0, p.stdout + p.stderr
    assert sorted(f.name for f in (tmp_path / 'logs/sub-01').iterdir()) == ['track_AF_L.log', 'track_AF_R.log']


def test_wildcard_model_is_no_longer_supported(tmp_path):
    p = run_targets(tmp_path, TEMPLATE_SNAKEFILE.replace(
        "    result_template = 'sub-{subject}/tract-{tract}/{hemi}_*'",
        "    class WildcardModel(Fixed):\n        subject: str = Field('sub-{}')\n        hemi: str = Field('{}')").replace(
        "import SnakeRule, target, Field", "import SnakeRule, target, Field, Fixed"), '-n')
    assert p.returncode != 0
    out = p.stdout + p.stderr
    assert "Track: WildcardModel is no longer supported. Use instead:" in out
    assert "result_template = 'sub-{subject}/{hemi}'" in out


def test_wildcard_value_with_slash(tmp_path):
    p = run_targets(tmp_path, TEMPLATE_SNAKEFILE.replace("hemi=['L', 'R']", "hemi=['L', 'R/x']"), '-n')
    assert p.returncode != 0
    assert "wildcard hemi='R/x' is not allowed" in p.stdout + p.stderr


def test_two_jobs_with_the_same_log_name(tmp_path):
    # subject 'a_ses-1' with session '2', and subject 'a' with session '1_ses-2'
    snakefile = TEMPLATE_SNAKEFILE.replace("'sub-{subject}/tract-{tract}/{hemi}_*'", "'sub-{subject}_ses-{tract}/{hemi}_*'") \
        .replace("track.where(subject='01', tract='AF').foreach(hemi=['L', 'R'])",
                 "track.foreach([dict(subject='a_ses-1', tract='2', hemi='L'), dict(subject='a', tract='1_ses-2', hemi='L')])")
    p = run_targets(tmp_path, snakefile, '-n')
    assert p.returncode != 0
    assert "Two jobs would use the same log file" in p.stdout + p.stderr


def test_bids_style_template_gives_short_log_names(tmp_path):
    p = run_targets(tmp_path, TEMPLATE_SNAKEFILE.replace(
        "'sub-{subject}/tract-{tract}/{hemi}_*'", "'sub-{subject}/tract-{tract}/sub-{subject}_tract-{tract}_{hemi}_*'"))
    assert p.returncode == 0, p.stdout + p.stderr
    assert sorted(f.name for f in (tmp_path / 'results/sub-01/tract-AF').iterdir()) == \
        ['sub-01_tract-AF_L_track_tracts.tck', 'sub-01_tract-AF_R_track_tracts.tck']
    assert sorted(f.name for f in (tmp_path / 'logs').iterdir()) == \
        ['everything.log', 'sub-01_tract-AF_L_track.log', 'sub-01_tract-AF_R_track.log']


def test_log_name_template():
    from snakeplusplus import _log_name_template
    assert _log_name_template('sub-{subject}/') == 'sub-{subject}_{rule}'
    assert _log_name_template('sub-{subject}/{hemi}_*') == 'sub-{subject}_{hemi}_{rule}'
    assert _log_name_template('sub-{s}/ses-{t}/sub-{s}_ses-{t}_*') == 'sub-{s}_ses-{t}_{rule}'
    assert _log_name_template('derivatives/sub-{s}/') == 'sub-{s}_{rule}'      # a fixed folder adds nothing
    assert _log_name_template('{rule}/sub-{s}/') == '{rule}_sub-{s}'          # the rule name always stays
    assert _log_name_template('') == '{rule}'


def test_hint_for_wildcard_model():
    from snakeplusplus import _template_from_wildcard_model, Fixed, Field

    class Plain:
        subject: str = Field('sub-{}')

    class Pydantic(Fixed):
        subject: str = Field('sub-{}')
        session: str = Field('ses-{}')

    assert _template_from_wildcard_model(Plain) == 'sub-{subject}'
    assert _template_from_wildcard_model(Pydantic) == 'sub-{subject}/ses-{session}'


def test_path_prefix_with_empty_name_is_the_jobs_prefix(tmp_path):
    snakefile = PREFIX_SNAKEFILE.replace("    result_template = '{tract}/{hemi}'", "    result_template = '{tract}/{hemi}_*'") \
                                .replace("prefix: PathPrefix = Field('{tract}({hemi})_')", "prefix: PathPrefix = Field('')")
    def run(params=None):
        return run_targets(tmp_path, snakefile, '--config', f'params={json.dumps(params or {})}')
    p = run()
    assert p.returncode == 0, p.stdout + p.stderr
    res = tmp_path / 'results/AF'
    assert sorted(f.name for f in res.iterdir()) == ['L_track_stats.txt', 'L_track_tracts.tck']
    log = (tmp_path / 'logs/AF_L_track.log').read_text()
    assert '"prefix": ""' in log and "Output 'prefix': L_track_stats.txt, L_track_tracts.tck" in log
    assert (tmp_path / 'results/count/n.txt').read_text() == '2'
    # rerun with fewer files: the files of the previous run are removed
    p = run({'Track': {'files': ['tracts.tck']}})
    assert p.returncode == 0, p.stdout + p.stderr
    assert sorted(f.name for f in res.iterdir()) == ['L_track_tracts.tck']


THREADS_SNAKEFILE = """
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field
pathvars:
    logs = 'logs',
    results = 'results'
snakeplusplus.configure(workflow.pathvars)

class Tool(SnakeRule):
    threads_budget = 'cores/2'
    class OutputModel:
        n: Path = Field('threads.txt')
    def run(self, job, input, output, params, wildcards):
        open(output.n, 'w').write(str(job.threads))

tool = Tool()
"""


def test_threads_budget_and_job_threads(tmp_path):
    def threads(snakefile, cores):
        p = run_targets(tmp_path, snakefile, f'-c{cores}', '--forceall')
        assert p.returncode == 0, p.stdout + p.stderr
        return (tmp_path / 'results/tool/threads.txt').read_text()
    assert threads(THREADS_SNAKEFILE, 4) == '2'                                    # cores/2
    assert threads(THREADS_SNAKEFILE.replace("'cores/2'", "'cores-2'"), 3) == '1'  # at least 1
    assert threads(THREADS_SNAKEFILE.replace("'cores/2'", "8"), 3) == '3'          # at most -c
    assert threads(THREADS_SNAKEFILE.replace("    threads_budget = 'cores/2'\n", ""), 4) == '1'  # default


def test_old_threads_attribute_and_bad_expressions(tmp_path):
    p = run_targets(tmp_path, THREADS_SNAKEFILE.replace("threads_budget = 'cores/2'", "threads = 8"), '-n')
    assert p.returncode != 0
    out = p.stdout + p.stderr
    assert "Tool: 'threads' is now called 'threads_budget'" in out and "threads_budget = 8" in out
    p = run_targets(tmp_path, THREADS_SNAKEFILE.replace("'cores/2'", "'half'"), '-n')
    assert "Tool.threads_budget = 'half' is not a valid expression" in p.stdout + p.stderr


TUTORIAL = HERE.parent / 'examples' / 'tutorial'


def run_tutorial(tmp_path, step, *extra):
    return subprocess.run([sys.executable, '-m', 'snakemake', '-s', str(TUTORIAL / f'{step}.smk'), '-c1',
                           '--directory', str(tmp_path), *extra], capture_output=True, text=True)


def test_tutorial_step1(tmp_path):
    p = run_tutorial(tmp_path, 'step1')
    assert p.returncode == 0, p.stderr
    assert sorted(str(f.relative_to(tmp_path)) for f in tmp_path.glob('[lr]*/**/*') if f.is_file()) == [
        'logs/Bonjour_say_hello.log', 'logs/Hello_say_hello.log', 'logs/Hola_say_hello.log', 'logs/everything.log',
        'results/Bonjour/say_hello/hello.txt', 'results/Hello/say_hello/hello.txt', 'results/Hola/say_hello/hello.txt',
        'results/everything/diagram.html', 'results/everything/timeline.html']
    assert jobs_run(run_tutorial(tmp_path, 'step1')) == []
    (tmp_path / 'logs/Hola_say_hello.log').unlink()
    assert jobs_run(run_tutorial(tmp_path, 'step1')) == ['everything', 'say_hello']


def test_tutorial_steps_2_to_4(tmp_path):
    p = run_tutorial(tmp_path, 'step2')
    assert p.returncode == 0, p.stderr
    log = (tmp_path / 'logs/Hello_convert_to_upper.log').read_text()
    assert "tr '[:lower:]' '[:upper:]'" in log and 'Output:' not in log  # no empty output block
    assert (tmp_path / 'results/Hola/convert_to_upper/upper.txt').read_text() == 'HOLA\n'
    # step 3 after step 2: only the new rule and the target run
    assert jobs_run(run_tutorial(tmp_path, 'step3')) == ['collect_greetings', 'everything']
    result = tmp_path / 'results/collect_greetings'
    assert (result / 'all_greetings.txt').read_text() == 'HELLO\nBONJOUR\nHOLA\n'
    assert '"count": 3' in (tmp_path / 'logs/collect_greetings.log').read_text()


def test_tutorial_failure_and_fix(tmp_path):
    p = run_tutorial(tmp_path, 'step4')
    assert p.returncode == 0, p.stderr
    logs = sorted(f.name for f in (tmp_path / 'logs').iterdir())
    assert logs == ['Bonjour_convert_to_upper.log', 'Bonjour_say_hello.log', 'Hello_convert_to_upper.log',
                    'Hello_say_hello.log', 'Hola_convert_to_upper.error', 'Hola_say_hello.log',
                    'collect_greetings.error', 'everything.error']
    error = (tmp_path / 'logs/collect_greetings.error').read_text()
    assert '"collect_greetings(CollectGreetings)" did not run because 1 job(s) it depends on failed:' in error
    assert '(log-file: Hola_convert_to_upper.error)' in error
    # the fix: only what failed runs again
    assert jobs_run(run_tutorial(tmp_path, 'step3')) == ['collect_greetings', 'convert_to_upper', 'everything']


def test_tutorial_named_target_and_typo(tmp_path):
    p = run_tutorial(tmp_path, 'step3', 'uppercase')
    assert p.returncode == 0, p.stderr
    assert jobs_run(p) == ['convert_to_upper'] * 3 + ['say_hello'] * 3 + ['uppercase']
    typo = tmp_path / 'typo.smk'
    typo.write_text((TUTORIAL / 'step2.smk').read_text().replace("get_output('text')", "get_output('txt')"))
    (tmp_path / 'greetings.csv').write_text((TUTORIAL / 'greetings.csv').read_text())
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-s', str(typo), '-c1', '--directory', str(tmp_path)],
                       capture_output=True, text=True)
    assert p.returncode != 0
    assert 'line 48:' in p.stdout + p.stderr and "SayHello has no output 'txt'" in p.stdout + p.stderr


def test_foreach_and_where_forms():
    from snakeplusplus import SnakeRule

    class Step(SnakeRule):
        result_template = 'sub-{subject}/ses-{session}'

    step = Step()
    with pytest.raises(TypeError, match=r"one wildcard at a time.*\.foreach\(subject=\[\.\.\.\]\)\.foreach\(session=\[\.\.\.\]\)"):
        step.foreach(subject=['01'], session=['a'])
    with pytest.raises(TypeError, match=r"single value; use \.where\(subject='01'\)"):
        step.foreach(subject='01')
    with pytest.raises(TypeError, match="has no wildcard 'hemi'"):
        step.foreach(hemi=['L'])
    with pytest.raises(TypeError, match="has no wildcard"):
        step.foreach([dict(subject='01', hemi='L')])
    with pytest.raises(TypeError, match="either one wildcard"):
        step.foreach([dict(subject='01')], session=['a'])
    with pytest.raises(TypeError, match=r"needs a single value; use \.foreach\(session=\[\.\.\.\]\)"):
        step.where(session=['a', 'b'])
    with pytest.raises(ValueError, match="without '/'"):
        step.foreach(subject=['a/b'])
    # valid forms
    loop = step.where(subject='01').foreach(session=['a', 'b'])
    assert loop.members({}) == [{'subject': '01', 'session': 'a'}, {'subject': '01', 'session': 'b'}]
    loop = step.foreach(subject=['01', '02']).foreach(session=lambda wc: ['x'] if wc.subject == '01' else ['y', 'z'])
    assert loop.members({}) == [{'subject': '01', 'session': 'x'}, {'subject': '02', 'session': 'y'},
                                {'subject': '02', 'session': 'z'}]
    assert step.foreach([dict(subject='01', session='a')]).members({}) == [{'subject': '01', 'session': 'a'}]
    assert step.where(subject='01', session='a').scalar


def test_job_loop_methods():
    from snakeplusplus import JobLoop
    from snakeplusplus import _Wildcards
    wcs = [_Wildcards(subject=s, session=t) for s, t in [('01', 'a'), ('01', 'b'), ('02', 'a')]]
    loop = JobLoop(['p', 'q', 'r'], wcs, ['subject', 'session'])
    assert loop == ['p', 'q', 'r'] and isinstance(loop, list)
    assert [(wc.subject, v) for wc, v in loop.items()] == [('01', 'p'), ('01', 'q'), ('02', 'r')]
    assert loop.where(session='a') == ['p', 'r']
    assert loop.get(subject='01', session='b') == 'q'
    assert {k: list(v) for k, v in loop.groupby('subject').items()} == {'01': ['p', 'q'], '02': ['r']}
    with pytest.raises(KeyError, match="expected exactly one"):
        loop.get(subject='01')
    with pytest.raises(KeyError, match="no wildcard"):
        loop.where(hemi='L')


def test_job_loop_to_pandas():
    pytest.importorskip('pandas')
    from snakeplusplus import JobLoop, _Wildcards
    loop = JobLoop(['p', 'q'], [_Wildcards(subject='01'), _Wildcards(subject='02')], ['subject'])
    table = loop.to_pandas()
    assert list(table.columns) == ['subject', 'value'] and table.value.tolist() == ['p', 'q']


NESTED_SNAKEFILE = """
import json
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field, JobLoop
pathvars:
    logs = 'logs',
    results = 'results'
snakeplusplus.configure(workflow.pathvars)

SESSIONS = {'01': ['pre', 'post'], '02': ['pre']}

class Scan(SnakeRule):
    result_template = 'sub-{subject}/ses-{session}'
    class OutputModel:
        value: Path = Field('value.txt')
    def run(self, job, input, output, params, wildcards):
        open(output.value, 'w').write(wildcards.subject + wildcards.session)

class PerSubject(SnakeRule):
    result_template = 'sub-{subject}'
    class InputModel:
        scans: JobLoop[Path]
    class OutputModel:
        summary: Path = Field('summary.json')
    def run(self, job, input, output, params, wildcards):
        json.dump({wc.session: open(v).read() for wc, v in input.scans.items()}, open(output.summary, 'w'))

class Group(SnakeRule):
    class InputModel:
        scans: JobLoop[Path]
        plain: list[Path]
    class OutputModel:
        summary: Path = Field('summary.json')
    def run(self, job, input, output, params, wildcards):
        json.dump({
            'pre': [open(v).read() for v in input.scans.where(session='pre')],
            'one': open(input.scans.get(subject='01', session='post')).read(),
            'groups': {k: len(v) for k, v in input.scans.groupby('subject').items()},
            'plain_type': type(input.plain).__name__,
        }, open(output.summary, 'w'))

scan = Scan()
per_subject = PerSubject().set_input(scans=scan.foreach(session=lambda wc: SESSIONS[wc.subject]).get_output('value'))
all_scans = scan.foreach(subject=['01', '02']).foreach(session=lambda wc: SESSIONS[wc.subject]).get_output('value')
group = Group().set_input(scans=all_scans, plain=all_scans)
everything = target(group, per_subject.foreach(subject=['01', '02']))
"""


def test_nested_loops_and_job_loop_input(tmp_path):
    p = run_targets(tmp_path, NESTED_SNAKEFILE)
    assert p.returncode == 0, p.stdout + p.stderr
    per_subject = json.loads((tmp_path / 'results/sub-01/per_subject/summary.json').read_text())
    assert per_subject == {'pre': '01pre', 'post': '01post'}  # wildcards passed on from the receiving job
    group = json.loads((tmp_path / 'results/group/summary.json').read_text())
    assert group == {'pre': ['01pre', '02pre'], 'one': '01post', 'groups': {'01': 2, '02': 1}, 'plain_type': 'list'}


def test_connection_must_provide_all_wildcards(tmp_path):
    p = run_targets(tmp_path, NESTED_SNAKEFILE.replace(
        "group = Group().set_input(scans=all_scans, plain=all_scans)",
        "group = Group().set_input(scans=scan.foreach(subject=['01']).get_output('value'), plain=all_scans)"), '-n')
    assert p.returncode != 0
    assert ("Group.scans: Scan has wildcard(s) {session}, which neither the connection nor Group provides"
            in p.stdout + p.stderr)


def test_misspelled_model_and_unknown_output(tmp_path):
    from snakeplusplus import SnakeRule, Fixed, Field
    with pytest.raises(TypeError, match="did you mean OutputModel"):
        class Rule_fbcfilter(SnakeRule):
            class outputModel(Fixed):
                pruned: Path = Field('fbc_pruned.tck')
    # in run(): an output that does not exist is an error, not None
    p = run_targets(tmp_path, THREADS_SNAKEFILE.replace("open(output.n, 'w')", "open(output.nn, 'w')"))
    assert p.returncode == 0, p.stdout + p.stderr
    error = (tmp_path / 'logs/tool.error').read_text()
    assert "there is no output 'nn'; the outputs of this rule are: n" in error


FOREIGN_SNAKEFILE = """
import json
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field, JobLoop
pathvars:
    logs = 'logs',
    results = 'results'
snakeplusplus.configure(workflow.pathvars)

class Group(SnakeRule):
    class InputModel:
        fa: JobLoop[Path]
    class OutputModel:
        summary: Path = Field('summary.json')
    def run(self, job, input, output, params, wildcards):
        json.dump({'items': [[wc.subject, wc.session, open(v).read()] for wc, v in input.fa.items()],
                   'pre': len(input.fa.where(session='pre'))}, open(output.summary, 'w'))

class PerSubject(SnakeRule):
    result_template = 'sub-{subject}'
    class InputModel:
        fa: JobLoop[Path]
    class OutputModel:
        sessions: Path = Field('sessions.txt')
    def run(self, job, input, output, params, wildcards):
        open(output.sessions, 'w').write(' '.join(wc.session for wc, _ in input.fa.items()))

group = Group().set_input(fa=JobLoop.from_pattern('other/sub-{subject}/ses-{session}/fa.txt'))
per_subject = PerSubject().set_input(
    fa=lambda wildcards: JobLoop.from_pattern(f'other/sub-{wildcards.subject}/ses-{{session}}/fa.txt'))
everything = target(group, per_subject.foreach(subject=['01', '02']))
"""


def test_job_loop_from_files_of_another_pipeline(tmp_path, monkeypatch):
    for sub, ses in [('01', 'pre'), ('01', 'post'), ('02', 'pre')]:
        f = tmp_path / 'other' / f'sub-{sub}' / f'ses-{ses}' / 'fa.txt'
        f.parent.mkdir(parents=True)
        f.write_text(sub + ses)
    (tmp_path / 'other/sub-01/ses-pre/notes.txt').write_text('not matched')
    monkeypatch.chdir(tmp_path)  # the Snakefile is parsed with this working directory
    p = run_targets(tmp_path, FOREIGN_SNAKEFILE)
    assert p.returncode == 0, p.stdout + p.stderr
    summary = json.loads((tmp_path / 'results/group/summary.json').read_text())
    assert summary == {'items': [['01', 'post', '01post'], ['01', 'pre', '01pre'], ['02', 'pre', '02pre']], 'pre': 2}
    assert (tmp_path / 'results/sub-01/per_subject/sessions.txt').read_text() == 'post pre'
    assert (tmp_path / 'results/sub-02/per_subject/sessions.txt').read_text() == 'pre'


def test_diagram_default_output_and_snakefile_search(tmp_path):
    from snakeplusplus.diagram import default_output
    assert default_output('/p/workflow/Snakefile') == '/p/Snakefile-diagram.html'
    assert default_output('/p/workflow/drt.smk') == '/p/drt-diagram.html'
    assert default_output('/p/other/drt.smk') == '/p/other/drt-diagram.html'
    (tmp_path / 'workflow').mkdir()
    (tmp_path / 'workflow' / 'Snakefile').write_text((TUTORIAL / 'step3.smk').read_text())
    (tmp_path / 'workflow' / 'greetings.csv').write_text((TUTORIAL / 'greetings.csv').read_text())
    p = subprocess.run(['snakeplusplus-diagram'], capture_output=True, text=True, cwd=tmp_path)
    assert p.returncode == 0, p.stderr
    page = (tmp_path / 'Snakefile-diagram.html').read_text()
    assert 'collect_greetings' in page and "if (!e.textContent.trim()) e.style.display = 'none'" in page


def test_concepts_example_loads(tmp_path):
    # the code fragments on the concept pages come from this file: all its connections must check out
    out = tmp_path / 'dwi.html'
    p = subprocess.run(['snakeplusplus-diagram', str(HERE.parent / 'examples/concepts/dwi.smk'), '-o', str(out)],
                       capture_output=True, text=True, cwd=tmp_path)
    assert p.returncode == 0, p.stdout + p.stderr
    page = out.read_text()
    for rule in ['denoise', 'denoise_wide', 'fit', 'mean_fa', 'group', 'track', 'filter_tracts']:
        assert f'<b>{rule}</b>' in page


def test_clear_messages_for_wrong_input_names_and_parsers():
    from snakeplusplus import SnakeRule, Field
    from pathlib import Path

    class Up(SnakeRule):
        class OutputModel:
            out: Path = Field('out.txt')

    class Count(SnakeRule):
        class InputModel:
            n: int

    def no_hints(path):
        return 1

    with pytest.raises(ValueError, match=r"Count.set_input\(\): unknown inputs: m; missing inputs: n. The inputs are: n"):
        Count().set_input(m=3)
    with pytest.raises(TypeError, match=r"Parser no_hints\(\) needs type hints"):
        Count().set_input(n=Up().get_output('out', parser=no_hints))


LOOP_OUTPUT_SNAKEFILE = """
import json
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field, JobLoop
pathvars:
    logs = 'logs',
    results = 'results'
snakeplusplus.configure(workflow.pathvars, config.get('params', {}))

class Sweep(SnakeRule):
    result_template = 'sub-{subject}'
    class OutputModel:
        tracts: JobLoop[Path] = Field('tract_{param}.txt')
    class ParamModel:
        values: list[str] = ['1', '2', '3']
        by_tool: bool = False
    def run(self, job, input, output, params, wildcards):
        if params.by_tool:  # a 'tool' that writes the files itself, given the prefix
            for v in params.values:
                open(f'{output.tracts.prefix}{v}.txt', 'w').write(wildcards.subject + v)
        else:
            for v in params.values:
                open(output.tracts(param=v), 'w').write(wildcards.subject + v)

class PerSubject(SnakeRule):
    result_template = 'sub-{subject}'
    class InputModel:
        tracts: JobLoop[Path]
    class OutputModel:
        summary: Path = Field('summary.json')
    def run(self, job, input, output, params, wildcards):
        json.dump({wc.param: open(v).read() for wc, v in input.tracts.items()}, open(output.summary, 'w'))

class Group(SnakeRule):
    class InputModel:
        tracts: JobLoop[Path]
    class OutputModel:
        summary: Path = Field('summary.json')
    def run(self, job, input, output, params, wildcards):
        json.dump({'n': len(input.tracts), 'one': open(input.tracts.get(subject='02', param='3')).read(),
                   'by_param': {k: len(v) for k, v in input.tracts.groupby('param').items()}},
                  open(output.summary, 'w'))

sweep = Sweep()
per_subject = PerSubject().set_input(tracts=sweep.get_output('tracts'))
group = Group().set_input(tracts=sweep.foreach(subject=['01', '02']).get_output('tracts'))
everything = target(group, per_subject.foreach(subject=['01', '02']))
"""


def test_output_with_several_files(tmp_path):
    def run(params=None):
        return run_targets(tmp_path, LOOP_OUTPUT_SNAKEFILE, '--config', f'params={json.dumps(params or {})}')
    p = run()
    assert p.returncode == 0, p.stdout + p.stderr
    log = (tmp_path / 'logs/sub-01_sweep.log').read_text()
    assert "Output 'tracts': tract_1.txt, tract_2.txt, tract_3.txt" in log
    assert '"keys": {' in log and '"param": "2"' in log
    assert json.loads((tmp_path / 'results/sub-01/per_subject/summary.json').read_text()) == {'1': '011', '2': '012', '3': '013'}
    group = json.loads((tmp_path / 'results/group/summary.json').read_text())
    assert group == {'n': 6, 'one': '023', 'by_param': {'1': 2, '2': 2, '3': 2}}  # flattened over subjects

    # rerun, now written by a 'tool' with fewer values: found by their names; old files removed
    p = run({'Sweep': {'values': ['5', '6'], 'by_tool': True}})
    assert p.returncode == 0, p.stdout + p.stderr
    assert sorted(f.name for f in (tmp_path / 'results/sub-01/sweep').iterdir()) == ['tract_5.txt', 'tract_6.txt']
    assert json.loads((tmp_path / 'results/sub-01/per_subject/summary.json').read_text()) == {'5': '015', '6': '016'}

    # nothing produced: the output is missing
    p = run({'Sweep': {'values': [], 'by_tool': True}})
    assert 'tracts: results/sub-01/sweep/tract_{param}.txt (no files with this pattern were created)' in \
        (tmp_path / 'logs/sub-01_sweep.error').read_text()


def test_loop_output_needs_a_key():
    from snakeplusplus import SnakeRule, JobLoop, Field
    with pytest.raises(TypeError, match="needs a file name pattern with at least one key"):
        class Bad(SnakeRule):
            result_template = 'sub-{subject}'
            class OutputModel:
                tracts: JobLoop[Path] = Field('tract_{subject}.tck')   # only a wildcard, no key


KEYS_AS_WILDCARDS_SNAKEFILE = """
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field, JobLoop
snakeplusplus.configure(dict(logs='logs', results='results'))

class Split(SnakeRule):
    result_template = 'sub-{subject}'
    class OutputModel:
        tracts: JobLoop[Path] = Field('tract_{hemi}.txt')
    def run(self, job, input, output, params, wildcards):
        for h in ['L', 'R']:
            output.tracts(hemi=h).write_text(h + wildcards.subject)   # a Path inside run()

class PerHemi(SnakeRule):
    result_template = 'sub-{subject}/hemi-{hemi}'
    class InputModel:
        tract: Path
    class OutputModel:
        out: Path = Field('out.txt')
    def run(self, job, input, output, params, wildcards):
        output.out.write_text(input.tract.read_text())

class AllHemis(SnakeRule):
    result_template = 'sub-{subject}'
    class InputModel:
        tracts: JobLoop[Path]
    class OutputModel:
        out: Path = Field('all.txt')
    def run(self, job, input, output, params, wildcards):
        output.out.write_text(','.join(f'{wc.hemi}:{p.read_text()}' for wc, p in input.tracts.items()))

class Group(SnakeRule):
    result_template = 'group/hemi-{hemi}'
    class InputModel:
        tracts: JobLoop[Path]
    class OutputModel:
        out: Path = Field('group.txt')
    def run(self, job, input, output, params, wildcards):
        output.out.write_text(','.join(f'{wc.subject}:{p.read_text()}' for wc, p in input.tracts.items()))

split = Split()
per_hemi = PerHemi().set_input(tract=split.get_output('tracts'))
all_hemis = AllHemis().set_input(tracts=split.get_output('tracts'))
group = Group().set_input(tracts=split.foreach(subject=['01', '02']).get_output('tracts'))
everything = target(per_hemi.foreach(subject=['01']).foreach(hemi=['L', 'R', 'X']),
                    all_hemis.foreach(subject=['01']), group.foreach(hemi=['L', 'R']))
"""


def test_keys_are_filled_in_by_the_receiving_wildcards(tmp_path):
    run_targets(tmp_path, KEYS_AS_WILDCARDS_SNAKEFILE)
    def read(name):
        return (tmp_path / 'results' / name).read_text()
    assert read('sub-01/hemi-L/per_hemi/out.txt') == 'L01'          # one file: a Path
    assert read('sub-01/hemi-R/per_hemi/out.txt') == 'R01'
    assert read('sub-01/all_hemis/all.txt') == 'L:L01,R:R01'         # no {hemi}: all files
    assert read('group/hemi-L/group/group.txt') == '01:L01,02:L02'   # loop over subjects, one hemi
    error = (tmp_path / 'logs/sub-01_hemi-X_per_hemi.error').read_text()
    assert "Split did not produce 'tracts' for hemi=X (it made: L, R" in error


def test_keys_filled_in_change_the_input_type():
    from snakeplusplus import SnakeRule, Field, JobLoop

    class Split(SnakeRule):
        result_template = 'sub-{subject}'
        class OutputModel:
            tracts: JobLoop[Path] = Field('tract_{hemi}_{param}.txt')

    class PerHemiWantsAll(SnakeRule):
        result_template = 'sub-{subject}/hemi-{hemi}'
        class InputModel:
            tracts: JobLoop[Path]

    class PerHemiWantsOne(SnakeRule):
        result_template = 'sub-{subject}/hemi-{hemi}'
        class InputModel:
            tract: Path

    class PerBoth(SnakeRule):
        result_template = 'sub-{subject}/hemi-{hemi}/param-{param}'
        class InputModel:
            tract: Path

    split = Split()
    PerHemiWantsAll().set_input(tracts=split.get_output('tracts'))   # param is left: still a JobLoop
    with pytest.raises(TypeError, match="produces .*JobLoop"):
        PerHemiWantsOne().set_input(tract=split.get_output('tracts'))
    promise = PerBoth().set_input(tract=split.get_output('tracts')).inputs['tract']
    assert promise.select == ('hemi', 'param') and promise.annotation is Path


def test_configure_needs_logs_and_results():
    import snakeplusplus
    with pytest.raises(ValueError, match="pathvars needs 'logs'"):
        snakeplusplus.configure(dict(results='results'))


CONDITIONAL_INPUT_SNAKEFILE = """
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field
snakeplusplus.configure(dict(logs='logs', results='results'), config.get('params', {}))

class Expensive(SnakeRule):
    result_template = 'sub-{subject}'
    class OutputModel:
        x: Path = Field('x.txt')
    def run(self, job, input, output, params, wildcards):
        output.x.write_text('alt')

class Fit(SnakeRule):
    result_template = 'sub-{subject}'
    class ParamModel:
        use_alt: bool = False
    class InputModel:
        extra: Path | None = None
    class OutputModel:
        out: Path = Field('out.txt')
    def run(self, job, input, output, params, wildcards):
        output.out.write_text(input.extra.read_text() if params.use_alt else f'plain {input.extra}')

expensive = Expensive()
fit = Fit()
fit.set_input(extra=lambda params: expensive.get_output('x') if params.use_alt else None)
per_job = Fit(use_alt=lambda wildcards: wildcards.subject == '02')
per_job.set_input(extra=lambda params: expensive.get_output('x') if params.use_alt else None)
everything = target(fit.foreach(subject=['01']))
both = target(per_job.foreach(subject=['01', '02']))
"""


def test_conditional_input(tmp_path):
    p = run_targets(tmp_path, CONDITIONAL_INPUT_SNAKEFILE)
    assert p.returncode == 0, p.stdout + p.stderr
    assert jobs_run(p) == ['everything', 'fit']                  # the expensive job is not needed
    assert (tmp_path / 'results/sub-01/fit/out.txt').read_text() == 'plain None'

    # switched on in the config: the expensive job runs, and fit reruns
    p = run_targets(tmp_path, CONDITIONAL_INPUT_SNAKEFILE, '--config', 'params={"Fit": {"use_alt": true}}')
    assert p.returncode == 0, p.stdout + p.stderr
    assert sorted(jobs_run(p)) == ['everything', 'expensive', 'fit']
    assert (tmp_path / 'results/sub-01/fit/out.txt').read_text() == 'alt'

    # a parameter per job
    p = run_targets(tmp_path, CONDITIONAL_INPUT_SNAKEFILE, 'both')
    assert p.returncode == 0, p.stdout + p.stderr
    assert (tmp_path / 'results/sub-01/per_job/out.txt').read_text() == 'plain None'
    assert (tmp_path / 'results/sub-02/per_job/out.txt').read_text() == 'alt'
    assert jobs_run(p).count('expensive') == 1                   # only for subject 02, not again for 01


def test_unused_conditional_input_does_not_make_a_job_outdated(tmp_path):
    # fit does not use expensive (use_alt is False), so a failed expensive job must not rerun it
    p = run_targets(tmp_path, CONDITIONAL_INPUT_SNAKEFILE)
    assert p.returncode == 0, p.stdout + p.stderr
    (tmp_path / 'logs/sub-01_expensive.error').write_text('failed in an earlier run\n')
    p = run_targets(tmp_path, CONDITIONAL_INPUT_SNAKEFILE, '-n')
    assert 'Nothing to be done' in p.stdout + p.stderr, p.stdout + p.stderr
    assert (tmp_path / '.snakemake/snakeplusplus/stamps/fit/01/job').exists()   # the dry run kept its stamp


def test_param_functions_are_checked():
    from typing import Literal
    import snakeplusplus
    from snakeplusplus import SnakeRule, Field

    class Up(SnakeRule):
        class OutputModel:
            x: Path = Field('x.txt')
            n: int = 1

    class Fit(SnakeRule):
        class ParamModel:
            use_alt: bool = False
            method: Literal['fast', 'slow'] = 'fast'
        class InputModel:
            extra: Path
            other: Path | None = None

    up = Up()
    up._configure('up', {})

    def checked(rule, **params):
        rule._configure('fit', params)
        rule._check_param_functions()
        return rule

    # fine: a connection, file names, None for an optional input
    f = checked(Fit().set_input(extra=lambda params: up.get_output('x'),
                                other=lambda params: up.get_output('x') if params.use_alt else None))
    assert f.inputs['other'].per_variant == {None: None}
    f = checked(Fit().set_input(extra=lambda params: 'data/{method}.txt'.format(method=params.method)))
    assert f.inputs['extra'].per_variant == {None: 'data/fast.txt'}
    # None for a required input: in the configuration where it happens
    with pytest.raises(TypeError, match=r"Fit.extra: <lambda>\(params\) gives None, but Fit.extra does not admit None"):
        checked(Fit().set_input(extra=lambda params: up.get_output('x') if params.use_alt else None))
    checked(Fit().set_input(extra=lambda params: up.get_output('x') if params.use_alt else None), use_alt=True)
    # a type mismatch, and a value that is no connection
    with pytest.raises(TypeError, match=r"Up.n produces int, but Fit.extra expects Path"):
        checked(Fit().set_input(extra=lambda params: up.get_output('n')))
    with pytest.raises(TypeError, match=r"must give a connection, file name\(s\) or None for Fit.extra"):
        checked(Fit().set_input(extra=lambda params: dict(x=1)))
    # a misspelt parameter fails when the Snakefile is loaded
    with pytest.raises(TypeError, match=r"Fit.extra: <lambda>\(params\) failed: AttributeError: .*use_alt2"):
        checked(Fit().set_input(extra=lambda params: up.get_output('x') if params.use_alt2 else None))
    # arguments: params, and optionally wildcards
    with pytest.raises(TypeError, match=r"Fit.extra: a function of the parameters takes `params`, and optionally "
                                        r"`wildcards`; <lambda>\(params, wc\) also takes wc"):
        Fit().set_input(extra=lambda params, wc: None)
    f = checked(Fit().set_input(extra=lambda wildcards, params: up.get_output('x')))
    assert f.inputs['extra'].per_variant is None         # per job: checked when the job runs

    # a dict of inputs
    def inputs(params):
        return dict(extra=up.get_output('x'), other=up.get_output('x')) if params.use_alt else dict(extra='a.txt')
    f = checked(Fit().set_input(inputs))
    assert f.inputs['extra'].per_variant == {None: 'a.txt'}
    assert f.inputs['other'].per_variant[None] is snakeplusplus._ABSENT     # left out: its default
    with pytest.raises(TypeError, match=r"Fit.set_input\(inputs\(params\)\) returns extra, which set_input\(\) "
                                        r"also gets as a keyword"):
        checked(Fit().set_input(inputs, extra='b.txt'))
    with pytest.raises(TypeError, match=r"returns input\(s\) wrong, which Fit does not have"):
        checked(Fit().set_input(lambda params: dict(wrong='x')))
    with pytest.raises(TypeError, match=r"gives no input 'extra', which Fit needs"):
        checked(Fit().set_input(lambda params: dict(other='x')))
    with pytest.raises(TypeError, match=r"must return a dict of inputs"):
        checked(Fit().set_input(lambda params: 'x'))
    with pytest.raises(TypeError, match=r"a positional argument is a function that returns a dict of inputs"):
        Fit().set_input(up.get_output('x'))
    from snakemake.ioutils import branch
    with pytest.raises(TypeError, match=r"this is Snakemake's branch\(\).*give a function of this rule's parameters"):
        Fit().set_input(extra=branch(lambda wc: True, then='a.nii', otherwise='b.nii'))

    # a parameter that is a function of the wildcards: checked per job, said once
    f = Fit(use_alt=lambda wildcards: wildcards.subject == '02')
    f.set_input(extra=lambda params: up.get_output('x') if params.use_alt else None)
    import io, contextlib
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        f._configure('fit', {})
        f._check_param_functions()
    assert "Fit.extra: <lambda>(params) reads parameter use_alt, which is a function of the wildcards" in err.getvalue()
    assert f.inputs['extra'].per_variant is None


def test_configure_umask():
    import os
    import snakeplusplus
    old = os.umask(0o022)
    try:
        snakeplusplus.configure(dict(logs='logs', results='results'), umask=0o002)
        assert os.umask(0o022) == 0o002
        with pytest.raises(ValueError, match="umask must be a number like 0o002"):
            snakeplusplus.configure(dict(logs='logs', results='results'), umask='002')
    finally:
        os.umask(old)


SHARED_SNAKEFILE = """
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, Field, target
snakeplusplus.configure(dict(results='results', logs='logs'), config.get('params', {}),
                        umask=config.get('umask'))

class Hello(SnakeRule):
    result_template = 'sub-{subject}'
    class ParamModel:
        greeting: str = 'hello'
    class OutputModel:
        out: Path = Field('hello.txt')
    def run(self, job, input, output, params, wildcards):
        output.out.write_text(params.greeting)

hello = Hello()
everything = target(hello.foreach(subject=['01', '02']))
snakeplusplus.build(locals())
"""


@pytest.mark.skipif(not hasattr(os, 'geteuid') or os.geteuid() != 0 or not shutil.which('setpriv'),
                    reason='needs root and setpriv, to run the pipeline as two different users')
def test_two_users_share_a_pipeline():
    import tempfile
    shared_gid = 100  # both users are in this group
    alice, bob = 54321, 54322

    def run_as(uid, folder, *args, umask='022'):
        cmd = f"umask {umask}; {sys.executable} -m snakemake -c1 -q rules " + ' '.join(args)
        home = Path(f'/tmp/snakeplusplus-test-home-{uid}')
        home.mkdir(exist_ok=True)
        os.chown(home, uid, uid)
        env = {**os.environ, 'USER': f'user{uid}', 'LOGNAME': f'user{uid}', 'HOME': str(home),
               'XDG_CACHE_HOME': str(home / '.cache')}
        return subprocess.run(['setpriv', f'--reuid={uid}', f'--regid={uid}', f'--groups={shared_gid}',
                               'bash', '-c', cmd], cwd=folder, env=env, capture_output=True, text=True)

    def shared_folder():
        folder = tempfile.mkdtemp(dir='/tmp')
        os.chown(folder, 0, shared_gid)
        os.chmod(folder, 0o2775)
        Path(folder, 'Snakefile').write_text(SHARED_SNAKEFILE)
        return folder

    # without umask: alice's files block bob
    folder = shared_folder()
    try:
        p = run_as(alice, folder)
        assert p.returncode == 0, p.stdout + p.stderr
        p = run_as(bob, folder, '-n')  # all folders are alice's, and not writable for the group
        assert p.returncode != 0
        out = p.stdout + p.stderr
        assert 'The pipeline cannot run here, because you (user54322) cannot write in:' in out
        assert 'owner 54321' in out and '-user 54321 -exec chmod g+w {} +' in out

        # the top folders writable for the group, but not the files of the jobs
        for name in ['.snakemake', '.snakemake/snakeplusplus/stamps', 'logs', 'results']:
            os.chmod(Path(folder, name), 0o2775)
        p = run_as(bob, folder, '-n')
        assert 'Warning: Jobs that are up to date (sub-01_hello.log' in p.stdout + p.stderr
        Path(folder, 'logs/sub-01_hello.log').unlink()  # the job needs to run
        p = run_as(bob, folder, '-n')
        assert p.returncode != 0
        assert 'Jobs that need to run (sub-01_hello.log, everything.log) cannot replace' in p.stdout + p.stderr
    finally:
        shutil.rmtree(folder)

    # with umask 002: bob can continue alice's pipeline
    folder = shared_folder()
    try:
        p = run_as(alice, folder, '--config', 'umask=2')
        assert p.returncode == 0, p.stdout + p.stderr
        assert oct(os.stat(Path(folder, 'results/sub-01/hello/hello.txt')).st_mode & 0o777) == '0o664'
        p = run_as(bob, folder, '--config', 'umask=2', 'params=\'{"Hello": {"greeting": "hi"}}\'')
        assert p.returncode == 0, p.stdout + p.stderr
        assert 'Warning' not in p.stdout + p.stderr
        assert Path(folder, 'results/sub-02/hello/hello.txt').read_text() == 'hi'
    finally:
        shutil.rmtree(folder)


def test_loops_example_runs(tmp_path):
    # the code fragments on the page "Loops and checkpoints" come from this file
    shutil.copytree(HERE.parent / 'examples/concepts/data', tmp_path / 'data')
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-s', str(HERE.parent / 'examples/concepts/loops.smk'),
                        '-c2', '--directory', str(tmp_path)], capture_output=True, text=True)
    assert p.returncode == 0, p.stdout + p.stderr
    table = json.loads((tmp_path / 'results/group_table/table.json').read_text())
    assert [(r['subject'], r['session']) for r in table['rows']] == \
        [('01', 'a'), ('01', 'b'), ('02', 'a'), ('03', 'a'), ('03', 'b'), ('03', 'c')]
    assert table['sessions'] == {'01': 2, '02': 1, '03': 3} and table['first'] == 10.0
    # the loop from the checkpoint finds the same sessions in participants.tsv
    assert json.loads((tmp_path / 'results/found_table/table.json').read_text()) == table
    assert '"mean": 10.5' in (tmp_path / 'logs/sub-01_subject_mean.log').read_text()  # sessions a and b
    assert '"n": 2' in (tmp_path / 'logs/count.log').read_text()
    # the subjects that the checkpoint found, each with the mean of its sessions
    assert '"mean": 31.0' in (tmp_path / 'logs/sub-03_found_means.log').read_text()
    # files the checkpoint found are used where they are, and listed with their keys
    log = (tmp_path / 'logs/find_sessions.log').read_text()
    assert str(tmp_path / 'data/sub-03/ses-c.txt') in log and '"session": "c"' in log


def test_logs_example_reruns(tmp_path):
    # the examples on the pages "Log files", "When jobs rerun" and "Where errors go"
    shutil.copytree(HERE.parent / 'examples/concepts/texts', tmp_path / 'texts')
    def run(*args):
        return subprocess.run([sys.executable, '-m', 'snakemake', '-s', str(HERE.parent / 'examples/concepts/logs.smk'),
                               '-c2', '--directory', str(tmp_path), *args], capture_output=True, text=True)
    logs = lambda: sorted(f.name for f in (tmp_path / 'logs').iterdir())
    p = run()
    assert p.returncode == 0, p.stdout + p.stderr
    log = (tmp_path / 'logs/text-fox_count_words.log').read_text()
    assert log.splitlines()[3] == '[{"name": "fox"}, {"min_words": 1}]'   # wildcards and parameters on line 4
    assert '"words": 9' in log and '"upper": "upper.txt"' in log

    stricter = ('--config', 'params={"CountWords": {"min_words": 2}}')
    p = run(*stricter)                                          # a parameter change: all three rerun
    assert jobs_run(p) == ['count_words'] * 3 + ['everything', 'word_report']
    assert logs() == ['everything.error', 'text-fox_count_words.log', 'text-hamlet_count_words.log',
                      'text-short_count_words.error', 'word_report.error']
    assert 'texts/short.txt has 1 words, fewer than min_words=2' in (tmp_path / 'logs/word_report.error').read_text()
    assert 'Removed outputs of the previous run: upper.txt' in (tmp_path / 'logs/text-fox_count_words.log').read_text()

    (tmp_path / 'texts/short.txt').write_text('hi there\n')    # fixed: only the failed job, and what depends on it
    p = run(*stricter)
    assert jobs_run(p) == ['count_words', 'everything', 'word_report']
    assert 'word_report.log' in logs()


def test_howto_example(tmp_path):
    # the examples on the how-to pages
    for name in ['Snakefile', 'config.yaml', 'data']:
        src = HERE.parent / 'examples/howto' / name
        (shutil.copytree if src.is_dir() else shutil.copy)(src, tmp_path / name)
    def run(*args):
        return subprocess.run([sys.executable, '-m', 'snakemake', '-c4', '--directory', str(tmp_path), *args],
                              capture_output=True, text=True, cwd=tmp_path)
    def read(name):
        return (tmp_path / name).read_text()
    p = run()
    assert p.returncode == 0, p.stdout + p.stderr
    # parameters: the config for smooth, the constructor for smooth_wide
    assert read('logs/sub-01_smooth.log').splitlines()[3] == '[{"subject": "01"}, {"method": "mean", "width": 3}]'
    assert read('logs/sub-01_smooth_wide.log').splitlines()[3] == '[{"subject": "01"}, {"method": "mean", "width": 9}]'
    # outputs, and what a receiving job gets
    overview = json.loads(read('results/sub-01/inspect/overview.json'))
    assert overview['parts'] == ['part_aa', 'part_ab', 'part_ac'] and len(overview['values']) == 5
    assert overview['warnings'] is False
    assert (tmp_path / 'results/sub-01/analyse/plots/histogram.txt').exists()
    assert (tmp_path / 'results/sub-01/analyse/best_4.5.txt').exists()
    # commands, with the progress lines left out
    log = read('logs/sub-01_summarize.log')
    assert '--parallel=' in log and 'finished' in log and 'progress' not in log.split('Output:')[-1]
    assert read('results/sub-01/summarize/counts.txt').splitlines()[0] == '2 1'  # value and count: awk swapped the columns
    # a failed subject is left out of the group
    assert json.loads(read('results/group_mean/group.json'))['left_out'] == ['03']
    assert 'Left out, because their analysis failed: 03' in read('logs/group_mean.log')
    # a parameter change in the config reruns smooth, but not smooth_wide
    p = run('-n', '--config', 'params={"Smooth": {"width": 4}}')
    assert 'smooth_wide' not in jobs_run(p) and jobs_run(p).count('smooth') == 3
    p = run('-n', '--config', 'params={"Smoth": {"width": 4}}')
    assert 'parameters for Smoth, but no rule of this pipeline has that class; did you mean Smooth?' in p.stderr
    # fixed data: the group includes all subjects
    (tmp_path / 'data/sub-03.txt').write_text('7\n8\n9\n')
    p = run()
    assert p.returncode == 0 and json.loads(read('results/group_mean/group.json'))['left_out'] == []
    # a hand-corrected file replaces the computed one, for that subject only
    (tmp_path / 'manual').mkdir()
    (tmp_path / 'manual/sub-01-smoothed.txt').write_text('1\n1\n')
    p = run()
    assert jobs_run(p) == ['everything', 'model_checked']
    assert read('results/sub-01/model_checked/model.txt') == '2\n'   # from the manual file: 1 + 1
    # the cache survives a rerun
    p = run('-R', 'model')
    assert 'Reusing cache/sub-01-' in read('logs/sub-01_model.log')
    assert (tmp_path / 'results/sub-01/model/model.txt').is_symlink()


def test_deleted_log_in_a_loop_over_a_checkpoint_reruns(tmp_path):
    # a job that a loop over a checkpoint reaches: deleting its log reruns it, and what depends on it
    shutil.copytree(HERE.parent / 'examples/concepts/data', tmp_path / 'data')
    snakefile = (HERE.parent / 'examples/concepts/loops.smk').read_text()
    def run(snakefile, *args):
        (tmp_path / 'Snakefile').write_text(snakefile)
        return subprocess.run([sys.executable, '-m', 'snakemake', '-c2', '--directory', str(tmp_path), *args],
                              capture_output=True, text=True, cwd=tmp_path)
    assert run(snakefile).returncode == 0
    (tmp_path / 'logs/sub-03_ses-c_measure_found.log').unlink()
    p = run(snakefile, '-n')
    assert {'measure_found', 'found_table', 'found_means'} <= set(jobs_run(p)), p.stdout + p.stderr
    # only reached through the checkpoint
    keep = [line for line in snakefile.splitlines()
            if not line.startswith(('subject_mean = ', 'group_table = ', 'count = ', 'everything = ', 'test_run = '))]
    only_checkpoint = '\n'.join(keep).replace('snakeplusplus.build(locals())',
                                               'everything = target(found_table)\nsnakeplusplus.build(locals())')
    assert run(only_checkpoint).returncode == 0
    (tmp_path / 'logs/sub-03_ses-c_measure_found.log').unlink()
    p = run(only_checkpoint)
    assert jobs_run(p) == ['everything', 'found_table', 'measure_found'], p.stdout + p.stderr
    assert (tmp_path / 'logs/sub-03_ses-c_measure_found.log').exists()


def test_missing_input_file_fails_only_its_job(tmp_path):
    shutil.copytree(HERE.parent / 'examples/concepts/texts', tmp_path / 'texts')
    (tmp_path / 'texts/hamlet.txt').unlink()
    def run(*args):
        return subprocess.run([sys.executable, '-m', 'snakemake', '-s', str(HERE.parent / 'examples/concepts/logs.smk'),
                               '-c2', '--directory', str(tmp_path), *args], capture_output=True, text=True)
    p = run()
    assert p.returncode == 0, p.stdout + p.stderr
    assert "input 'text' of job text-hamlet_count_words does not exist: texts/hamlet.txt" in p.stderr
    assert sorted(f.name for f in (tmp_path / 'logs').iterdir()) == [
        'everything.error', 'text-fox_count_words.log', 'text-hamlet_count_words.error',
        'text-short_count_words.log', 'word_report.error']
    assert 'these input files do not exist:\n  text: texts/hamlet.txt' in \
        (tmp_path / 'logs/text-hamlet_count_words.error').read_text()
    shutil.copy(HERE.parent / 'examples/concepts/texts/hamlet.txt', tmp_path / 'texts')   # now it runs
    p = run()
    assert jobs_run(p) == ['count_words', 'everything', 'word_report']


def test_loop_over_a_checkpoint_output_is_checked_when_loaded():
    from snakeplusplus import SnakeRule, SnakeCheckpoint, Field

    class Find(SnakeCheckpoint):
        class OutputModel:
            subjects: list[str]
            pairs: list[dict[str, str]]
            count: int

    class Job(SnakeRule):
        result_template = 'sub-{subject}'

    class NotACheckpoint(SnakeRule):
        class OutputModel:
            subjects: list[str]

    find = Find()
    Job().foreach(subject=find.get_output('subjects'))
    Job().foreach(find.get_output('pairs'))
    with pytest.raises(TypeError, match=r"Find.pairs is list\[dict\[str, str\]\], but a loop needs a list of values"):
        Job().foreach(subject=find.get_output('pairs'))
    with pytest.raises(TypeError, match=r"Find.count is int, but a loop needs a list of dicts"):
        Job().foreach(find.get_output('count'))
    with pytest.raises(TypeError, match="NotACheckpoint is not a checkpoint"):
        Job().foreach(subject=NotACheckpoint().get_output('subjects'))


EXTRA_ENV_SNAKEFILE = """
import os
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field
snakeplusplus.configure(dict(logs='logs', results='results'))
os.environ['SPP_REMOVE_ME'] = 'still here'

class Env(SnakeRule):
    class OutputModel:
        seen: Path = Field('seen.txt')
        shell_seen: Path = Field('shell_seen.txt')
    def run(self, job, input, output, params, wildcards):
        code, out = job.run(['sh', '-c', 'echo "$SPP_THREADS|$SPP_LABEL|${SPP_REMOVE_ME-unset}|${PATH:+path}"'],
                            extra_env={'SPP_THREADS': 4, 'SPP_LABEL': 'a b', 'SPP_REMOVE_ME': None})
        output.seen.write_text(out)
        job.shell(f'echo "$SPP_THREADS|${{SPP_REMOVE_ME-unset}}" > {output.shell_seen}',
                  extra_env={'SPP_THREADS': 2, 'SPP_REMOVE_ME': None})

env_rule = Env()
everything = target(env_rule)
"""


def test_extra_env(tmp_path):
    p = run_targets(tmp_path, EXTRA_ENV_SNAKEFILE)
    assert p.returncode == 0, p.stdout + p.stderr
    assert (tmp_path / 'results/env_rule/seen.txt').read_text() == '4|a b|unset|path\n'   # PATH kept
    assert (tmp_path / 'results/env_rule/shell_seen.txt').read_text() == '2|unset\n'
    log = (tmp_path / 'logs/env_rule.log').read_text()
    assert "Running command (with SPP_THREADS=4, SPP_LABEL='a b', SPP_REMOVE_ME unset):" in log
    assert 'Running shell script (with SPP_THREADS=2, SPP_REMOVE_ME unset):' in log


def test_extra_env_names_are_checked():
    from snakeplusplus.jobmonitor import _check_extra_env
    assert _check_extra_env({'A': 1, 'B': None}) == {'A': '1', 'B': None}
    with pytest.raises(ValueError, match="'MY-VAR' is not a valid name"):
        _check_extra_env({'MY-VAR': 1})
    with pytest.raises(TypeError, match='extra_env must be a dict'):
        _check_extra_env([('A', 1)])


VALUE_OUTPUTS_SNAKEFILE = '''
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, SnakeCheckpoint, target, Field, JobResult

pathvars:
    logs = 'logs',
    results = 'results'

snakeplusplus.configure(workflow.pathvars)

class Find(SnakeCheckpoint):
    class OutputModel:
        subjects: list[str]
        pairs: list[dict[str, str]]
        label: str
        seen: Path = Field('seen.txt')
    def run(self, job, input, output, params, wildcards):
        output(subjects=['01', '02'], pairs=[dict(subject='01'), dict(subject='02')], label='left')
        output.seen.write_text(f'{output.label}|{output.subjects}')  # values, also inside run()

def label_of(wildcards):
    return [JobResult.from_checkpoint(checkpoints.find, wildcards).label]

class Step(SnakeRule):
    result_template = 'sub-{subject}'
    class InputModel:
        label: str
    class OutputModel:
        out: Path = Field('out.txt')
    def run(self, job, input, output, params, wildcards):
        output.out.write_text(input.label)

class Tagged(SnakeRule):
    result_template = 'tag-{tag}'
    class OutputModel:
        out: Path = Field('out.txt')
    def run(self, job, input, output, params, wildcards):
        output.out.write_text(wildcards.tag)

find = Find()
step = Step().set_input(label=find.get_output('label'))
tagged = Tagged()
runall = target(step.foreach(find.get_output('pairs')), tagged.foreach(tag=label_of))

include: snakeplusplus.SNAKEFILE
snakeplusplus.build(locals())
'''


def test_list_and_str_outputs_are_values_not_paths(tmp_path):
    """Outputs that the OutputModel declares as values stay values: a list is not the parts of a
    path (which made a folder per item), and a str is not a file name."""
    (tmp_path / 'Snakefile').write_text(VALUE_OUTPUTS_SNAKEFILE)
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1'], capture_output=True, text=True, cwd=tmp_path)
    assert p.returncode == 0, p.stdout + p.stderr
    errors = list((tmp_path / 'logs').glob('*.error'))
    assert not errors, [f.read_text() for f in errors]
    # only the declared file: no folders named after list items
    assert sorted(os.listdir(tmp_path / 'results' / 'find')) == ['seen.txt']
    assert (tmp_path / 'results' / 'find' / 'seen.txt').read_text() == "left|['01', '02']"
    for s in ['01', '02']:  # the str value, read by another rule
        assert (tmp_path / 'results' / f'sub-{s}' / 'step' / 'out.txt').read_text() == 'left'
    # ... and by a loop function, via JobResult.from_checkpoint()
    assert (tmp_path / 'results' / 'tag-left' / 'tagged' / 'out.txt').read_text() == 'left'


def _snakefile_with_rule(rule_code, connect):
    return f'''
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field, JobLoop

pathvars:
    logs = 'logs',
    results = 'results'

snakeplusplus.configure(workflow.pathvars)

{rule_code}

{connect}

include: snakeplusplus.SNAKEFILE
snakeplusplus.build(locals())
'''


def test_list_for_a_file_output_is_an_error(tmp_path):
    (tmp_path / 'Snakefile').write_text(_snakefile_with_rule('''
class Make(SnakeRule):
    class OutputModel:
        result: Path
    def run(self, job, input, output, params, wildcards):
        output(result=['a', 'b.txt'])
''', 'make = Make()\nrunall = target(make)'))
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1'], capture_output=True, text=True, cwd=tmp_path)
    error = (tmp_path / 'logs' / 'make.error').read_text()
    assert "output(result=...) takes one file name, got a list" in error
    assert 'JobLoop[Path]' in error
    assert not (tmp_path / 'results' / 'make' / 'a').exists()


def test_list_of_files_output_is_refused_when_loading(tmp_path):
    (tmp_path / 'Snakefile').write_text(_snakefile_with_rule('''
class Find(SnakeRule):
    class OutputModel:
        scans: list[Path]
    def run(self, job, input, output, params, wildcards):
        pass
''', 'find = Find()\nrunall = target(find)'))
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1', '-n'], capture_output=True, text=True, cwd=tmp_path)
    assert p.returncode != 0
    assert 'Find.OutputModel.scans: an output cannot be a list of files' in p.stdout + p.stderr
    assert 'JobLoop[Path]' in p.stdout + p.stderr


@pytest.mark.parametrize('annotation', ['JobLoop[Path]', 'list[Path]'])
def test_dict_for_a_list_input_is_refused_when_loading(tmp_path, annotation):
    """A dict would quietly become the list of its keys, losing the file names."""
    (tmp_path / 'Snakefile').write_text(_snakefile_with_rule(f'''
class Take(SnakeRule):
    class InputModel:
        scans: {annotation}
    def run(self, job, input, output, params, wildcards):
        pass
''', "take = Take().set_input(scans={'T1w': 'T1w.nii.gz'})\nrunall = target(take)"))
    (tmp_path / 'T1w.nii.gz').write_text('')
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1', '-n'], capture_output=True, text=True, cwd=tmp_path)
    assert p.returncode != 0
    assert 'Take.set_input(scans=...): got a dict' in p.stdout + p.stderr
    assert 'JobLoop.from_pattern(' in p.stdout + p.stderr


def test_dict_for_a_dict_input_is_accepted(tmp_path):
    (tmp_path / 'Snakefile').write_text(_snakefile_with_rule('''
class Take(SnakeRule):
    class InputModel:
        names: dict[str, str]
    class OutputModel:
        out: Path = Field('out.txt')
    def run(self, job, input, output, params, wildcards):
        output.out.write_text(','.join(f'{k}={v}' for k, v in input.names.items()))
''', "take = Take().set_input(names={'T1w': 'a', 'T2w': 'b'})\nrunall = target(take)"))
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1'], capture_output=True, text=True, cwd=tmp_path)
    assert p.returncode == 0, p.stdout + p.stderr
    assert (tmp_path / 'results' / 'take' / 'out.txt').read_text() == 'T1w=a,T2w=b'


RELOCATE_SNAKEFILE = '''
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, SnakeCheckpoint, target, Field, JobLoop

ROOT = Path(workflow.basedir)
configfile: str(ROOT / 'config.yaml')

pathvars:
    logs = str(ROOT / 'logs'),
    results = str(ROOT / 'results'),
    resources = str(ROOT / 'resources')

snakeplusplus.configure(workflow.pathvars)

class Find(SnakeCheckpoint):
    class OutputModel:
        subjects: list[str]
        ref: JobLoop[Path] = Field('{name}')
    def run(self, job, input, output, params, wildcards):
        output.ref.add(ROOT / 'resources' / 'ref.txt', name='ref')
        output(subjects=['01', '02'])

class Make(SnakeRule):
    result_template = 'sub-{subject}'
    class InputModel:
        ref: JobLoop[Path]
    class OutputModel:
        out: Path = Field('out.txt')
    def run(self, job, input, output, params, wildcards):
        output.out.write_text(wildcards.subject + input.ref[0].read_text())

class Collect(SnakeRule):
    class InputModel:
        outs: list[Path]
    class OutputModel:
        all: Path = Field('all.txt')
    def run(self, job, input, output, params, wildcards):
        output.all.write_text(','.join(p.read_text() for p in input.outs))

find = Find()
make = Make().set_input(ref=find.get_output('ref'))
collect = Collect().set_input(outs=make.foreach(subject=find.get_output('subjects')).get_output('out'))
everything = target(collect)

include: snakeplusplus.SNAKEFILE
snakeplusplus.build(locals())
'''


def _relocate_project(folder, config=''):
    folder.mkdir(parents=True)
    (folder / 'Snakefile').write_text(RELOCATE_SNAKEFILE)
    (folder / 'config.yaml').write_text(config or '{}\n')
    (folder / 'resources').mkdir()
    (folder / 'resources' / 'ref.txt').write_text('r')


def _snakemake(folder, *args):
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1', *args], capture_output=True, text=True, cwd=folder)
    errors = list((folder / 'logs').glob('*.error')) if (folder / 'logs').exists() else []
    assert p.returncode == 0 and not errors, p.stdout + p.stderr + ''.join(f.read_text() for f in errors)
    return p


def test_logs_write_paths_relative_to_the_pipeline_folder(tmp_path):
    """The pathvars of the Snakefile are full paths; inside the pipeline folder they are written
    relative to it."""
    proj = tmp_path / 'proj'
    _relocate_project(proj)
    _snakemake(proj)
    make_log = (proj / 'logs' / 'sub-01_make.log').read_text()
    assert make_log.splitlines()[1] == 'results/sub-01/make/'
    find_log = (proj / 'logs' / 'find.log').read_text()
    assert '"./resources/ref.txt"' in find_log  # a file recorded from elsewhere in the pipeline folder
    assert '"01"' in find_log  # values are left alone
    for log in (make_log, find_log):  # what is read back: line 2 and the output list (not the messages)
        assert str(proj) not in log.splitlines()[1] + log[log.rindex('```json'):]


def test_moving_the_whole_workflow_needs_nothing_to_run_again(tmp_path):
    _relocate_project(tmp_path / 'old' / 'proj')
    _snakemake(tmp_path / 'old' / 'proj')
    (tmp_path / 'new').mkdir()
    shutil.move(tmp_path / 'old' / 'proj', tmp_path / 'new' / 'proj')
    proj = tmp_path / 'new' / 'proj'
    p = _snakemake(proj, '-n')
    assert 'Nothing to be done' in p.stdout + p.stderr, p.stdout + p.stderr
    # jobs that read the outputs of others find them at the new place
    (proj / 'resources' / 'ref.txt').write_text('R')
    _snakemake(proj, '-R', 'make')
    assert (proj / 'results' / 'collect' / 'all.txt').read_text() == '01R,02R'


def test_results_outside_the_pipeline_folder_are_written_in_full(tmp_path):
    """Results on another disk (a pathvar in the config): their paths are written in full, so moving
    the pipeline folder still needs nothing to run again."""
    _relocate_project(tmp_path / 'old' / 'proj', config=f'pathvars:\n  results: {tmp_path / "bigdisk"}\n')
    _snakemake(tmp_path / 'old' / 'proj')
    make_log = (tmp_path / 'old' / 'proj' / 'logs' / 'sub-01_make.log').read_text()
    assert make_log.splitlines()[1] == f'{tmp_path / "bigdisk"}/sub-01/make/'
    (tmp_path / 'new').mkdir()
    shutil.move(tmp_path / 'old' / 'proj', tmp_path / 'new' / 'proj')
    proj = tmp_path / 'new' / 'proj'
    p = _snakemake(proj, '-n')
    assert 'Nothing to be done' in p.stdout + p.stderr, p.stdout + p.stderr
    _snakemake(proj, '-R', 'collect')
    assert (tmp_path / 'bigdisk' / 'collect' / 'all.txt').read_text() == '01r,02r'
    assert not (proj / 'results').exists()


def test_logs_in_the_old_pathvar_notation_are_refused(tmp_path):
    """A log with <results>/... from an older snakeplusplus is not read as a folder named <results>."""
    proj = tmp_path / 'proj'
    _relocate_project(proj)
    _snakemake(proj)
    log = proj / 'logs' / 'sub-01_make.log'
    st = log.stat()
    lines = log.read_text().splitlines(keepends=True)
    lines[1] = lines[1].replace('results/', '<results>/', 1)
    log.write_text(''.join(lines))
    os.utime(log, ns=(st.st_atime_ns, st.st_mtime_ns))
    # collect reads the outputs of make: from the log, which it refuses
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1', '-R', 'collect'], capture_output=True, text=True, cwd=proj)
    errors = ''.join(f.read_text() for f in (proj / 'logs').glob('*.error'))
    assert 'notation of an older snakeplusplus' in p.stdout + p.stderr + errors, p.stdout + p.stderr + errors


def test_logs_with_full_paths_are_still_read(tmp_path):
    """Logs with full paths on line 2 and in the output list, as older versions wrote them."""
    proj = tmp_path / 'proj'
    _relocate_project(proj)
    _snakemake(proj)
    for log in (proj / 'logs').glob('*.log'):
        st = log.stat()
        lines = log.read_text().splitlines(keepends=True)
        lines[1] = str(proj) + '/' + lines[1]
        log.write_text(''.join(lines).replace('"./resources/', f'"{proj}/resources/'))
        os.utime(log, ns=(st.st_atime_ns, st.st_mtime_ns))
    p = _snakemake(proj, '-n')
    assert 'Nothing to be done' in p.stdout + p.stderr, p.stdout + p.stderr
    _snakemake(proj, '-R', 'collect')
    assert (proj / 'results' / 'collect' / 'all.txt').read_text() == '01r,02r'


@pytest.mark.parametrize('block', [1, 7, 64, 65536])
def test_reading_the_output_mapping_of_a_log(tmp_path, block):
    """The mapping is found from the end of the log in blocks, whatever the block size."""
    from snakeplusplus.jobmonitor import _read_mapping_text
    mapping = '{\n  "by_name": {\n    "a": {"x": 1},\n    "b": "b.txt"\n  }\n}'
    cases = {
        'log': f'"job" started at ..., saving output to\nresults/\n{{"not": "this"}}\nOutput mapping\n\n```json\n{mapping}\n```\n',
        'note': f'header\n```json\n{mapping}\n```\nnote after the fence\n',
        'crlf': f'header\r\n```json\r\n{mapping}\r\n```\r\n',
        'start': f'{mapping}\n',
        'none': 'header\nno mapping { here\n',
    }
    for name, text in cases.items():
        f = tmp_path / f'{name}.log'
        f.write_bytes(text.encode())
        found = _read_mapping_text(str(f), block=block)
        if name == 'none':
            assert found is None
        else:
            assert json.loads(found) == json.loads(mapping), (name, found)


def test_pipeline_template(tmp_path):
    # the template that the website offers for download: it runs, from inside and from outside
    import importlib.util, zipfile
    spec = importlib.util.spec_from_file_location('docs_template_zip', HERE.parent / 'tools/docs_template_zip.py')
    hook = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(hook)
    with zipfile.ZipFile(hook.make_zip(tmp_path / 'template.zip')) as z:
        names = z.namelist()
        assert {'my-pipeline/AGENTS.md', 'my-pipeline/workflow/rules/__init__.py', 'my-pipeline/workflow/scripts/__init__.py',
                'my-pipeline/config/samples.json', 'my-pipeline/results/', 'my-pipeline/logs/'} <= set(names)
        z.extractall(tmp_path)
    folder = tmp_path / 'my-pipeline'
    snakemake = lambda cwd, *args: subprocess.run([sys.executable, '-m', 'snakemake', *args],
                                                  capture_output=True, text=True, cwd=cwd)
    p = snakemake(folder)   # in the pipeline folder
    assert p.returncode == 0, p.stdout + p.stderr
    assert (folder / 'results/sample-world/greet/greeting.txt').read_text() == 'Hello, world!\n'
    assert (folder / 'logs/sample-snakemake_greet.log').exists()
    # in a folder of one's own, with a copy of the config: the run's files are there
    study = tmp_path / 'study'
    shutil.copytree(folder / 'config', study / 'config')
    config = study / 'config/config.yaml'
    config.write_text(config.read_text().replace('greeting: Hello', 'greeting: Hoi'))
    p = snakemake(study, '-s', str(folder / 'workflow/Snakefile'))
    assert p.returncode == 0, p.stdout + p.stderr
    assert (study / 'results/sample-world/greet/greeting.txt').read_text() == 'Hoi, world!\n'
    assert (study / 'logs/sample-snakemake_greet.log').exists() and (study / '.snakemake').is_dir()
    # elsewhere, without a config: Snakemake's own error, nothing written
    p = snakemake(tmp_path, '-s', str(folder / 'workflow/Snakefile'), '-n')
    assert p.returncode != 0 and 'Workflow defines configfile config/config.yaml but it is not present' in p.stdout + p.stderr
    assert not (tmp_path / '.snakemake').exists()


NO_CONFIG_SNAKEFILE = """
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, Field
snakeplusplus.configure(dict(logs='logs', results=RESULTS))

class Hello(SnakeRule):
    class OutputModel:
        out: Path = Field('hello.txt')
    def run(self, job, input, output, params, wildcards):
        output.out.write_text(config.get('word', 'hello'))

hello = Hello()
snakeplusplus.build(locals())
"""


def test_working_directory_is_checked(tmp_path):
    pipe, study, elsewhere = tmp_path / 'pipe', tmp_path / 'study', tmp_path / 'elsewhere'
    for folder in (pipe, study, elsewhere):
        folder.mkdir()
    (pipe / 'Snakefile').write_text(NO_CONFIG_SNAKEFILE.replace('RESULTS', "'results'"))
    snakemake = lambda cwd, *args: subprocess.run([sys.executable, '-m', 'snakemake', '-c1', '-s', str(pipe / 'Snakefile'),
                                                   *args], capture_output=True, text=True, cwd=cwd)
    # no config file: in the pipeline's own folder, or with --directory
    p = snakemake(pipe, '--config', 'word=hoi')
    assert p.returncode == 0, p.stdout + p.stderr
    assert (pipe / 'results/hello/hello.txt').read_text() == 'hoi'
    p = snakemake(elsewhere, '--directory', str(study))
    assert p.returncode == 0, p.stdout + p.stderr
    assert (study / 'results/hello/hello.txt').exists()
    p = snakemake(elsewhere, '-n')
    assert p.returncode != 0
    assert ("No config file specified. To run the pipeline outside its own folder, add --directory <folder>. "
            "Results and logs will appear in <folder>/results and <folder>/logs.") in p.stdout + p.stderr
    assert not (elsewhere / '.snakemake').exists()
    # an absolute results folder is shown as it is
    (pipe / 'Snakefile').write_text(NO_CONFIG_SNAKEFILE.replace('RESULTS', f"'{tmp_path}/scratch'"))
    p = snakemake(elsewhere, '-n')
    assert f"Results and logs will appear in {tmp_path}/scratch and <folder>/logs." in p.stdout + p.stderr
    (pipe / 'Snakefile').write_text(NO_CONFIG_SNAKEFILE.replace('RESULTS', "'results'"))
    # a config file: in the working directory or its config/ folder
    (study / 'config').mkdir()
    for config in (study / 'run.yaml', study / 'config/config.yaml'):
        config.write_text('word: hallo\n')
        p = snakemake(study, '--configfile', str(config), '-n')
        assert p.returncode == 0, p.stdout + p.stderr
    p = snakemake(elsewhere, '--configfile', str(study / 'config/config.yaml'), '-n')
    assert p.returncode != 0
    assert (f"The config file {study}/config/config.yaml is not in the working directory {elsewhere} (or its config/ "
            f"folder), where this run would keep its results, logs and .snakemake. Run snakemake in {study}, or "
            f"add --directory {study}.") in p.stdout + p.stderr
    p = snakemake(elsewhere, '--configfile', str(study / 'config/config.yaml'), '--directory', str(study), '-n')
    assert p.returncode == 0, p.stdout + p.stderr
    # a working directory that cannot be written
    if os.geteuid() != 0:   # root can write anywhere
        os.chmod(elsewhere, 0o555)
        try:
            p = snakemake(elsewhere, '--config', 'word=x', '--directory', str(elsewhere), '-n')
            assert p.returncode != 0 and f"The working directory {elsewhere} is not writable" in p.stdout + p.stderr
        finally:
            os.chmod(elsewhere, 0o755)


MEMORY_SNAKEFILE = """
import sys
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field
snakeplusplus.configure(dict(logs='logs', results='results'), options=config.get('options'))

ALLOCATE = "x = bytearray({mb} * 2**20); x[::4096] = bytes(len(x[::4096]))"

class Memory(SnakeRule):
    class OutputModel:
        done: Path = Field('done.txt')
    def run(self, job, input, output, params, wildcards):
        job.run([sys.executable, '-c', ALLOCATE.format(mb=200)])
        job.run([sys.executable, '-c', 'pass'])
        job.shell(f"{sys.executable} -c '{ALLOCATE.format(mb=120)}' | cat")
        job.run(['no-such-tool'], fail_on_error=False)
        output.done.write_text('done')

class Failing(SnakeRule):
    class OutputModel:
        done: Path = Field('done.txt')
    def run(self, job, input, output, params, wildcards):
        job.run(['sh', '-c', 'exit 3'])

memory = Memory()
failing = Failing()
everything = target(memory)
with_failure = target(memory, failing)
"""


def test_memory_and_duration_per_command(tmp_path):
    from snakeplusplus.timeline import read_log
    p = run_targets(tmp_path, MEMORY_SNAKEFILE)
    assert p.returncode == 0, p.stdout + p.stderr
    log = (tmp_path / 'logs/memory.error').read_text()   # no-such-tool fails it
    assert 'no-such-tool: No such file or directory' in log
    job = read_log(str(tmp_path / 'logs/memory.error'))
    peaks = [c['peak'] / 2**20 for c in job['commands'][:3]]
    assert [c['exit_code'] for c in job['commands']] == [0, 0, 0, 127]
    assert 200 <= peaks[0] < 230                  # the command's own memory, not that of the job's Python
    assert peaks[1] < 40                          # a small command stays small
    assert 120 <= peaks[2] < 150                  # a shell script is measured as well
    assert 200 <= job['peak_commands'] / 2**20 < 230 and job['peak_python']
    assert job['commands'][3]['peak'] is None     # it never started
    assert job['state'] == 'error' and job['error'].startswith('no-such-tool exited with code 127')


def test_target_writes_diagram_and_timeline(tmp_path):
    from snakeplusplus.timeline import read_log
    p = run_targets(tmp_path, MEMORY_SNAKEFILE, 'with_failure')
    assert p.returncode == 0, p.stdout + p.stderr
    # written also when a job it depends on failed
    assert (tmp_path / 'logs/with_failure.error').exists()
    page = (tmp_path / 'results/with_failure/timeline.html').read_text()
    assert 'failing' in page and 'memory' in page and '../../logs/failing.error' in page
    assert 'Diagram of with_failure' in (tmp_path / 'results/with_failure/diagram.html').read_text()
    assert 'Timeline: results/with_failure/timeline.html' in (tmp_path / 'logs/with_failure.error').read_text()
    # switched off in the config
    p = run_targets(tmp_path, MEMORY_SNAKEFILE, 'everything', '--config', 'options={"timeline": false}')
    assert p.returncode == 0, p.stdout + p.stderr
    assert (tmp_path / 'results/everything/diagram.html').exists()
    assert not (tmp_path / 'results/everything/timeline.html').exists()


def test_options_are_checked():
    import snakeplusplus
    with pytest.raises(ValueError, match=r"unknown option\(s\) timelines; the options are: diagram \(default True\)"):
        snakeplusplus.configure(dict(logs='logs', results='results'), options={'timelines': False})
    with pytest.raises(ValueError, match="option timeline must be true or false"):
        snakeplusplus.configure(dict(logs='logs', results='results'), options={'timeline': 'no'})


def test_timeline_of_a_target(tmp_path):
    # the jobs of a target, whichever runs made them, with totals and the critical path
    shutil.copytree(HERE.parent / 'examples/concepts/data', tmp_path / 'data')
    loops = str(HERE.parent / 'examples/concepts/loops.smk')
    def snakemake(*args):
        return subprocess.run([sys.executable, '-m', 'snakemake', '-s', loops, '-c2', '--directory', str(tmp_path),
                               *args], capture_output=True, text=True)
    assert snakemake('test_run').returncode == 0            # a preliminary target first
    assert snakemake().returncode == 0                       # then the rest
    from snakeplusplus.diagram import load_pipeline, rules_for
    from snakeplusplus.timeline import collect
    cwd = os.getcwd()
    try:
        os.chdir(tmp_path)
        builder = load_pipeline(loops)
        runs, totals, critical, not_run = collect(builder, builder.rules['everything'], exclude_target=True)
        assert totals['failed'] == 0 and not not_run and totals['succeeded'] == totals['jobs']
        assert totals['critical'] <= totals['compute']
        assert critical and all(log in runs for log in critical)
        # one job of measure is shared with test_run, and counted once
        assert sum(j['rule'] == 'measure' for j in runs.values()) == 6
        # the diagram of a target has only the rules it needs
        assert set(rules_for(builder, builder.rules['test_run'])) == {'measure', 'test_run'}
        assert 'find_sessions' in rules_for(builder, builder.rules['everything'])
    finally:
        os.chdir(cwd)
    p = subprocess.run([sys.executable, '-m', 'snakeplusplus.timeline', loops, '--directory', str(tmp_path),
                        '-t', 'test_run', '-o', str(tmp_path / 'tl.html')], capture_output=True, text=True)
    assert p.returncode == 0, p.stdout + p.stderr
    assert 'Timeline of test_run' in (tmp_path / 'tl.html').read_text()


SLOW_SNAKEFILE = """
import time
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field
snakeplusplus.configure(dict(logs='logs', results='results'))

class Slow(SnakeRule):
    result_template = 'n-{n}'
    class OutputModel:
        done: Path = Field('done.txt')
    def run(self, job, input, output, params, wildcards):
        job.run(['sleep', '3'])
        output.done.write_text('done')

class Broken(SnakeRule):
    class OutputModel:
        done: Path = Field('done.txt')
    def run(self, job, input, output, params, wildcards):
        raise ValueError('broken')

slow = Slow()
broken = Broken()
everything = target(slow.foreach(n=['1', '2', '3', '4']), broken)
snakeplusplus.build(locals())
"""


def test_timeline_while_running(tmp_path):
    # running and queued jobs are not failures; the page goes where the target writes it
    import time
    (tmp_path / 'Snakefile').write_text(SLOW_SNAKEFILE)
    run = subprocess.Popen([sys.executable, '-m', 'snakemake', '-c1'], cwd=tmp_path,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        logs = tmp_path / 'logs'
        deadline = time.time() + 120
        while time.time() < deadline:
            names = [f.name for f in logs.iterdir()] if logs.exists() else []
            if any(n.endswith('.running') for n in names) and any(n.endswith('_slow.log') for n in names):
                break
            time.sleep(0.5)
        p = subprocess.run([sys.executable, '-m', 'snakeplusplus.timeline'], cwd=tmp_path,
                           capture_output=True, text=True)
        assert p.returncode == 0, p.stdout + p.stderr
        page = (tmp_path / 'results/everything/timeline.html').read_text()
        line = p.stdout.splitlines()[-1]
        assert 'running' in line and 'queued' in line, line
        failed = int(re.search(r'(\d+) failed', line).group(1)) if 'failed' in line else 0
        assert failed <= 1                      # only broken can have failed
        assert 'left' in line and 'time left (estimate)' in page
        assert '>queued</text>' in page
    finally:
        run.wait(timeout=180)
    p = subprocess.run([sys.executable, '-m', 'snakeplusplus.timeline'], cwd=tmp_path, capture_output=True, text=True)
    assert p.stdout.splitlines()[-1] == '4 of 6 jobs succeeded, 2 failed'   # broken, and the target


BY_EXAMPLE = HERE.parent / 'examples' / 'variants-by-example'


def _by_example(tmp_path, case, *args, config=None):
    """Run one case of the page "Variants and scenarios by example" in a copy of its folder."""
    if not (tmp_path / 'steps.py').exists():
        for f in BY_EXAMPLE.iterdir():
            if f.suffix in ('.py', '.smk', '.yaml'):
                shutil.copy(f, tmp_path / f.name)
    if config is not None:
        (tmp_path / f'case{case}.yaml').write_text(config)
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c2', '-s', f'case{case}.smk', *args],
                       cwd=tmp_path, capture_output=True, text=True)
    counts = {}
    for job in jobs_run(p):
        counts[job] = counts.get(job, 0) + 1
    counts.pop('everything', None)
    return p, counts


def test_variants_by_example(tmp_path):
    read = lambda case, folder: (tmp_path / f'results/case{case}/{folder}/x.txt').read_text()
    folders = lambda case, rule: sorted(f.name for f in (tmp_path / f'results/case{case}').iterdir()
                                        if f.name == rule or f.name.startswith(rule + '('))
    # case 1: one setting at a time
    p, jobs = _by_example(tmp_path, 1)
    assert p.returncode == 0, p.stdout + p.stderr
    assert jobs == {'a': 1, 'b': 1, 'd': 1} and read(1, 'd') == 'a(1) > b(1) > d(1)'
    p, jobs = _by_example(tmp_path, 1, '--config', 'params={"D": {"route": "c"}}')
    assert jobs == {'c': 1, 'd': 1} and read(1, 'd') == 'c(1) > d(1)'
    # case 2: settings of one rule
    p, jobs = _by_example(tmp_path, 2)
    assert p.returncode == 0, p.stdout + p.stderr
    assert jobs == {'a': 1, 'b': 1, 'd': 2}
    assert (read(2, 'd'), read(2, 'd(strong)')) == ('a(1) > b(1) > d(1)', 'a(1) > b(1) > d(5)')
    # case 3: two routes
    p, jobs = _by_example(tmp_path, 3)
    assert p.returncode == 0, p.stdout + p.stderr
    assert jobs == {'a': 1, 'b': 1, 'c': 1, 'd': 2}
    assert (read(3, 'd'), read(3, 'd(route_c)')) == ('a(1) > b(1) > d(1)', 'c(1) > d(1)')
    # case 4: presets that change earlier rules
    p, jobs = _by_example(tmp_path, 4)
    assert p.returncode == 0, p.stdout + p.stderr
    assert jobs == {'a': 2, 'b': 3, 'c': 1, 'd': 4}
    assert [read(4, f) for f in ('d', 'd(route_c)', 'd(a5)', 'd(b5)')] == [
        'a(1) > b(1) > d(1)', 'c(1) > d(1)', 'a(5) > b(1) > d(1)', 'a(1) > b(5) > d(1)']
    assert folders(4, 'a') == ['a', 'a(a5)'] and folders(4, 'b') == ['b', 'b(a5)', 'b(b5)']
    # case 5: combinations of presets
    p, jobs = _by_example(tmp_path, 5)
    assert p.returncode == 0, p.stdout + p.stderr
    assert jobs == {'a': 1, 'b': 1, 'c': 1, 'd': 4}
    assert folders(5, 'd') == ['d', 'd(route_c)', 'd(route_c+strong)', 'd(strong)']
    assert read(5, 'd(route_c+strong)') == 'c(1) > d(5)'


def test_variants_by_example_mistakes(tmp_path):
    out = lambda p: p.stdout + p.stderr
    p, _ = _by_example(tmp_path, 2, '-n', config='presets:\n  strong: {E: {strength: 5}}\nvariants: [[], strong]\n')
    assert 'presets.strong sets parameters of E, which is neither a rule nor a rule class of this pipeline' in out(p)
    p, _ = _by_example(tmp_path, 2, '-n', config='presets:\n  strong: {D: {strength: 5}}\nvariants: [[], medium]\n')
    assert "configure(): variant 'medium': medium is not a preset; the presets are: strong" in out(p)
    p, _ = _by_example(tmp_path, 3, '-n', config='presets:\n  route_x: {D: {route: x}}\nvariants: [[], route_x]\n')
    assert "presets.route_x: D.route='x' is not valid" in out(p)
    p, _ = _by_example(tmp_path, 4, '-n', config='presets:\n  a5: {A: {strength: 5}}\n  a6: {a: {strength: 6}}\n'
                                              'variants: [[], [a5, a6]]\n')
    assert 'variant a5+a6: the presets a5, a6 set a.strength to different values (a5: 5, a6: 6)' in out(p)


PRESETS_SNAKEFILE = """
configfile: 'config.yaml'
import json
from pathlib import Path
from typing import Literal
import snakeplusplus
from snakeplusplus import target, Field
from steps import Step
snakeplusplus.configure(dict(logs='logs', results='results'), config.get('params'),
                        variants=config.get('variants'), presets=config.get('presets'))

class A(Step): pass
class B(Step): pass
class C(Step): pass
class D(Step):
    class InputModel:
        x: Path
    class ParamModel:
        strength: int = 1
        route: Literal['ab', 'c'] = 'ab'
    class OutputModel:
        x: Path = Field('x.txt')
        presets: Path = Field('presets.json')
    def run(self, job, input, output, params, wildcards):
        output.x.write_text(input.x.read_text() + f' > {self.name}({params.strength})')
        output.presets.write_text(json.dumps(job.presets))

a = A()
b = B().set_input(x=a.get_output('x'))
c = C()
d = D()
d.set_input(x=lambda params: {'ab': b.get_output('x'), 'c': c.get_output('x')}[params.route])
everything = target(d)
snakeplusplus.build(locals())
"""


def test_comparing_variants(tmp_path):
    shutil.copy(BY_EXAMPLE / 'steps.py', tmp_path / 'steps.py')
    snakefile = PRESETS_SNAKEFILE.replace("everything = target(d)", """
from snakeplusplus import SnakeRule, JobLoop
class Table(SnakeRule):
    class InputModel:
        xs: JobLoop[Path]
    class OutputModel:
        table: Path = Field('table.txt')
    def run(self, job, input, output, params, wildcards):
        output.table.write_text('\\n'.join(f'{k["presets"]}: {x.read_text()}' for k, x in input.xs.items()))

table = Table().set_input(xs=d.foreach_variant().get_output('x'))
everything = target(table)
""")
    (tmp_path / 'Snakefile').write_text(snakefile)
    (tmp_path / 'config.yaml').write_text('presets:\n  strong_b: {B: {strength: 5}}\n  route_c: {D: {route: c}}\n'
                                          'variants: [[], strong_b, [strong_b, route_c]]\n')
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1'], cwd=tmp_path, capture_output=True, text=True)
    assert p.returncode == 0, p.stdout + p.stderr
    assert jobs_run(p).count('table') == 1   # the same job for all variants
    assert (tmp_path / 'results/table/table.txt').read_text().splitlines() == [
        '_: a(1) > b(1) > d(1)', 'strong_b: a(1) > b(5) > d(1)', 'strong_b+route_c: c(1) > d(1)']
    # the base variant without its internal value, in the log and in name patterns
    assert (tmp_path / 'logs/d.log').read_text().startswith('"d(D)" started at')
    assert (tmp_path / 'logs/d(strong_b).log').read_text().startswith('"d(D)<presets=strong_b>" started at')
    assert 'logs/d[(presets)].log' in (tmp_path / 'results/everything/diagram.html').read_text()


PARAM_LOOP_SNAKEFILE = """
configfile: 'config.yaml'
import json
from pathlib import Path
from typing import Literal
import snakeplusplus
from snakeplusplus import SnakeRule, Field, JobLoop, target
from steps import Step
snakeplusplus.configure(dict(logs='logs', results='results'), config.get('params'),
                        presets=config.get('presets'), variants=config.get('variants'))

class Track(Step):
    result_template = '{tract}'
class Package(SnakeRule):
    class InputModel:
        tracks: JobLoop[Path]
    class ParamModel:
        tracts: list[str] = ['AF', 'CST', 'SLF2']
    class OutputModel:
        listing: Path = Field('tracts.txt')
    def run(self, job, input, output, params, wildcards):
        output.listing.write_text(' '.join(wc.tract for wc, _ in input.tracks.items()))

track = Track()
package = Package()
tract_loop = track.foreach(tract=lambda params: params.tracts)
package.set_input(tracks=tract_loop.get_output('x'))
everything = target(package)
snakeplusplus.build(locals())
"""


def test_loop_over_a_parameter(tmp_path):
    shutil.copy(BY_EXAMPLE / 'steps.py', tmp_path / 'steps.py')
    (tmp_path / 'Snakefile').write_text(PARAM_LOOP_SNAKEFILE)

    def run(config, *args, snakefile=PARAM_LOOP_SNAKEFILE):
        (tmp_path / 'Snakefile').write_text(snakefile)
        (tmp_path / 'config.yaml').write_text(config)
        p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1', *args], cwd=tmp_path, capture_output=True, text=True)
        return p, sorted(j for j in jobs_run(p) if j != 'everything')
    # a preset narrows the loop: the 'fewer' variant only asks for SLF2's job (shared with the base variant)
    p, jobs = run('presets:\n  fewer: {Package: {tracts: [SLF2]}}\nvariants: [[], fewer]\n')
    assert p.returncode == 0, p.stdout + p.stderr
    assert jobs == ['package', 'package', 'track', 'track', 'track']
    assert (tmp_path / 'results/package/tracts.txt').read_text() == 'AF CST SLF2'
    assert (tmp_path / 'results/package(fewer)/tracts.txt').read_text() == 'SLF2'
    # only the variant with fewer tracts: the other tracks are not run
    (tmp_path / 'results').rename(tmp_path / 'old_results')
    p, jobs = run('presets:\n  fewer: {Package: {tracts: [SLF2]}}\nvariants: [fewer]\n', '--forceall')
    assert jobs == ['package', 'track']
    # mistakes, when the Snakefile is loaded
    p, _ = run('presets:\n  bad: {Package: {tracts: SLF2}}\nvariants: [[], bad]\n', '-n')
    assert "Package.tracts" in p.stdout + p.stderr and p.returncode != 0   # not a list: refused by its type
    p, _ = run('presets:\n  bad: {Package: {tracts: [AF, a/b]}}\nvariants: [[], bad]\n', '-n')
    assert "Package.tracks: the loop over tract of Track in variant bad: 'a/b' is not a valid wildcard value" \
        in p.stdout + p.stderr
    p, _ = run('presets: {}\nvariants: [[]]\n', '-n',
               snakefile=PARAM_LOOP_SNAKEFILE.replace("params.tracts", "params.tract"))
    assert ("Package.tracks: the loop over tract of Track in the base variant: <lambda>(params) failed: "
            "AttributeError") in p.stdout + p.stderr
    # the same loop for another rule reads that rule's parameters
    other = PARAM_LOOP_SNAKEFILE.replace("package.set_input(tracks=tract_loop.get_output('x'))",
                                         "package.set_input(tracks=tract_loop.get_output('x'))\n"
                                         "other = Package(tracts=['CST']).set_input(tracks=tract_loop.get_output('x'))\n"
                                         "also = target(other)")
    p, _ = run('presets: {}\nvariants: [[]]\n', '--forceall', 'everything', 'also', snakefile=other)
    assert p.returncode == 0, p.stdout + p.stderr
    assert (tmp_path / 'results/other/tracts.txt').read_text() == 'CST'


def test_input_chosen_by_a_parameter(tmp_path):
    shutil.copy(BY_EXAMPLE / 'steps.py', tmp_path / 'steps.py')
    assert "d.set_input(x=lambda params:" in PRESETS_SNAKEFILE
    (tmp_path / 'Snakefile').write_text(PRESETS_SNAKEFILE)
    (tmp_path / 'config.yaml').write_text('presets:\n  route_c: {D: {route: c}}\nvariants: [[], route_c]\n')
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1'], cwd=tmp_path, capture_output=True, text=True)
    assert p.returncode == 0, p.stdout + p.stderr
    assert (tmp_path / 'results/d(route_c)/x.txt').read_text() == 'c(1) > d(1)'
    assert (tmp_path / 'results/d/x.txt').read_text() == 'a(1) > b(1) > d(1)'
    # the diagram: one dashed arrow per connection, with the variants that use it
    page = (tmp_path / 'results/everything/diagram.html').read_text()
    assert '-.->|"x in base"|' in page and '-.->|"x in route_c"|' in page


def test_presets(tmp_path):
    shutil.copy(BY_EXAMPLE / 'steps.py', tmp_path / 'steps.py')
    (tmp_path / 'Snakefile').write_text(PRESETS_SNAKEFILE)

    def run(config, *args):
        (tmp_path / 'config.yaml').write_text(config)
        p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1', *args], cwd=tmp_path, capture_output=True, text=True)
        return p, sorted(j for j in jobs_run(p) if j != 'everything')
    read = lambda folder, name='x.txt': (tmp_path / f'results/{folder}/{name}').read_text()

    # only the base variant: the plain pipeline
    p, jobs = run('presets: {}\nvariants: [[]]\n')
    assert p.returncode == 0, p.stdout + p.stderr
    assert jobs == ['a', 'b', 'd'] and read('d') == 'a(1) > b(1) > d(1)' and read('d', 'presets.json') == '{}'
    assert sorted(f.name for f in (tmp_path / 'logs').iterdir()) == ['a.log', 'b.log', 'd.log', 'everything.log']

    # a job carries only the presets that change its rule, or a job it depends on
    config = ('presets:\n  strong_b: {B: {strength: 5}}\n  route_c: {D: {route: c}}\n'
              'variants: [[], strong_b, route_c, [strong_b, route_c]]\n')
    p, jobs = run(config)
    assert p.returncode == 0, p.stdout + p.stderr
    assert jobs == ['b', 'c', 'd', 'd']   # b(strong_b), c, d(strong_b), d(route_c)
    assert read('b(strong_b)') == 'a(1) > b(5)' and read('d(strong_b)') == 'a(1) > b(5) > d(1)'
    assert read('d(route_c)') == 'c(1) > d(1)'
    assert not (tmp_path / 'results/d(strong_b+route_c)').exists()   # the same job as d(route_c)
    assert (tmp_path / 'logs/d(strong_b).log').exists()
    assert json.loads(read('d(strong_b)', 'presets.json')) == {'strong_b': {'B': {'strength': 5}}}
    assert json.loads(read('d(route_c)', 'presets.json')) == {'route_c': {'D': {'route': 'c'}}}
    p, jobs = run(config)
    assert 'Nothing to be done' in p.stdout + p.stderr

    # a change to a preset reruns only its jobs; a preset may name the rule instead of its class
    p, jobs = run(config.replace('B: {strength: 5}', 'b: {strength: 6}'))
    assert jobs == ['b', 'd'] and read('d(strong_b)') == 'a(1) > b(6) > d(1)'

    # mistakes
    def out(config):
        p, _ = run(config, '-n')
        return p.stdout + p.stderr
    assert ('presets.x sets parameters of E, which is neither a rule nor a rule class of this pipeline'
            in out('presets:\n  x: {E: {strength: 2}}\nvariants: [[], x]\n'))
    assert ('variant x+y: the presets x, y set b.strength to different values (x: 2, y: 3)'
            in out('presets:\n  x: {B: {strength: 2}}\n  y: {b: {strength: 3}}\nvariants: [[], [x, y]]\n'))
    assert ("configure(): variant ['x', 'z']: z is not a preset; the presets are: x"
            in out('presets:\n  x: {B: {strength: 2}}\nvariants: [[], [x, z]]\n'))
    assert ('presets.x sets B.width, but B has no such parameter; its parameters are: strength'
            in out('presets:\n  x: {B: {width: 2}}\nvariants: [[], x]\n'))


HIERARCHY_SNAKEFILE = """
configfile: 'config.yaml'
import snakeplusplus
from snakeplusplus import target
from steps import Step
snakeplusplus.configure(dict(logs='logs', results='results'), config.get('params'),
                        variants=config.get('variants'), presets=config.get('presets'))

class Route(Step): pass          # the parent class of the two routes
class AnatRoute(Route): pass
class DwiRoute(Route): pass
class Other(Step): pass

anat = AnatRoute()
dwi = DwiRoute()
other = Other()
everything = target(anat, dwi, other)
snakeplusplus.build(locals())
"""


def test_settings_for_parent_classes(tmp_path):
    shutil.copy(BY_EXAMPLE / 'steps.py', tmp_path / 'steps.py')
    (tmp_path / 'Snakefile').write_text(HIERARCHY_SNAKEFILE)

    def run(config, *args):
        (tmp_path / 'config.yaml').write_text(config)
        return subprocess.run([sys.executable, '-m', 'snakemake', '-c1', *args], cwd=tmp_path,
                              capture_output=True, text=True)
    read = lambda folder: (tmp_path / f'results/{folder}/x.txt').read_text()
    # params: a parent class's apply to its subclasses; a subclass's own win
    p = run('params:\n  Route: {strength: 2}\n  DwiRoute: {strength: 3}\npresets: {}\nvariants: [[]]\n')
    assert p.returncode == 0, p.stdout + p.stderr
    assert (read('anat'), read('dwi'), read('other')) == ('anat(2)', 'dwi(3)', 'other(1)')
    assert 'Warning: the config has parameters for Route' not in p.stderr
    # presets: the same order, and the rule's name over all classes
    p = run('presets:\n  fast: {Route: {strength: 9}}\n  mixed: {Route: {strength: 8}, DwiRoute: {strength: 4}, anat: {strength: 5}}\n'
            'variants: [fast, mixed]\n')
    assert p.returncode == 0, p.stdout + p.stderr
    assert (read('anat(fast)'), read('dwi(fast)'), read('other')) == ('anat(9)', 'dwi(9)', 'other(1)')
    assert (read('anat(mixed)'), read('dwi(mixed)')) == ('anat(5)', 'dwi(4)')
    assert not (tmp_path / 'results/other(fast)').exists()


ROUTE_SWITCH_SNAKEFILE = """
configfile: 'config.yaml'
from pathlib import Path
from typing import Literal
import snakeplusplus
from snakeplusplus import target
from steps import Step
snakeplusplus.configure(dict(logs='logs', results='results'), config.get('params'),
                        variants=config.get('variants'), presets=config.get('presets'))

class Legacy(Step): pass
class Qsiprep(Step): pass
class AnatRoute(Step):
    class InputModel:
        x: Path      # required: every route that can occur needs a case
    class ParamModel:
        strength: int = 1
        route: Literal['qsiprep', 'legacy', 'preprocessed'] = 'qsiprep'

legacy = Legacy()
CASES
anat_route = AnatRoute()
anat_route.set_input(x=lambda params: cases[params.route])
everything = target(anat_route)
snakeplusplus.build(locals())
"""


def test_param_function_is_evaluated_per_variant(tmp_path):
    # a function of the parameters is evaluated for the values in use only: a route that no
    # variant takes needs nothing
    shutil.copy(BY_EXAMPLE / 'steps.py', tmp_path / 'steps.py')

    def run(cases, config):
        (tmp_path / 'Snakefile').write_text(ROUTE_SWITCH_SNAKEFILE.replace('CASES', cases))
        (tmp_path / 'config.yaml').write_text(config)
        p = subprocess.run([sys.executable, '-m', 'snakemake', '-c1', '-n'], cwd=tmp_path, capture_output=True, text=True)
        return p.returncode, p.stdout + p.stderr
    legacy_only = "cases = {'legacy': legacy.get_output('x')}"
    both = "qsiprep = Qsiprep()\ncases = {'legacy': legacy.get_output('x'), 'qsiprep': qsiprep.get_output('x')}"
    message = "AnatRoute.x: <lambda>(params){} failed: KeyError: '{}'"
    # only legacy in use
    code, out = run(legacy_only, 'params:\n  AnatRoute: {route: legacy}\npresets: {}\nvariants: [[]]\n')
    assert code == 0, out
    # the default (qsiprep) in use, without a connection
    code, out = run(legacy_only, 'presets: {}\nvariants: [[]]\n')
    assert code != 0 and message.format(' in the base variant', 'qsiprep') in out, out
    # a preset that gives a value without a connection
    code, out = run(legacy_only, 'params:\n  AnatRoute: {route: legacy}\npresets:\n  pre: {AnatRoute: {route: preprocessed}}\n'
                                 'variants: [[], pre]\n')
    assert code != 0 and message.format(' in variant pre', 'preprocessed') in out, out
    # every variant sets the route: the default is never used
    code, out = run(legacy_only, 'presets:\n  leg: {AnatRoute: {route: legacy}}\n  strong: {AnatRoute: {strength: 5}}\n'
                                 'variants: [leg, [leg, strong]]\n')
    assert code == 0, out
    # ... but a variant that leaves it alone uses the default
    code, out = run(legacy_only, 'presets:\n  leg: {AnatRoute: {route: legacy}}\n  strong: {AnatRoute: {strength: 5}}\n'
                                 'variants: [leg, strong]\n')
    assert code != 0 and message.format(' in variant strong', 'qsiprep') in out, out
    # two routes in use, each with a connection
    code, out = run(both, 'params:\n  AnatRoute: {route: legacy}\npresets:\n  q: {AnatRoute: {route: qsiprep}}\n'
                          'variants: [[], q]\n')
    assert code == 0, out


def test_pipeline_loaded_twice_in_one_process(tmp_path):
    # Snakemake runs all Snakefiles of a process in one namespace: a second workflow must still
    # include snakeplusplus.smk itself (it failed with a KeyError in Snakemake's line maps)
    for f in ('steps.py', 'case2.smk', 'case2.yaml'):
        shutil.copy(BY_EXAMPLE / f, tmp_path / f)
    code = ("from snakeplusplus.diagram import load_pipeline\n"
            "for i in range(3):\n"
            "    load_pipeline('case2.smk')\n"
            "print('loaded 3 times')\n")
    p = subprocess.run([sys.executable, '-c', code], cwd=tmp_path, capture_output=True, text=True)
    assert p.returncode == 0 and 'loaded 3 times' in p.stdout, p.stdout + p.stderr


def test_variants_example(tmp_path):
    # the example of the page "Compare pipeline variants"
    for name in ['Snakefile', 'config.yaml']:
        shutil.copy(HERE.parent / 'examples/variants' / name, tmp_path / name)
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c4'], cwd=tmp_path, capture_output=True, text=True)
    assert p.returncode == 0, p.stdout + p.stderr
    rows = json.loads((tmp_path / 'results/compare/comparison.json').read_text())
    assert [(r['variant'], r['method'], r['cutoff'], r['labels']) for r in rows if r['subject'] == '01'] == [
        ('_', 'csd', 0.1, 'qsiprep'),            # the base variant: the defaults
        ('ss3t', 'ss3t', 0.06, 'qsiprep'),       # the parameters of preset ss3t
        ('legacy', 'csd', 0.1, 'legacy')]        # preset legacy: switch('route') chose t1_resample
    ran = jobs_run(p)
    # shared jobs run once: qsiprep and slant serve the base variant and ss3t
    assert ran.count('qsiprep') == 2 and ran.count('t1_resample') == 2 and ran.count('slant') == 4
    assert ran.count('dwi_fod') == 6 and ran.count('tckgen') == 6
    assert (tmp_path / 'logs/sub-01_tckgen(ss3t).log').exists() and (tmp_path / 'logs/sub-01_slant.log').exists()
    assert not (tmp_path / 'logs/sub-01_slant(ss3t).log').exists()
    # changing a preset's parameter reruns its jobs, and only those
    p = subprocess.run([sys.executable, '-m', 'snakemake', '-c4', '-n', '--config',
                        'presets={"ss3t": {"DwiFod": {"method": "ss3t"}, "Tckgen": {"cutoff": 0.05}}, '
                        '"legacy": {"Slant": {"route": "legacy"}}}'],
                       cwd=tmp_path, capture_output=True, text=True)
    assert p.returncode == 0, p.stdout + p.stderr
    assert jobs_run(p) == ['compare', 'everything', 'tckgen', 'tckgen']


def _variant_rules():
    from snakeplusplus import SnakeRule, Field

    class Prep(SnakeRule):
        result_template = 'sub-{subject}'
        class OutputModel:
            t1w: Path = Field('t1w.nii')

    class Fod(SnakeRule):
        result_template = 'sub-{subject}/{rule}({fod})'
        class ParamModel:
            method: str = 'csd'
            lmax: int = 8
        class OutputModel:
            fod: Path = Field('fod.mif')

    class Plain(SnakeRule):
        result_template = 'sub-{subject}'
        class ParamModel:
            method: str = 'x'

    return Prep, Fod, Plain


def test_old_variants_form_is_refused():
    import snakeplusplus
    with pytest.raises(ValueError, match=r"configure\(\): variants are combinations of presets now"):
        snakeplusplus.configure(dict(logs='logs', results='results'),
                                variants={'fod': {'csd': {}, 'ss3t': {'Fod': {'method': 'ss3t'}}}})


def test_foreach_partial():
    Prep, Fod, Plain = _variant_rules()
    scenarios = [dict(prep='a', fod='csd'), dict(prep='a', fod='ss3t'), dict(prep='b', fod='csd')]

    from snakeplusplus import SnakeRule
    class Slant(SnakeRule):
        result_template = 'sub-{subject}/{rule}({prep})'
    loop = Slant().foreach(subject=['01']).foreach(scenarios, partial=True)
    assert [m['prep'] for m in loop.members({})] == ['a', 'b']            # duplicates left out
    with pytest.raises(TypeError, match=r"Slant has no wildcard\(s\) fod; it has: subject, prep. For dicts that describe more"):
        Slant().foreach(scenarios)
    with pytest.raises(TypeError, match="partial=True is for a list of dicts"):
        Slant().foreach(prep=['a'], partial=True)


SWITCH_PARAM_SNAKEFILE = """
from pathlib import Path
import snakeplusplus
from snakeplusplus import SnakeRule, target, Field
snakeplusplus.configure(dict(logs='logs', results='results'), config.get('params', {}))

class Expensive(SnakeRule):
    class OutputModel:
        x: Path = Field('x.txt')
    def run(self, job, input, output, params, wildcards):
        output.x.write_text('alt')

class Fit(SnakeRule):
    class ParamModel:
        use_alt: bool = False
    class InputModel:
        extra: Path | None = None
    class OutputModel:
        out: Path = Field('out.txt')
    def run(self, job, input, output, params, wildcards):
        output.out.write_text(input.extra.read_text() if input.extra else 'plain')

expensive = Expensive()
fit = Fit()
fit.set_input(extra=lambda params: expensive.get_output('x') if params.use_alt else None)
everything = target(fit)
snakeplusplus.build(locals())
"""


def test_input_function_of_a_parameter(tmp_path):
    (tmp_path / 'Snakefile').write_text(SWITCH_PARAM_SNAKEFILE)
    def run(*args):
        return subprocess.run([sys.executable, '-m', 'snakemake', '-c1', *args], cwd=tmp_path,
                              capture_output=True, text=True)
    p = run()
    assert p.returncode == 0 and jobs_run(p) == ['everything', 'fit'], p.stdout + p.stderr
    assert (tmp_path / 'results/fit/out.txt').read_text() == 'plain'
    p = run('--config', 'params={"Fit": {"use_alt": true}}')
    assert sorted(jobs_run(p)) == ['everything', 'expensive', 'fit']
    assert (tmp_path / 'results/fit/out.txt').read_text() == 'alt'
    # the diagram shows the connection of this configuration: a plain arrow
    from snakeplusplus.diagram import load_pipeline, create_diagram
    cwd = os.getcwd()
    try:
        os.chdir(tmp_path)
        builder = load_pipeline(str(tmp_path / 'Snakefile'), config={'params': {'Fit': {'use_alt': True}}})
        create_diagram(builder, str(tmp_path / 'd.html'))
        builder = load_pipeline(str(tmp_path / 'Snakefile'))
        create_diagram(builder, str(tmp_path / 'd0.html'))
        # another pipeline loaded before in the same process leaves no rules behind
        (tmp_path / 'other.smk').write_text(SWITCH_PARAM_SNAKEFILE.replace('expensive', 'costly'))
        load_pipeline(str(tmp_path / 'other.smk'))
        assert 'costly' not in load_pipeline(str(tmp_path / 'Snakefile')).rules
    finally:
        os.chdir(cwd)
    page = (tmp_path / 'd.html').read_text()
    assert '-->|"x"|' in page and '-.->' not in page
    assert '-->|"x"|' not in (tmp_path / 'd0.html').read_text()   # not connected without use_alt
    # a dict of inputs from one function, and a function of the parameters and the wildcards
    for line in ["fit.set_input(lambda params: dict(extra=expensive.get_output('x')) if params.use_alt else {})",
                 "fit.set_input(extra=lambda params, wildcards: expensive.get_output('x') if params.use_alt else None)"]:
        (tmp_path / 'Snakefile').write_text(SWITCH_PARAM_SNAKEFILE.replace(
            "fit.set_input(extra=lambda params: expensive.get_output('x') if params.use_alt else None)", line))
        p = run('--forceall')
        assert p.returncode == 0 and (tmp_path / 'results/fit/out.txt').read_text() == 'plain', p.stdout + p.stderr
        p = run('--forceall', '--config', 'params={"Fit": {"use_alt": true}}')
        assert p.returncode == 0 and (tmp_path / 'results/fit/out.txt').read_text() == 'alt', p.stdout + p.stderr
