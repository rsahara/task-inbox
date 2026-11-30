"""Caller-owned execution entrypoint; tasks describe work, never their executor."""
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import subprocess

from . import completion, interfaces, layout, lifecycle, main_io, maintenance, runtime, signals, task_io
from .store import CONTROL, GitFailure, Snapshot, TaskError, atomic_json, digest, encode, git_support, identity

PROTOCOL = 'task-inbox-execution/v1'


def installed(store, program, label):
    path = Path(program or '')
    if (not path.is_absolute() or not path.is_file() or not os.access(path, os.X_OK)
            or path.resolve().is_relative_to(store.repo)):
        raise TaskError(label + ' must be an absolute path to a trusted installed executable outside the task repository')
    return str(path.resolve())


def selected_tasks(task_ids):
    if not task_ids or len(task_ids) != len(set(task_ids)):
        raise TaskError('Supply a nonempty ordered allowlist of unique task IDs')
    return [identity(t, 'task ID') for t in task_ids]


def inputs(store, snapshot, task_id, interface):
    messages = task_io.pending(store, task_id, authority=snapshot)['messages']
    reads = interface['signals']['reads']
    catalogs = {}

    def catalog(owner):
        if owner not in catalogs:
            catalogs[owner] = signals.catalog(snapshot, owner)
        return catalogs[owner]

    current = []
    if reads and signals.enabled(snapshot):
        for owner in layout.tasks(snapshot):
            if not any(s.get('task_id', owner) == owner for s in reads):
                continue
            for record in catalog(owner).values():
                if any(interfaces.matches(record['value'], selector) for selector in reads):
                    current.append(dict(record, commit=snapshot.commit))
    eligible, ignored = [], []
    for message in messages:
        accepted = message['kind'] in interface['inbox']
        if accepted and message['kind'] == signals.KIND and reads:
            notice = message.get('payload', {})
            owner, sid, revision = notice.get('task_id'), notice.get('signal_id'), notice.get('revision')
            if (not isinstance(owner, str) or not isinstance(sid, str) or type(revision) is not int
                    or revision < 1 or (notice.get('schema_version') != 2 and message['id'] != signals.message_id(owner, sid, revision))):
                raise TaskError('Invalid signal notification in declared inbox')
            if notice.get('schema_version') == 2:
                record_value = signals.read_notice(store, message, snapshot=snapshot)['signal']
            else:
                record = catalog(owner).get(sid)
                if not record or record['value']['revision'] < revision:
                    raise TaskError('Signal notification is ahead of the fixed authority snapshot; retry')
                record_value = record['value']
            accepted = any(interfaces.matches(record_value, selector) for selector in reads)
        (eligible if accepted else ignored).append(message['id'])
    return dict(message_ids=eligible, ignored_message_ids=ignored, signals=current)


def condition(store, program, snapshot, task, values):
    request = dict(protocol=PROTOCOL, task_id=task['id'], commit=snapshot.commit,
                   task=task, inputs=values)
    request['request_id'] = digest(request)
    try:
        response = git_support.run_process([program], cwd=store.repo, input=encode(request), timeout=60)
    except (OSError, subprocess.TimeoutExpired):
        raise TaskError('Condition adapter failed; no run was admitted') from None
    if response.returncode or len(response.stdout) > 1024 * 1024:
        raise TaskError('Condition adapter failed; no run was admitted')
    try:
        value = json.loads(response.stdout)
    except (ValueError, UnicodeError):
        raise TaskError('Invalid condition adapter response') from None
    if (not isinstance(value, dict) or value.get('protocol') != PROTOCOL
            or value.get('request_id') != request['request_id'] or type(value.get('ready')) is not bool
            or not isinstance(value.get('reason'), str) or not 0 < len(value['reason']) <= 256):
        raise TaskError('Condition adapter response must bind readiness to this request')
    return dict(ready=value['ready'], reason=value['reason'])


class InvalidExecutorResult(TaskError):
    """The stopped executor did not leave a usable terminal result."""


class StoppedExecutor(TaskError):
    """A bound executor stopped without a successful process exit."""


def matches_execution_claim(run, record):
    launch = (run.get('execution_claim') or {}).get('launch_id')
    return (launch and record.get('launch_id') == launch and record.get('run_id') == run['run_id']
            and type(record.get('generation')) is int and record['generation'] == run['generation'])


def check_exit(record):
    if record.get('phase') == 'exited' and type(record.get('exit_code')) is not int:
        raise InvalidExecutorResult('Invalid original executor exit code')
    if record.get('phase') != 'exited' or record['exit_code'] != 0:
        raise StoppedExecutor('Original executor failed or was interrupted')


def stopped_workspace(store, run):
    """Locate the original generic executor only after verifying its termination and ownership."""
    state = runtime.local_state(store, run['task_id'], run['run_id'])
    marker = state.with_suffix('.execution.json')
    if not marker.exists():
        return None
    try:
        record = json.loads(marker.read_text())
        if not isinstance(record, dict):
            raise InvalidExecutorResult('Invalid original executor state')
        if record.get('phase') not in ('exited', 'interrupted'):
            return None
        local = json.loads(state.read_text())
    except (FileNotFoundError, ValueError, RecursionError):
        raise InvalidExecutorResult('Cannot read the original executor state') from None
    if not isinstance(local, dict) or not isinstance(local.get('path'), str):
        raise InvalidExecutorResult('Invalid original executor state')
    workspace = Path(local['path'])
    if workspace.name != 'work' or workspace.parent.parent.parent != store.local / 'executions':
        return None
    if (run['status'] != 'running' or type(local.get('generation')) is not int
            or local['generation'] != run['generation'] or not matches_execution_claim(run, record)):
        return None
    check_exit(record)
    return local, workspace


def check_recovery_outputs(store, snapshot, run, local, prepared, outcome, *, require_merge):
    if prepared and not require_merge:
        return
    baseline = main_io.published_source(store, run, snapshot=snapshot)
    with main_io.preview_store(store) as preview:
        source = None
        if prepared:
            if prepared['previous_source'] != run['source_head']:
                raise TaskError('Another publication changed the stopped run')
            source = Snapshot(preview, prepared['source_head'])
            changes = {path: source.entries.get(path) for path in prepared['touched']}
            local = prepared['local_confirmation']
        else:
            prefix = '' if require_merge else runtime.data_prefix(run, run['task_id']) + 'signals/'
            changes = main_io.workspace_changes(preview, local, run, baseline, prefix=prefix,
                                                include_signals=outcome == 'succeeded')
            if outcome == 'succeeded':
                source = main_io.project_changes(preview, baseline, changes)
                signals.check_output_evidence(preview, run, local, source=source, touched=changes)
        if require_merge:
            merged = main_io.merge_outputs(preview, snapshot, baseline, changes)
            preview.commit(snapshot.commit, merged, 'Preview recovered task outputs',
                           base_entries=snapshot.entries)
            signals.finish_changes(preview, snapshot, source, run, outcome, merged, local)


def stopped_result(store, snapshot, task_id, run_id, *, require_merge=False):
    if not runtime.local_state(store, task_id, run_id).with_suffix('.execution.json').is_file():
        return None
    run = runtime.load_run(snapshot, task_id, run_id)[2]
    owned = stopped_workspace(store, run)
    if owned is None:
        return None
    local, workspace = owned
    try:
        value, prepared = executor_result(store, run, workspace.parent / 'result.json')
        completion.finish(dict(run), value['outcome'], value.get('completion'))
        request = runtime.publication_request(task_id, run_id, **finish_arguments(value))
        if prepared is None:
            git_entry = workspace / '.git'
            if not workspace.is_dir() or workspace.is_symlink() or not git_entry.exists():
                raise TaskError('Original executor workspace is missing')
            if git_entry.is_file():
                key, _, git_dir = git_entry.read_text().rstrip('\r\n').partition(': ')
                if key != 'gitdir' or not git_dir or not (workspace / git_dir).is_dir():
                    raise TaskError('Original executor workspace registration is missing or invalid')
        if main_io.enabled(snapshot):
            check_recovery_outputs(store, snapshot, run, local, prepared, value['outcome'], require_merge=require_merge)
            runtime.finish_inputs(snapshot, run, request, prepared['local_confirmation'] if prepared else local)
        elif value.get('input_results') is not None:
            raise TaskError('Bundled input results require main inbox storage')
    except (TaskError, KeyError, TypeError, ValueError, RecursionError) as error:
        raise InvalidExecutorResult(str(error)) from error
    return value


def stopped_decision(store, snapshot, task_id, task, active, runner):
    occupied = [slot['run_id'] for slot in active['slots'].values() if slot.get('run_id')]
    full = len(occupied) >= task['execution']['max_runners']
    independent = False
    if runner:
        own = [run_id for run_id in occupied if runtime.load_run(snapshot, task_id, run_id)[2]['runner_id'] == runner]
        if own:
            occupied = own
        else:
            independent = not full
    stopped = None
    for run_id in occupied:
        try:
            if stopped_result(store, snapshot, task_id, run_id, require_merge=independent):
                return dict(ready=True, reason='finish_pending', finish_run_id=run_id)
        except StoppedExecutor:
            stopped = dict(ready=False, reason='executor_failed_or_interrupted', needs_attention=True)
        except InvalidExecutorResult:
            stopped = dict(ready=False, reason='invalid_executor_result', needs_attention=True)
    return stopped if full or (runner and not independent) else None


def plan(store, task_ids, *, condition_adapter=None, force=False, snapshot=None, used=(), runner=None):
    task_ids = selected_tasks(task_ids)
    program = installed(store, condition_adapter, 'Condition adapter') if condition_adapter else None
    snapshot = snapshot or store.snapshot()
    decisions = []
    for task_id in task_ids:
        task, active = runtime.load_task(snapshot, task_id)
        interface = interfaces.declaration(task)
        stopped = stopped_decision(store, snapshot, task_id, task, active, runner)
        if stopped:
            # Recovery belongs to the original inputs. Other tasks can still
            # be planned when a stopped executor left unusable evidence.
            decisions.append(dict(task_id=task_id, message_ids=[], ignored_message_ids=[],
                                  signals=[], interface=interface, **stopped))
            continue
        if interface['readiness'] == 'inbox' and task['execution']['max_runners'] != 1:
            raise TaskError('Inbox execution requires max_runners=1')
        values = inputs(store, snapshot, task_id, interface)
        ready, reason = False, 'manual_only'
        if task['status'] != 'open' or task.get('archived_at'):
            reason = 'paused'
        elif sum(bool(s.get('run_id')) for s in active['slots'].values()) >= task['execution']['max_runners']:
            reason = 'busy'
        elif force and task_id == task_ids[0] and task_id not in used:
            ready, reason = True, 'explicit_request'
        elif interface['readiness'] == 'inbox':
            ready = bool(values['message_ids'])
            reason = 'inputs_ready' if ready else 'inbox_empty'
        elif task_id in used:
            reason = 'already_executed'
        elif interface['readiness'] == 'condition':
            if program:
                result = condition(store, program, snapshot, task, values)
                ready, reason = result['ready'], result['reason']
            else:
                reason = 'condition_adapter_required'
        # Plans expose fixed references. The trusted condition adapter also sees
        # logical values; workers must read and verify data before side effects.
        refs = [dict(task_id=r['value']['task_id'], id=r['value']['id'],
                     revision=r['value']['revision'], type=r['value']['type'], status=r['value']['status'],
                     path=r['path'], sha256=r['sha256'], commit=r['commit']) for r in values['signals']]
        decisions.append(dict(task_id=task_id, ready=ready, reason=reason,
                              message_ids=values['message_ids'], ignored_message_ids=values['ignored_message_ids'],
                              signals=refs, interface=interface))
    return dict(protocol=PROTOCOL, commit=snapshot.commit, decisions=decisions)


def operation(execution_id, phase, index=None):
    return 'execute-' + digest([execution_id, phase, index])[:48]


def raise_for_stopped(decision):
    if not decision.get('needs_attention'):
        return
    if decision['reason'] == 'executor_failed_or_interrupted':
        raise StoppedExecutor('Original executor failed or was interrupted')
    if decision['reason'] == 'invalid_executor_result':
        raise InvalidExecutorResult('Stopped executor result is missing or invalid; the run and its inputs are retained')


def finish_selection(snapshot, task_id, run_id):
    run = runtime.load_run(snapshot, task_id, run_id)[2]
    return dict(task_id=task_id, run_id=run_id, finish_only=True, definition_commit=run['definition_commit'])


def select(store, execution_id, index, task_ids, *, condition_adapter, force, used, runner):
    request = dict(kind='execution-select', execution_id=execution_id, index=index)
    selection_id = operation(execution_id, 'select', index)
    snapshot = store.snapshot()
    task_id = task_ids[0]
    recovery = None
    # A saved selection already synchronized its inputs. Replaying it must
    # neither admit new notifications nor reclaim a replacement worker.
    if (not (store.local / 'operations' / (selection_id + '.json')).exists()
            and not snapshot.metadata(CONTROL + '/operations/' + selection_id + '.json')):
        task, active = runtime.load_task(snapshot, task_id)
        stopped = stopped_decision(store, snapshot, task_id, task, active, runner)
        if stopped and stopped.get('finish_run_id'):
            recovery = finish_selection(snapshot, task_id, stopped['finish_run_id'])
        elif not stopped:
            signals.sync(store, participant=task_id, snapshot=snapshot)
        if runtime.has_reapable_slots(snapshot, task_id):
            lifecycle.reap(store, task_id, apply=True, observer_profile='stateless')

    def apply(snapshot):
        if recovery:
            return {}, recovery
        decision = plan(store, task_ids, condition_adapter=condition_adapter,
                        force=force, snapshot=snapshot, used=used, runner=runner)
        target = next((d for d in decision['decisions'] if d['ready']), None)
        if not target:
            raise_for_stopped(decision['decisions'][0])
        if target and 'finish_run_id' in target:
            return {}, finish_selection(snapshot, target['task_id'], target['finish_run_id'])
        run_id = store.new_id(snapshot.commit, 'execute-', operation_prefix=None) if target else None
        return {}, dict(plan=decision, task_id=target['task_id'] if target else None, run_id=run_id)

    return store.transact(selection_id, request, apply, retain_result=lambda result: result.get('finish_only'))


def finish_arguments(value):
    return dict(outcome=value['outcome'], summary=value['summary'],
                completion_record=value.get('completion'), input_results=value.get('input_results'), pending_inputs_only=True)


def executor_result(store, run, path):
    """A prepared finish owns the original request and source, even after local result cleanup."""
    task_id, run_id = run['task_id'], run['run_id']
    saved = runtime.read_preparation(store.local / 'publications' / ('finish-' + run_id + '.json'))
    if saved is None:
        return worker_result(path, run), None
    value = saved['request']
    expected = runtime.publication_request(task_id, run_id, **finish_arguments(value))
    if saved['generation'] != run['generation'] or digest(expected) != saved['request_hash']:
        raise InvalidExecutorResult('Prepared finish does not belong to this executor generation')
    return value, saved


def worker_result(path, run):
    try:
        if not path.is_file() or path.is_symlink() or path.stat().st_size > 262144:
            raise InvalidExecutorResult('Executor must write a bounded result file before returning success')
        value = json.loads(path.read_text())
        encode(value)  # Result data must fit the runtime's UTF-8 representation.
    except (FileNotFoundError, ValueError, RecursionError):
        raise InvalidExecutorResult('Executor must supply a readable JSON result for the original run') from None
    if (not isinstance(value, dict) or value.get('protocol') != PROTOCOL
            or type(value.get('generation')) is not int
            or any(value.get(k) != run[k] for k in ('task_id', 'run_id', 'generation'))
            or value.get('outcome') not in ('succeeded', 'failed', 'cancelled')
            or not isinstance(value.get('summary'), str)):
        raise InvalidExecutorResult('Executor result must bind a terminal outcome to this run generation')
    return value


def local_executor_result(store, run, plan, directory, program):
    task_id, run_id = run['task_id'], run['run_id']
    runtime.check(store, task_id, run_id)
    context_path, result_path = directory / 'context.json', directory / 'result.json'
    marker = runtime.local_state(store, task_id, run_id).with_suffix('.execution.json')
    try:
        record = json.loads(marker.read_text())
        if not isinstance(record, dict):
            raise InvalidExecutorResult('Invalid original executor state')
    except FileNotFoundError:
        record = None
    except (ValueError, RecursionError):
        raise InvalidExecutorResult('Invalid original executor state') from None
    if run.get('execution_claim') and not (
            record and record.get('phase') in ('claiming', 'exited', 'interrupted')
            and matches_execution_claim(run, record)):
        return None
    if record is None:
        workspace = directory / 'work'
        runtime.prepare(store, task_id, run_id, workspace)
        context = dict(protocol=PROTOCOL, repository=str(store.repo), remote=store.remote,
                       branch=store.ref.removeprefix('refs/heads/'), workspace=str(workspace),
                       transport_adapter=getattr(store.transport, 'program', None),
                       result_path=str(result_path), run=run,
                       task_path=runtime.root(task_id, run), input_plan=plan)
        atomic_json(context_path, context)
    if record is None or record.get('phase') == 'claiming':
        record = lifecycle.execute(store, task_id, run_id, [program, str(context_path)])
    check_exit(record)
    return executor_result(store, run, result_path)[0]


def finish_executor(store, run, choice, directory, program, authority):
    """Use the original result, or an outcome already committed by a concurrent finisher."""
    task_id, run_id = run['task_id'], run['run_id']
    try:
        if choice.get('finish_only'):
            value = stopped_result(store, authority, task_id, run_id)
        else:
            value = local_executor_result(store, run, choice['plan'], directory, program)
        if value is not None:
            saved = runtime.publish(store, 'finish-' + run_id, task_id, run_id, **finish_arguments(value))
            return saved['status'], saved
    except (TaskError, GitFailure, OSError):
        status = runtime.load_run(store.snapshot(), task_id, run_id)[2]['status']
        if status == 'running':
            raise
        return status, None
    status = runtime.load_run(store.snapshot(), task_id, run_id)[2]['status']
    return ('unknown' if status == 'running' else status), None


def execute(store, execution_id, task_ids, runner, executor, *, condition_adapter=None,
            force=False, completion_contracts=None):
    identity(execution_id, 'execution ID')
    task_ids = selected_tasks(task_ids)
    identity(runner, 'runner ID')
    program = installed(store, executor, 'Executor')
    checker = installed(store, condition_adapter, 'Condition adapter') if condition_adapter else None
    if len(task_ids) != 1:
        raise TaskError('Execute admits exactly one task per invocation')
    limit = 1
    contracts = completion_contracts if completion_contracts is not None else {}
    if not isinstance(contracts, dict) or not set(contracts) <= set(task_ids):
        raise TaskError('Completion contracts must map allowed task IDs to contracts')
    contracts = {task_id: completion.contract(value) for task_id, value in contracts.items()}
    request = dict(kind='execution-begin', tasks=task_ids, runner=runner,  force=force, completion_contracts=contracts,
                   executor_sha256=hashlib.sha256(Path(program).read_bytes()).hexdigest(),
                   condition_sha256=hashlib.sha256(Path(checker).read_bytes()).hexdigest() if checker else None)
    # The shared operation receipt is the caller intent. No separate application
    # lock, mutable routing queue or host-specific launch state is needed.
    if execution_id in store.issued_ids:
        for phase, index in (('begin', None), ('select', 0)):
            store.bind_new_operation(operation(execution_id, phase, index), store.issued_ids[execution_id])
    store.transact(operation(execution_id, 'begin'), request, lambda snapshot: ({}, {'execution_id': execution_id}))
    steps, used = [], []
    saved = None
    reason, attention = 'limit_reached', False
    delivery = dict(delivered=0, blocked=[], needs_attention=False)
    with store.lock(store.local / ('execute-' + digest(execution_id) + '.lock')), ExitStack() as lifetime:
        for index in range(limit):
            try:
                choice = select(store, execution_id, index, task_ids, condition_adapter=checker,
                                force=force and index == 0, used=used, runner=runner)
            except StoppedExecutor:
                reason, attention = 'executor_failed_or_interrupted', True
                break
            task_id, run_id = choice['task_id'], choice['run_id']
            if task_id is None:
                reason = 'no_ready_task'
                break
            if not choice.get('finish_only'):
                issued_at = choice['plan']['commit']
                start_id = 'start-' + run_id
                store.remember_allocation(run_id, issued_at, operation_prefix='start-')
                lifetime.callback(store.issued_ids.pop, run_id, None)
                store.bind_new_operation('finish-' + run_id, issued_at)

                def recheck(snapshot):
                    decision = plan(store, [task_id], condition_adapter=checker,
                                    force=force and index == 0 and task_id == task_ids[0],
                                    used=used, snapshot=snapshot, runner=runner)['decisions'][0]
                    raise_for_stopped(decision)
                    if not decision['ready']:
                        raise TaskError('Execution admission changed: ' + decision['reason'])
                    if decision.get('finish_run_id'):
                        return finish_selection(snapshot, task_id, decision['finish_run_id'])

                try:
                    admitted = runtime.start(store, start_id, task_id, runner, run_id=run_id,
                                             admission_check=recheck, admission_key=operation(execution_id, 'select', index),
                                             completion_contract=contracts.get(task_id))
                except StoppedExecutor:
                    reason, attention = 'executor_failed_or_interrupted', True
                    break
                except TaskError as error:
                    if str(error).startswith('Execution admission changed: '):
                        reason = str(error).split(': ', 1)[1]
                        break
                    if str(error) != 'Task runner limit reached':
                        raise
                    reason = 'busy'
                    break
                if admitted.get('finish_only'):
                    choice = admitted
                    run_id = choice['run_id']
                else:
                    # start releases its issuance bound. The selected run may already be retired.
                    store.issued_ids[run_id] = issued_at
            if choice.get('finish_only'):
                store.remember_allocation(run_id, choice['definition_commit'], operation_prefix='finish-')
                lifetime.callback(store.issued_ids.pop, run_id, None)
            authority = store.snapshot()
            current = runtime.load_run(authority, task_id, run_id)[2]
            if not choice.get('finish_only') and (current['generation'], current['runner_id']) != (
                    admitted['generation'], admitted['runner_id']):
                raise TaskError('Run ownership differs from the saved execution admission')
            if current['status'] != 'running':
                if current['status'] in ('succeeded', 'failed', 'cancelled'):
                    maintenance.maintain(store, task_id, run_id)
                steps.append(dict(task_id=task_id, run_id=run_id, outcome=current['status']))
                used.append(task_id)
                if current['status'] != 'succeeded':
                    reason, attention = 'task_not_succeeded', True
                    break
                continue
            directory = store.local / 'executions' / digest(execution_id) / str(index)
            try:
                outcome, saved = finish_executor(store, current, choice, directory, program, authority)
            except StoppedExecutor:
                reason, attention = 'executor_failed_or_interrupted', True
                steps.append(dict(task_id=task_id, run_id=run_id, outcome='unknown'))
                break
            if saved:
                delivery = saved['notifications']
            steps.append(dict(task_id=task_id, run_id=run_id, outcome=outcome))
            if outcome == 'unknown':
                reason, attention = 'execution_outcome_unknown', True
                break
            used.append(task_id)
            if outcome != 'succeeded':
                reason, attention = 'task_not_succeeded', True
                break
        # This scan schedules later work. The next invocation owns any retry.
        try:
            snapshot = store.snapshot()
            try:
                delivery = signals.sync(store, participant=task_ids[0], snapshot=snapshot)
                if delivery.get('snapshot_commit'):
                    snapshot = Snapshot(store, delivery['snapshot_commit'])
            finally:
                if saved and snapshot.commit != saved['authority_commit']:
                    # A later snapshot for scheduling may already contain a different terminal outcome.
                    observed = runtime.run_record(snapshot, task_id, run_id)
                    if observed and observed['status'] not in ('running', saved['status']):
                        steps[-1]['outcome'] = observed['status']
                        reason, attention = 'finish_superseded', True
            remaining = plan(store, task_ids, condition_adapter=checker, used=used, snapshot=snapshot, runner=runner)
        except (GitFailure, TaskError, OSError):
            if not steps or steps[-1]['outcome'] == 'unknown':
                raise
            remaining = dict(protocol=PROTOCOL, commit=None, decisions=[], pending=True)
        return dict(protocol=PROTOCOL, execution_id=execution_id, steps=steps, reason=reason,
                    needs_attention=attention or delivery['needs_attention'], notifications=delivery,
                    next=remaining, pending_tasks=[d['task_id'] for d in remaining['decisions'] if d['ready']])
