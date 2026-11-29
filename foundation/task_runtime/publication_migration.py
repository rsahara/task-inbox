"""One-time cutover of checkout-local publication preparations after draining old writers."""
import json

from . import completion, execution, main_io, runtime, signals
from .store import CONTROL, GitFailure, Snapshot, TaskError, atomic_json, digest, identity, local_lock


def replacement(store, snapshot, operation, saved):
    """Convert an unfinished preparation, or retire one already settled on the authority."""
    receipt = snapshot.metadata(CONTROL + '/operations/' + operation + '.json')
    if receipt:
        if receipt['request_hash'] != saved['request_hash']:
            raise TaskError('The authority receipt belongs to a different request')
        return None
    prefix = 'refs/heads/' + store.ref_prefix + '/'
    ref = saved['work_ref']
    scope = ref.removeprefix(prefix).split('/')
    if not ref.startswith(prefix) or len(scope) != 3 or scope[2] != 'work':
        raise TaskError('Cannot identify the original run')
    task_id, run_id = identity(scope[0]), identity(scope[1])
    run = runtime.run_record(snapshot, task_id, run_id)
    if not run or run['work_ref'] != ref or run['generation'] != saved['generation']:
        raise TaskError('Cannot verify the original run generation')
    if run['status'] in ('succeeded', 'failed', 'cancelled', 'lost'):
        return None
    if operation != 'finish-' + run_id or runtime.has_publication_candidate(store, operation):
        raise TaskError('Settle the original operation with its writer before cutting over')
    owned = execution.stopped_workspace(store, run)
    if owned is None:
        raise TaskError('Original executor termination is unconfirmed')
    _, workspace = owned
    value = execution.worker_result(workspace.parent / 'result.json', run)
    request = runtime.publication_request(task_id, run_id, **execution.finish_arguments(value))
    original = dict(request)
    del original['pending_inputs_only']
    if digest(original) != saved['request_hash']:
        raise TaskError('Original finish request cannot be verified')
    completion.finish(dict(run), value['outcome'], value.get('completion'))
    if main_io.enabled(snapshot):
        local = saved.get('local_confirmation', {})
        runtime.finish_inputs(snapshot, run, request, local)
        if value['outcome'] == 'succeeded':
            signals.check_output_evidence(store, run, local, source=Snapshot(store, saved['source_head']),
                                          touched=saved['touched'])
    elif value.get('input_results') is not None:
        raise TaskError('Bundled input results require main inbox storage')
    return dict(saved, request=request, request_hash=digest(request))


def migrate(store, *, drained=False):
    if not drained:
        raise TaskError('Confirm old writers are drained before migrating publication preparations')
    converted, archived, blocked = 0, 0, []
    with local_lock(store.local / '.locks.lock', timeout=0):
        snapshot = None
        backup = store.local / 'publications-before-cutover'
        for path in sorted((store.local / 'publications').glob('*.json')):
            operation = identity(path.stem)
            try:
                saved = json.loads(path.read_text())
                if not isinstance(saved, dict):
                    raise TaskError('Invalid saved preparation')
                if 'request' in saved:
                    continue
                if snapshot is None:
                    snapshot = store.snapshot()
                new = replacement(store, snapshot, operation, saved)
            except TaskError as error:
                blocked.append(dict(operation_id=operation, reason=str(error)))
                continue
            except (GitFailure, OSError, ValueError, KeyError, TypeError):
                blocked.append(dict(operation_id=operation, reason='Cannot verify the saved preparation'))
                continue
            original = backup / path.name
            if original.exists() and digest(json.loads(original.read_text())) != digest(saved):
                raise TaskError('An earlier cutover backup differs; preserve both preparations')
            atomic_json(original, saved)
            if new is None:
                path.unlink()
                archived += 1
            else:
                atomic_json(path, new)
                converted += 1
    return dict(converted=converted, archived=archived, blocked=blocked, needs_attention=bool(blocked))
