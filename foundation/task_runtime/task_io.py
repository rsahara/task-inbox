"""Durable task inboxes and run streams; execution authority stays on main."""
import copy
import json
import re
import uuid

from . import runtime
from .store import CONTROL, Snapshot, Store, TaskError, digest, encode, identity, refs_overlap, reservation_id

MAX_BYTES = 262144


class MessageConflict(TaskError):
    """An immutable inbox identity already belongs to different content."""


def prefix(config):
    value = config.get('io_ref_prefix', 'task-io')
    reserved = (config['authority_ref'], 'refs/heads/' + config['ref_prefix'])
    if 'io_ref_prefix' not in config:
        suffix = 1
        while any(refs_overlap('refs/heads/' + value, ref) for ref in reserved):
            suffix += 1
            value = 'task-io-' + str(suffix)
    git_format = isinstance(value, str) and re.fullmatch(r'[a-z0-9][a-z0-9_-]*(?:/[a-z0-9][a-z0-9_-]*)*', value)
    if not git_format:
        raise TaskError('Invalid task I/O namespace')
    git_ref = 'refs/heads/' + value
    # Ref validation is also performed by Store on each concrete branch.
    if any(refs_overlap(git_ref, ref) for ref in reserved):
        raise TaskError('Task I/O namespace overlaps runtime authority or work refs')
    return value


class IOStore(Store):
    """Reuse Store's CAS, receipts and ambiguous-push reconciliation with a data manifest."""
    def __init__(self, authority, task_id, run=None, *, config=None):
        self.authority, self.run = authority, run
        if config is None:
            config = authority.snapshot().json(CONTROL + '/config.json')
        task_id = identity(task_id, 'task ID')
        branch = prefix(config) + '/' + task_id + ('/runs/' + identity(run['run_id']) if run else '/inbox')
        if run and (run.get('io_ref') != 'refs/heads/' + branch or run.get('heartbeat_ref') != run['io_ref']):
            raise TaskError('Run I/O ref differs from its pinned namespace')
        super().__init__(authority.repo, authority.remote, branch,
                         transport_adapter=getattr(authority.transport, 'program', None))
        self.manifest = dict(schema_version=1, kind='task-io', repository_id=config['repository_id'],
                             authority_ref=authority.ref, task_id=task_id, ref=self.ref,
                             stream='run' if run else 'inbox')
        self.archive_ref = 'refs/tags/task-io/' + task_id + '/' + run['run_id'] if run else None
        if run:
            self.manifest.update(run_id=run['run_id'], generation=run['generation'])

    def validate_config(self, config):
        if config != self.manifest:
            raise TaskError('Task I/O branch belongs to another repository, task or run')

    def ensure(self):
        def apply(snapshot):
            existing = snapshot.json(CONTROL + '/config.json')
            if existing:
                self.validate_config(existing)
                return {}, self.manifest
            if snapshot.commit:
                raise TaskError('Ref already exists without a task I/O manifest')
            changes = {CONTROL + '/config.json': encode(self.manifest)}
            if self.manifest['stream'] == 'run':
                # A ref visible to observe() must already carry its identity,
                # even if emit/result happens before the first heartbeat.
                changes['state.json'] = encode(runtime.heartbeat_state(self.run, initial=True))
            return changes, self.manifest
        self.transact('io-initialize', {'kind': 'io-initialize', 'manifest': self.manifest}, apply, initialize=True)

    def run_view(self, authority, stream):
        """Project authority events together with the independent heartbeat."""
        prefix = runtime.run_path(self.run['task_id'], self.run['run_id'], self.run) + '/io/'
        records = {p[len(prefix):]: e for p, e in authority.entries.items() if p.startswith(prefix)}
        if not records:
            return stream
        snapshot = copy.copy(authority)
        snapshot.entries = dict(stream.entries)
        for name, entry in records.items():
            if name in snapshot.entries and snapshot.entries[name] != entry:
                raise TaskError('Authority and run stream I/O records conflict')
            snapshot.entries[name] = entry
        if CONTROL + '/config.json' not in snapshot.entries:
            snapshot.entries[CONTROL + '/config.json'] = self.authority.blob(encode(self.manifest))
        return snapshot

    def transact(self, operation_id, request, apply, **kwargs):
        from . import main_io
        if (not self.run or request.get('kind') in ('io-initialize', 'io-heartbeat') or
                not main_io.enabled(self.authority.snapshot())):
            return super().transact(operation_id, request, apply, **kwargs)
        # Existing run-I/O adapters must make their decisions against the same
        # authority CAS as emit, rather than an isolated, stale stream tree.
        identity(operation_id, 'operation ID')
        task_id, run_id = self.run['task_id'], self.run['run_id']
        key = digest(dict(kind='run-io', task_id=task_id, run_id=run_id, operation_id=operation_id))
        wrapped = dict(kind='run-io', task_id=task_id, run_id=run_id, operation_id=operation_id, request=request)
        def accept(authority):
            current = runtime.load_run(authority, task_id, run_id, live=True)[2]
            if current['generation'] != self.run['generation']:
                raise TaskError('Run I/O generation changed')
            stream = Snapshot(self, self.fetch(missing=True))
            if stream.commit:
                self.validate_config(stream.json(CONTROL + '/config.json'))
            changes, result = apply(self.run_view(authority, stream))
            prefix = runtime.run_path(task_id, run_id, current) + '/io/'
            if any(not p.startswith(('events/', 'results/')) or not p.endswith('.json') for p in changes):
                raise TaskError('Business run I/O transactions may only save events and results')
            return {prefix + path: value for path, value in changes.items()}, result
        result = self.authority.transact(key, wrapped, accept)
        return dict(result, operation_id=operation_id)

    def optional(self):
        if self.run:
            authority = self.authority.snapshot()
            authority, record_path = runtime.run_metadata_snapshot(
                authority, self.run['task_id'], self.run['run_id'], 'cleanup.json')
            path = record_path.rsplit('/', 1)[0]
            cleanup = authority.json(record_path, {})
            saved = cleanup.get('io_manifest')
            if saved is not None:
                if not isinstance(saved, dict) or (cleanup.get('heartbeat_head') and not saved):
                    raise TaskError('Saved run I/O records lack the stream manifest')
                snapshot = copy.copy(authority)
                prefix = path + '/io/'
                snapshot.entries = {p[len(prefix):]: e for p, e in authority.entries.items() if p.startswith(prefix)}
                if snapshot.entries != {p: tuple(e) for p, e in saved.items()}:
                    raise TaskError('Saved run I/O records differ from the finish manifest')
                if saved:
                    self.validate_config(snapshot.json(CONTROL + '/config.json'))
                return snapshot
        commit = self.fetch(missing=True)
        if commit is None and self.archive_ref:
            commit = self.fetch(self.archive_ref, missing=True)
        snapshot = Snapshot(self, commit)
        if snapshot.commit:
            self.validate_config(snapshot.json(CONTROL + '/config.json'))
        if self.run:
            from . import main_io
            if main_io.enabled(authority):
                return self.run_view(authority, snapshot)
        return snapshot


def finish_manifest(store, run, head):
    """Keep final business records as blobs on main, without stream ancestry/logs."""
    if head is None:
        return {}
    stream = IOStore(store, run['task_id'], run)
    snapshot = Snapshot(store, head)
    stream.validate_config(snapshot.json(CONTROL + '/config.json'))
    entries = {p: e for p, e in snapshot.entries.items()
               if p in (CONTROL + '/config.json', 'state.json') or
               ((p.startswith('events/') or p.startswith('results/')) and p.endswith('.json'))}
    if any(mode not in ('100644', '100755') or kind != 'blob'
           for mode, kind, _ in entries.values()):
        raise TaskError('Metadata must be a regular file')
    return entries


def bounded(value):
    if not isinstance(value, dict) or len(encode(value)) > MAX_BYTES:
        raise TaskError('Task I/O payload must be an object of at most 256 KiB')
    return copy.deepcopy(value)


def envelope(message_id, kind, payload):
    return dict(schema_version=1, id=identity(message_id, 'message ID'),
                kind=identity(kind, 'message kind'), payload=bounded(payload))


def send(store, operation_id, task_id, message_id, kind, payload, *, authority=None):
    authority = authority or store.snapshot()
    runtime.load_task(authority, task_id)  # A paused task can still receive requests.
    message = envelope(message_id, kind, payload)
    from . import main_io
    if main_io.enabled(authority):
        result = store.transact(operation_id, dict(kind='io-send', task_id=task_id, message=message),
            lambda snapshot: (main_io.append(snapshot, task_id, message), message), accept_push=True, include_commit=True)
        commit = result.pop('authority_commit')
        return dict(result, message_id=message_id, task_id=task_id, ref=store.ref,
                    commit=commit, message_sha256=digest(message), accepted=True,
                    delivery_status='pending')
    stream = IOStore(store, task_id)
    stream.ensure()
    path = 'messages/' + message_id + '.json'
    def apply(snapshot):
        prior = snapshot.json(path)
        if prior is not None and encode(prior) != encode(message):
            raise MessageConflict('Message ID already used with different content')
        return ({path: encode(message)} if not prior else {}), message
    result = stream.transact(operation_id, dict(kind='io-send', message=message), apply, accept_push=True, include_commit=True)
    return dict(message_id=message_id, task_id=task_id, ref=stream.ref, commit=result['authority_commit'],
                message_sha256=digest(message), accepted=True, delivery_status='pending')


def message(store, task_id, message_id, *, authority=None):
    identity(message_id, 'message ID')
    from . import main_io
    authority = authority or store.snapshot()
    if main_io.enabled(authority):
        value = authority.json(main_io.inbox(authority, task_id) + identity(message_id) + '.json')
        if value is None:
            raise TaskError('Task I/O message not found')
        return value, dict(ref=store.ref, commit=authority.commit, message_sha256=digest(value))
    stream = IOStore(store, task_id)
    snapshot = stream.optional()
    value = snapshot.json('messages/' + message_id + '.json')
    if not value or value.get('id') != message_id:
        raise TaskError('Task I/O message not found')
    return value, dict(ref=stream.ref, commit=snapshot.commit, message_sha256=digest(value))


def receipt_path(task_id, message_id, snapshot=None):
    return runtime.root(task_id, snapshot) + '/io/receipts/' + identity(message_id) + '.json'


def inbox_messages(snapshot, prefix_path):
    for path in sorted(snapshot.entries):
        if path.startswith(prefix_path) and path.endswith('.json'):
            value = snapshot.json(path)
            if path != prefix_path + identity(value.get('id'), 'message ID') + '.json':
                raise TaskError('Malformed task I/O message path')
            yield value


def pending(store, task_id, *, authority=None):
    from . import main_io, signals
    authority = authority or store.snapshot()
    if main_io.enabled(authority):
        snapshot, ref = authority, store.ref
        prefix_path = main_io.inbox(authority, task_id)
        cutoffs = signals.pending_cutoffs(authority, task_id)
    else:
        runtime.load_task(authority, task_id)
        stream = IOStore(store, task_id)
        snapshot, ref = stream.optional(), stream.ref
        prefix_path, cutoffs = 'messages/', {}
    receipts = runtime.root(task_id, authority) + '/io/receipts/'
    rows = [m for m in inbox_messages(snapshot, prefix_path)
            if not authority.json(receipts + m['id'] + '.json') and not signals.is_superseded(m, cutoffs)]
    return dict(task_id=task_id, ref=ref, commit=snapshot.commit, messages=rows)


def _result(store, operation_id, task_id, run_id, message_id, value, *, before_save=None):
    run = runtime.check(store, task_id, run_id)
    original, source = message(store, task_id, message_id)
    value = bounded(value)
    if value.get('status') not in ('succeeded', 'failed', 'superseded'):
        raise TaskError('Only a reconciled terminal result can be acknowledged')
    record = dict(schema_version=1, message_id=message_id, message_sha256=source['message_sha256'],
                  task_id=task_id, run_id=run_id, generation=run['generation'], result=value)
    stream = IOStore(store, task_id, run)
    stream.ensure()
    path = 'results/' + message_id + '.json'
    def apply(snapshot):
        authority = store.snapshot()
        runtime.check(store, task_id, run_id, snapshot=authority)
        prior = snapshot.json(path)
        if prior and prior != record:
            raise TaskError('A run result is immutable; reconcile its original operation')
        if before_save:
            accepted = authority.json(receipt_path(task_id, message_id, authority))
            if accepted and (accepted['message_sha256'] != record['message_sha256'] or accepted['result'] != value):
                raise TaskError('Message already completed with a different result')
            before_save(authority)
        return ({path: encode(record)} if not prior else {}), record
    stream.transact(operation_id, dict(kind='io-result', record=record), apply)
    runtime.check(store, task_id, run_id)
    saved = stream.snapshot()
    return dict(ref=stream.ref, commit=saved.commit, path=path, result_sha256=digest(record))


def emit(store, operation_id, task_id, run_id, event_id, kind, payload, *, authority=None):
    """Immutable run events include external-operation intents and their reconciled outcomes."""
    authority = authority or store.snapshot()
    run = runtime.check(store, task_id, run_id, snapshot=authority)
    event = dict(schema_version=1, id=identity(event_id), kind=identity(kind), payload=bounded(payload),
                 task_id=task_id, run_id=run_id, generation=run['generation'])
    from . import main_io
    if main_io.enabled(authority):
        path = runtime.run_path(task_id, run_id, run) + '/io/events/' + event_id + '.json'
        def accept(snapshot):
            runtime.load_run(snapshot, task_id, run_id, live=True)
            previous = snapshot.json(path)
            if previous is not None and previous != event:
                raise TaskError('Run event ID already used with different content')
            return ({path: encode(event)} if previous is None else {}), event
        return store.transact(operation_id, dict(kind='run-io-emit', task_id=task_id, run_id=run_id,
                                                generation=run['generation'], event=event), accept)
    stream = IOStore(store, task_id, run)
    stream.ensure()
    path = 'events/' + event_id + '.json'
    def apply(snapshot):
        runtime.check(store, task_id, run_id)
        prior = snapshot.json(path)
        if prior and prior != event:
            raise TaskError('Run event ID already used with different content')
        return ({path: encode(event)} if not prior else {}), event
    value = stream.transact(operation_id, dict(kind='io-emit', event=event), apply)
    runtime.check(store, task_id, run_id)
    return value


def _receipt(store, task_id, run_id, message_id, run):
    original, source = message(store, task_id, message_id)
    stream = IOStore(store, task_id, run)
    saved = stream.snapshot()
    path = 'results/' + identity(message_id) + '.json'
    record = saved.json(path)
    if (not record or record['message_sha256'] != source['message_sha256'] or
            record['run_id'] != run_id or record['generation'] != run['generation'] or
            record['result'].get('status') not in ('succeeded', 'failed', 'superseded')):
        raise TaskError('Acknowledge requires this run\'s saved result for the exact message')
    return dict(schema_version=1, message_id=message_id, message_sha256=source['message_sha256'],
                   task_id=task_id, run_id=run_id, generation=run['generation'],
                   result=record['result'], result_ref=stream.ref, result_commit=saved.commit,
                   result_path=path, result_sha256=digest(record))


def _main_receipt(snapshot, task_id, run_id, message_id, value):
    from . import main_io
    run = runtime.load_run(snapshot, task_id, run_id, live=True)[2]
    changes = main_io.complete_changes(snapshot, task_id, run, {message_id: value})
    path = receipt_path(task_id, message_id, snapshot)
    return changes, json.loads(changes[path]) if path in changes else snapshot.json(path)


def forward(store, operation_id, task_id, run_id, message_id, destination_task,
            destination_message_id, kind, payload, *, authority=None):
    """Deliver an immutable message and complete the input that requested it."""
    from . import main_io
    identity(operation_id, 'operation ID')
    if (task_id, message_id) == (destination_task, destination_message_id):
        raise TaskError('Forwarding requires a different destination message')
    outgoing = envelope(destination_message_id, kind, payload)
    result = dict(status='succeeded', destination_task=destination_task, message_id=destination_message_id)
    request = dict(kind='run-io-forward', task_id=task_id, run_id=run_id, message_id=message_id,
                   destination_task=destination_task, message=outgoing)
    authority = authority or store.snapshot()
    if main_io.enabled(authority):
        def accept(snapshot):
            changes, receipt = _main_receipt(snapshot, task_id, run_id, message_id, result)
            delivery = main_io.append(snapshot, destination_task, outgoing)
            if delivery and not changes:
                raise TaskError('Cannot forward an already completed input to a missing destination')
            changes.update(delivery)
            return changes, receipt
        return store.transact(operation_id, request, accept, accept_push=True)

    # Automatic recovery can revoke a still-running sender. The independent
    # legacy destination ref cannot check the source's authority generation.
    run = runtime.load_run(authority, task_id, run_id)[2]
    if run['execution']['recovery_mode'] != 'manual':
        raise TaskError('Forwarding with automatic ownership recovery requires schema 11 main inbox storage')

    def deliver(snapshot):
        # Legacy destination inboxes are separate append-only refs. Check the
        # exact envelope only when the source receipt is about to be committed.
        send_id = digest(dict(kind='io-forward-send', operation_id=operation_id))
        if not snapshot.json(receipt_path(task_id, message_id, snapshot)):
            send(store, send_id, destination_task, destination_message_id, kind, payload, authority=snapshot)
        saved, _ = message(store, destination_task, destination_message_id, authority=snapshot)
        if encode(saved) != encode(outgoing):
            raise MessageConflict('Forwarded message differs from the requested envelope')

    return _complete(store, operation_id, task_id, run_id, message_id, result, request=request, before_result=deliver)


def complete(store, operation_id, task_id, run_id, message_id, value, *, authority=None):
    """Save a candidate and accept it with one caller-owned retry identity."""
    identity(operation_id, 'operation ID')
    from . import main_io
    if main_io.enabled(authority or store.snapshot()):
        request = dict(kind='run-io-complete', task_id=task_id, run_id=run_id,
                       message_id=message_id, result=value)
        def accept(snapshot):
            return _main_receipt(snapshot, task_id, run_id, message_id, value)
        return store.transact(operation_id, request, accept)
    return _complete(store, operation_id, task_id, run_id, message_id, value)


def _complete(store, operation_id, task_id, run_id, message_id, value, *, request=None, before_result=None):
    try:
        return _legacy_complete(store, operation_id, task_id, run_id, message_id, value,
                                request=request, before_result=before_result)
    except TaskError as error:
        # Phase receipts are implementation details. Retry instructions must
        # name the public request, while structured transport errors stay intact.
        if type(error) is not TaskError:
            raise
        message = str(error)
        for internal in (reservation_id(operation_id),
                         digest(dict(kind='io-complete-candidate', operation_id=operation_id)),
                         digest(dict(kind='io-forward-send', operation_id=operation_id)), 'io-initialize'):
            if message.endswith('operation ' + internal):
                raise TaskError(message[:-len(internal)] + operation_id) from None
        raise


def _legacy_complete(store, operation_id, task_id, run_id, message_id, value, *, request, before_result):
    value = bounded(value)
    if value.get('status') not in ('succeeded', 'failed', 'superseded'):
        raise TaskError('Only a reconciled terminal result can be acknowledged')
    if request is None:
        request = dict(kind='run-io-complete', task_id=task_id, run_id=run_id,
                       message_id=message_id, result=value)
    if not store.snapshot().metadata(CONTROL + '/operations/' + operation_id + '.json'):
        fingerprint = digest(request)
        def reserve(snapshot):
            prior = snapshot.metadata(CONTROL + '/operations/' + operation_id + '.json')
            if prior and prior['request_hash'] != fingerprint:
                raise TaskError('Operation ID was already used for another request')
            runtime.load_run(snapshot, task_id, run_id, live=True)
            return {}, dict(reserved_operation=operation_id, request_hash=fingerprint)
        # A run-local candidate receipt cannot bind an ID across other runs or
        # clones. Reuse authority receipts/history for this preparatory phase.
        store.transact(reservation_id(operation_id), dict(kind='run-io-complete-reserve',
            task_id=task_id, run_id=run_id, reserved_operation=operation_id,
            request_hash=fingerprint), reserve)
    # Domain separation keeps internal stream IDs independent of caller IDs.
    candidate_id = digest(dict(kind='io-complete-candidate', operation_id=operation_id))
    def apply(snapshot):
        run = runtime.load_run(snapshot, task_id, run_id, live=True)[2]
        _result(store, candidate_id, task_id, run_id, message_id, value, before_save=before_result)
        receipt = _receipt(store, task_id, run_id, message_id, run)
        if receipt['result'] != value:
            raise TaskError('Saved result differs from the completion request')
        location = receipt_path(task_id, message_id, snapshot)
        prior = snapshot.json(location)
        if prior and (prior['message_sha256'] != receipt['message_sha256'] or prior['result'] != receipt['result']):
            raise TaskError('Message already completed with a different result')
        return ({}, prior) if prior else ({location: encode(receipt)}, receipt)
    # Store replays the original receipt before apply, including after run
    # retirement. Never require live ownership just to read an accepted result.
    return store.transact(operation_id, request, apply)


def status(store, task_id, message_id):
    snapshot = store.snapshot()
    original, source = message(store, task_id, message_id, authority=snapshot)
    receipt = snapshot.json(receipt_path(task_id, message_id, snapshot))
    if receipt and receipt['message_sha256'] != source['message_sha256']:
        raise TaskError('Accepted result does not match the current message')
    state = receipt['result']['status'] if receipt else 'pending'
    if not receipt:
        from . import signals
        if signals.is_superseded(original, signals.pending_cutoffs(snapshot, task_id)):
            state = 'superseded'
    return dict(message=original, receipt=receipt, status=state)


def heartbeat(store, run, progress, operation_id, *, config=None):
    stream = IOStore(store, run['task_id'], run, config=config)
    stream.ensure()
    def apply(snapshot):
        runtime.check(store, run['task_id'], run['run_id'])
        prior = snapshot.json('state.json', {})
        state = runtime.heartbeat_state(run, prior, progress)
        return {'state.json': encode(state)}, state
    value = stream.transact(operation_id or uuid.uuid4().hex, dict(kind='io-heartbeat', progress=progress),
                            apply, retry_unconfirmed=True)
    runtime.check(store, run['task_id'], run['run_id'])
    return value


def wake(store, operation_id, task_id, runner_id, run_id=None, *, force=False, authority=None):
    """Admission only: the caller executes task.md when action=start is returned."""
    task, active = runtime.load_task(authority or store.snapshot(), task_id)
    if task['execution']['max_runners'] != 1:
        raise TaskError('Inbox consumers require max_runners=1; run streams support parallel producers')
    from . import signals
    signals.startup_sync(store, task_id)
    if not force and not pending(store, task_id)['messages']:
        return dict(action='idle', task_id=task_id)
    if task['status'] != 'open':
        return dict(action='paused', task_id=task_id, delivery_status='pending')
    try:
        run = runtime.start(store, operation_id, task_id, runner_id, run_id=run_id)
    except TaskError as error:
        if str(error) != 'Task runner limit reached':
            raise
        return dict(action='busy', task_id=task_id, delivery_status='pending')
    # A historical successful start receipt grants no current execution authority.
    runtime.check(store, task_id, run['run_id'])
    return dict(action='start', run=run, task_id=task_id)
