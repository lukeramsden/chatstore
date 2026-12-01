"""Crash-safe handoff from a prepared native mirror to canonical sync.

Selection and media preparation are separate concerns. This bridge currently runs
adapter extraction over the retained mirror, with selective Messages coverage when eligible.
"""

from __future__ import annotations

import hashlib
import json
import os
import uuid
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any

from .adapters import (
    media_ledger,
    monitor,
    native_mirror,
    page_index,
    pages,
    source_view,
    wal,
    wal_image,
)
from .adapters.base import IncompatibleSource, SourceAdapter, check_schema
from .adapters.messages.adapter import MessagesAdapter, find_helper
from .adapters.native_mirror import MirrorUnavailable, NativeMirror, PreparedCapture
from .adapters.snapshot import Snapshot, SnapshotFile
from .adapters.whatsapp import dependencies as whatsapp_dependencies
from .adapters.whatsapp import events as whatsapp_events
from .adapters.whatsapp import headers as whatsapp_headers
from .adapters.whatsapp.adapter import WhatsAppAdapter
from .cache import Cache
from .cache.extraction import code_signature
from .config import Config, Identity
from .paths import DataDir
from .sync import SyncOutcome

# Statuses of a canonical run that finished its prepared point: coverage, receipt and
# acknowledgement. A partial run's errors are fixed by the frozen native point.
FINISHED = ('complete', 'partial')


def policy_signature(adapter: SourceAdapter, cfg: Config) -> str:
    from . import native_collector

    helper_digest = ''
    if type(adapter) is MessagesAdapter:
        helper = find_helper(cfg)
        if helper is None:
            raise MirrorUnavailable('prepared Messages capture requires its decoder')
        with helper.open('rb') as binary:
            helper_digest = hashlib.file_digest(binary, 'sha256').hexdigest()
    projection = (media_ledger, monitor, native_mirror, page_index, pages, source_view, wal, wal_image, native_collector, whatsapp_dependencies)
    # The absolute source root, not the cwd: a relative configured root is the
    # only way the process location can change which files a capture reads.
    root = str(cfg.source_root(adapter.source).absolute())
    policy = [code_signature(adapter, cfg, extra_modules=projection), helper_digest, root]
    return hashlib.sha256(json.dumps(policy).encode()).hexdigest()


def _capture_binding(capture: dict[str, Any], file_name: str) -> str:
    return hashlib.sha256(json.dumps({'capture': capture, 'file_name': file_name},
        sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


@dataclass(frozen=True)
class PreparedSync:
    mirror: NativeMirror
    capture: PreparedCapture
    file_name: str

    @property
    def run_urn(self) -> str:
        return uuid.uuid5(uuid.NAMESPACE_URL, 'chatstore-native-capture/' + self.capture.token).urn

    @property
    def binding(self) -> str:
        return _capture_binding(asdict(self.capture), self.file_name)

    @property
    def observed_at_ms(self) -> int:
        value = datetime.fromisoformat(self.capture.observed_at)
        if value.tzinfo is None:
            raise MirrorUnavailable('prepared observation time must include a timezone')
        delta = value - datetime(1970, 1, 1, tzinfo=UTC)
        return delta.days * 86400000 + delta.seconds * 1000 + delta.microseconds // 1000

    def manifest(self) -> dict[str, Any]:
        return {'prepared_native': {'binding': self.binding, 'file_name': self.file_name,
                                    'capture': json.loads(json.dumps(asdict(self.capture)))}}

    def snapshot(self, *, include_auxiliary: bool = True) -> Snapshot:
        prepared = self

        class BorrowedSnapshot(Snapshot):
            def manifest(self) -> dict[str, Any]:
                return prepared.manifest()

            def cleanup(self) -> None:
                pass  # The pending mirror must survive both success and failure.

        path = self.mirror.path
        at = self.observed_at_ms
        probe = None
        alias_pairs = None
        whatsapp_probe = None
        if include_auxiliary and 'whatsapp_aliases' in self.capture.context:
            from .adapters.whatsapp.aliases import read
            if self.capture.context['whatsapp_aliases'] != {'format': 1}:
                raise MirrorUnavailable('unsupported prepared WhatsApp alias evidence format')
            alias_pairs = read(self.mirror.conn, self.capture.token)
        if 'whatsapp_media' in self.capture.context:
            from .adapters.whatsapp.media import read as read_whatsapp_media
            if self.capture.context['whatsapp_media'] != {'format': 1}:
                raise MirrorUnavailable('unsupported prepared WhatsApp media evidence format')
            whatsapp_probe = partial(read_whatsapp_media, self.mirror.conn, self.capture.token)
        if 'messages_media' in self.capture.context:
            from .adapters.prepared_media import read_media
            if self.capture.context['messages_media'] != {'format': 1}:
                raise MirrorUnavailable('unsupported prepared media evidence format')
            probe = partial(read_media, self.mirror.conn, self.capture.token)
        return BorrowedSnapshot(path.parent, {self.file_name: SnapshotFile(self.file_name,
            str(path), path, path.stat().st_size, '', 0, False, at, at)}, attachment_probe=probe,
            whatsapp_alias_pairs=alias_pairs, whatsapp_media_probe=whatsapp_probe)

    def validate(self, adapter: SourceAdapter, cfg: Config, scope: str) -> None:
        if self.mirror.pending() != self.capture:
            raise MirrorUnavailable('canonical sync requires the exact pending native capture')
        if (self.capture.namespace != f'{adapter.source}/{scope}'
                or self.capture.policy_tag != policy_signature(adapter, cfg)):
            raise MirrorUnavailable('prepared native capture source/scope or extraction policy mismatch')
        _ = self.observed_at_ms

    def receipt(self, cache: Cache, source: str, scope: str) -> str | None:
        row = cache.conn.execute('SELECT * FROM native_capture_receipts WHERE token=?', (self.capture.token,)).fetchone()
        if row is not None:
            if (row['binding'], row['source'], row['account_scope'], row['sync_run']) != (
                    self.binding, source, scope, self.run_urn):
                raise MirrorUnavailable('canonical native capture receipt binding conflict')
            completed = cache.revision_record(self.run_urn, row['receipt'].split(':', 2)[2])
            if (completed is None or completed.get('status') not in FINISHED
                    or completed.get('snapshot') != self.manifest()):
                raise MirrorUnavailable('canonical native capture receipt has no retained complete run')
            return row['receipt']
        # A cold archive import preserves the complete sync-run record, even
        # though this local receipt projection is not itself an archive record.
        # Only `complete` qualifies: a partial record without a receipt is an
        # unfinished attempt from an older version, whose coverage never finished.
        run = cache.get(self.run_urn)
        if run is not None and run.get('status') == 'complete':
            if (run.get('source'), run.get('account_scope'), run.get('snapshot')) != (source, scope, self.manifest()):
                raise MirrorUnavailable('restored native capture run binding conflict')
            with cache.write():
                return self.commit_receipt(cache, source, scope, run)
        return None

    def check_parent(self, cache: Cache, source: str, scope: str) -> None:
        if self.capture.parent is None:
            return
        parent_run = uuid.uuid5(uuid.NAMESPACE_URL, 'chatstore-native-capture/' + self.capture.parent).urn
        run = cache.get(parent_run)
        if (run is None or run.get('status') not in FINISHED or run.get('source') != source
                or run.get('account_scope') != scope):
            raise MirrorUnavailable('prepared capture parent has no complete canonical receipt')
        native = (run.get('snapshot') or {}).get('prepared_native', {})
        if native.get('capture', {}).get('token') != self.capture.parent:
            raise MirrorUnavailable('prepared capture parent binding is missing')

    def commit_receipt(self, cache: Cache, source: str, scope: str, run: dict[str, Any]) -> str:
        if not cache.conn.in_transaction or run.get('status') not in FINISHED or run['urn'] != self.run_urn:
            raise MirrorUnavailable('native capture receipt requires the complete canonical transaction')
        receipt = 'native-capture:' + self.binding + ':' + run['revision_digest']
        existing = cache.conn.execute('SELECT binding,receipt FROM native_capture_receipts WHERE token=?', (self.capture.token,)).fetchone()
        if existing is not None and (existing['binding'], existing['receipt']) != (self.binding, receipt):
            raise MirrorUnavailable('native capture receipt already binds another result')
        cache.conn.execute('INSERT OR IGNORE INTO native_capture_receipts VALUES(?,?,?,?,?,?)',
            (self.capture.token, self.binding, source, scope, self.run_urn, receipt))
        cache.set_checkpoint(source, scope, 'native_capture', self.manifest()['prepared_native'])
        return receipt


def _recover_pending_policy(adapter, cfg, scope, prepared):
    from .adapters.messages.adapter import REQUIRED as messages_required
    from .adapters.whatsapp.adapter import REQUIRED as whatsapp_required

    capture, mirror = prepared.capture, prepared.mirror
    if mirror.pending() != capture:
        raise MirrorUnavailable('policy recovery requires the exact pending native capture')
    if capture.namespace != f'{adapter.source}/{scope}':
        raise MirrorUnavailable('policy recovery source/scope mismatch')
    expected_file = 'chat' if type(adapter) is MessagesAdapter else 'ChatStorage'
    if prepared.file_name != expected_file:
        raise MirrorUnavailable('policy recovery file binding mismatch')
    _ = prepared.observed_at_ms
    required = messages_required if type(adapter) is MessagesAdapter else whatsapp_required
    if problems := check_schema(mirror.conn, required):
        raise MirrorUnavailable('retained native rows need a schema migration: ' + '; '.join(problems))
    policy = policy_signature(adapter, cfg)
    if policy == capture.policy_tag:
        raise MirrorUnavailable('prepared capture validation failed without a recoverable policy change')

    def rebind(conn, token):
        if type(adapter) is MessagesAdapter:
            media = capture.context.get('messages_media')
            if media is not None and media != {'format': 1}:
                raise MirrorUnavailable('policy recovery cannot reinterpret this retained media format')
            if media is None and conn.execute("SELECT 1 FROM attachment WHERE filename>'' LIMIT 1").fetchone():
                raise MirrorUnavailable('policy recovery requires frozen evidence for file-backed media')
            if media is not None:
                state = conn.execute('SELECT point,format FROM cs_native_media_state WHERE id=1').fetchone()
                if state is None or tuple(state) != (capture.token, 1):
                    raise MirrorUnavailable('policy recovery retained media point mismatch')
                conn.execute('UPDATE cs_native_media_state SET point=? WHERE id=1', (token,))
                if conn.execute("SELECT 1 FROM sqlite_schema WHERE name='cs_native_media_coverage'").fetchone():
                    conn.execute('UPDATE cs_native_media_coverage SET point=?,full=1 WHERE id=1', (token,))
        else:
            if capture.context.get('whatsapp_aliases') != {'format': 1}:
                raise MirrorUnavailable('policy recovery requires frozen WhatsApp alias evidence')
            media = capture.context.get('whatsapp_media')
            if media is not None and media != {'format': 1}:
                raise MirrorUnavailable('policy recovery cannot reinterpret WhatsApp media format')
            if media is None and conn.execute("SELECT 1 FROM ZWAMEDIAITEM WHERE ZMEDIALOCALPATH>'' LIMIT 1").fetchone():
                raise MirrorUnavailable('policy recovery requires frozen WhatsApp file evidence')
            if media is not None:
                state = conn.execute('SELECT point,format FROM cs_native_wa_media_state WHERE id=1').fetchone()
                if state is None or tuple(state) != (capture.token, 1):
                    raise MirrorUnavailable('policy recovery retained WhatsApp media point mismatch')
                conn.execute('UPDATE cs_native_wa_media_state SET point=? WHERE id=1', (token,))
                conn.execute('UPDATE cs_native_wa_media_coverage SET point=?,full=1 WHERE id=1', (token,))
            if not conn.execute("SELECT 1 FROM sqlite_schema WHERE name='cs_native_wa_alias_state'").fetchone():
                row = conn.execute('SELECT point,format FROM cs_native_wa_aliases WHERE id=1').fetchone()
                if row is None or tuple(row) != (capture.token, 1):
                    raise MirrorUnavailable('policy recovery retained alias format mismatch')
                conn.execute('CREATE TABLE cs_native_wa_alias_state(id INTEGER PRIMARY KEY CHECK(id=1),point TEXT NOT NULL,evidence_point TEXT NOT NULL)')
                conn.execute('INSERT INTO cs_native_wa_alias_state VALUES(1,?,?)', (capture.token, capture.token))
            valid = conn.execute('''SELECT 1 FROM cs_native_wa_alias_state state CROSS JOIN cs_native_wa_aliases aliases
                WHERE state.id=1 AND state.point=? AND aliases.id=1 AND aliases.format=1
                AND aliases.point=state.evidence_point''', (capture.token,)).fetchone()
            if valid is None:
                raise MirrorUnavailable('policy recovery retained alias point mismatch')
            conn.execute('UPDATE cs_native_wa_alias_state SET point=? WHERE id=1', (token,))

    recovered = mirror.recover_pending_policy(capture, policy_tag=policy,
        metadata={'file_name': prepared.file_name, 'binding': prepared.binding}, rebind=rebind)
    return PreparedSync(mirror, recovered, prepared.file_name)


def _retire_recovered_attempts(cache, prepared, source, scope):
    from .canonical.records import now_ms, restamp

    proof = prepared.capture.context.get('policy_recovery')
    ancestors = {}
    while proof is not None:
        if not isinstance(proof, dict) or not isinstance(proof.get('capture'), dict) or not isinstance(proof.get('metadata'), dict):
            raise MirrorUnavailable('invalid policy recovery provenance')
        original, metadata = proof['capture'], proof['metadata']
        if (metadata.get('file_name') != prepared.file_name or original.get('namespace') != f'{source}/{scope}'
                or not isinstance(original.get('token'), str)
                or metadata.get('binding') != _capture_binding(original, prepared.file_name)):
            raise MirrorUnavailable('policy recovery provenance binding mismatch')
        ancestors[original['token']] = metadata['binding']
        proof = original.get('context', {}).get('policy_recovery')
    if not ancestors:
        return
    with cache.write():
        row = cache.conn.execute('SELECT token,binding FROM capture_coverage_attempts WHERE source=? AND scope=?', (source, scope)).fetchone()
        if row is not None and row['token'] in ancestors:
            if row['binding'] != ancestors[row['token']]:
                raise MirrorUnavailable('superseded canonical coverage binding mismatch')
            cache.conn.execute('DELETE FROM capture_coverage_attempts WHERE token=?', (row['token'],))
        for token, binding in ancestors.items():
            urn = uuid.uuid5(uuid.NAMESPACE_URL, 'chatstore-native-capture/' + token).urn
            run = cache.get(urn)
            # Recovery supersedes only unacknowledged points, which never committed a
            # receipt; a partial one is retired here like any other.
            if run is None or run.get('status') == 'complete':
                continue
            if ((run.get('source'), run.get('account_scope')) != (source, scope)
                    or (run.get('snapshot') is not None and (run.get('snapshot') or {}).get('prepared_native', {}).get('binding') != binding)):
                raise MirrorUnavailable('superseded canonical run binding mismatch')
            message = f'prepared capture {token} recovered as {prepared.capture.token}'
            if any(error.get('code') == 'policy_recovered' and error.get('sample') == message for error in run.get('errors', [])):
                continue
            finished = now_ms()
            errors = [*run.get('errors', []), {'code': 'policy_recovered', 'count': 1, 'sample': message}]
            cache.upsert(restamp(dict(run, status='failed', finished_at=finished, errors=errors)),
                         observed_at=finished, sync_run=prepared.run_urn)


@contextmanager
def _capture_lock(path: Path):
    # A separate advisory lock permits adapter-owned index creation on the mirror
    # while serializing canonical attempts across independent collector processes.
    import fcntl

    mirror_path = path.resolve()
    fd = os.open(mirror_path.with_name(mirror_path.name + '.capture-lock'), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def _messages_coverage(adapter, cfg, cache, prepared, scope, full):
    from .adapters.messages.dependencies import RoutingUnavailable, route_changes
    from .cache.capture_coverage import CaptureCoverage
    from .cache.projection_epoch import read_source
    from .cache.unit_coverage import CoverageUnavailable, UnitWithdrawal
    from .identity.urn import messages_inferred_chat_key

    capture = prepared.capture
    args = {'source': adapter.source, 'scope': scope, 'token': capture.token,
            'binding': prepared.binding, 'parent': capture.parent}
    with cache.write():
        try:
            state = CaptureCoverage.resume(cache, token=capture.token, binding=prepared.binding)
            if full:
                return CaptureCoverage.restart_full(cache, **args), None, False
            if state is not None and state.full:
                return state, None, False
            if capture.baseline:
                return CaptureCoverage.begin(cache, **args, full=True), None, False
            prior = cache.get_checkpoint(adapter.source, scope, 'adapter') or {}
            if 'rowids-file-v1' not in (prior.get('helper', {}).get('capabilities') or []):
                return CaptureCoverage.restart_full(cache, **args), None, False
            media_ids = ()
            if capture.context.get('messages_media') == {'format': 1}:
                # Older prepared points may have frozen bytes but no selective
                # file coverage proof. Reconcile them without assuming clean media.
                exists = prepared.mirror.conn.execute("SELECT 1 FROM sqlite_schema WHERE name='cs_native_media_coverage' AND type='table'").fetchone()
                coverage = prepared.mirror.conn.execute('SELECT point,full FROM cs_native_media_coverage WHERE id=1').fetchone() if exists else None
                if coverage is None or coverage['point'] != capture.token or coverage['full']:
                    return CaptureCoverage.restart_full(cache, **args), None, False
                media_ids = tuple(row[0] for row in prepared.mirror.conn.execute('SELECT row_id FROM cs_native_media_changes'))
            elif prepared.mirror.conn.execute("SELECT 1 FROM attachment WHERE filename>'' LIMIT 1").fetchone():
                return CaptureCoverage.restart_full(cache, **args), None, False
            selection = route_changes(prepared.mirror, capture, media_attachment_ids=media_ids)
            for key in selection.old_unit_keys | selection.new_unit_keys:
                if not key.isascii():
                    return CaptureCoverage.restart_full(cache, **args), None, False
                try:
                    uuid.UUID(key)
                except ValueError:
                    return CaptureCoverage.restart_full(cache, **args), None, False
            unique_guid = False
            for index in prepared.mirror.conn.execute('PRAGMA index_list(message)'):
                if index['unique'] and not index['partial']:
                    columns = [row['name'] for row in prepared.mirror.conn.execute('PRAGMA index_info("' + index['name'].replace('"', '""') + '")')]
                    unique_guid = unique_guid or columns == ['guid']
            if not unique_guid:
                return CaptureCoverage.restart_full(cache, **args), None, False
            # Nothing changed: no native row and no file. Retained coverage, headers
            # included, is re-sighted without running the decoder or the adapter.
            unchanged = (not media_ids and not selection.rowids and not selection.old_unit_keys
                         and not prepared.mirror.conn.execute('SELECT 1 FROM cs_native_mirror_changes LIMIT 1').fetchone())
            if state is None:
                proof = UnitWithdrawal.take(cache, adapter.source, scope, selection.old_unit_keys,
                    expected_epoch=read_source(cache.conn, adapter.source, scope))
                if not unchanged:
                    # Headers are re-emitted by extraction, so their prior coverage is withdrawn.
                    proof = proof.with_headers(cache, ['handle', 'chat', 'chat_handle_join', 'me'],
                        inferred_keys=[messages_inferred_chat_key(key) for key in selection.inferred_chat_inputs])
                state = CaptureCoverage.begin(cache, **args, full=False, withdrawal=proof)
                return state, set(selection.rowids), unchanged
            # A resumed attempt may already have withdrawn headers: extract them again.
            return state, set(selection.rowids), False
        except (CoverageUnavailable, RoutingUnavailable):
            return CaptureCoverage.restart_full(cache, **args), None, False


def _whatsapp_coverage(adapter, cache, prepared, scope, full):
    from .cache.capture_coverage import CaptureCoverage
    from .cache.projection_epoch import read_source
    from .cache.unit_coverage import CoverageUnavailable, UnitWithdrawal

    capture = prepared.capture
    args = {'source': adapter.source, 'scope': scope, 'token': capture.token,
            'binding': prepared.binding, 'parent': capture.parent}
    with cache.write():
        try:
            state = CaptureCoverage.resume(cache, token=capture.token, binding=prepared.binding)
            if full:
                return CaptureCoverage.restart_full(cache, **args), None, False, False
            if state is not None and state.full:
                return state, None, False, False
            if capture.baseline:
                return CaptureCoverage.begin(cache, **args, full=True), None, False, False
            if capture.context.get('whatsapp_aliases') != {'format': 1}:
                return CaptureCoverage.restart_full(cache, **args), None, False, False
            media_ids = ()
            if capture.context.get('whatsapp_media') == {'format': 1}:
                coverage = prepared.mirror.conn.execute('SELECT point,full FROM cs_native_wa_media_coverage WHERE id=1').fetchone()
                if coverage is None or coverage['point'] != capture.token or coverage['full']:
                    return CaptureCoverage.restart_full(cache, **args), None, False, False
                media_ids = tuple(row[0] for row in prepared.mirror.conn.execute("""SELECT media.ZMESSAGE
                    FROM cs_native_wa_media_changes changes JOIN ZWAMEDIAITEM media ON media.Z_PK=changes.row_id
                    WHERE media.ZMESSAGE IS NOT NULL"""))
            elif prepared.mirror.conn.execute("SELECT 1 FROM ZWAMEDIAITEM INDEXED BY cs_wa_media_file WHERE ZMEDIALOCALPATH>'' LIMIT 1").fetchone():
                return CaptureCoverage.restart_full(cache, **args), None, False, False
            selection = whatsapp_dependencies.route_changes(prepared.mirror, capture, media_message_ids=media_ids)
            event_keys = None
            if capture.context.get('whatsapp_events') == {'format': 1}:
                try:
                    _, event_keys = whatsapp_events.selection(prepared.mirror, capture.token)
                except IncompatibleSource:
                    event_keys = None
            # Changed chat/membership/identity/alias keys, whatever native row or alias
            # pair changed them. Group events have their own point-bound key ownership.
            header_keys = None
            if capture.context.get('whatsapp_headers') == {'format': 1}:
                try:
                    header_keys = whatsapp_headers.selection(prepared.mirror, capture)
                except IncompatibleSource:
                    header_keys = None
            events_changed = prepared.mirror.conn.execute(
                "SELECT 1 FROM cs_native_mirror_changes WHERE name='ZWAGROUPMEMBERSCHANGE' LIMIT 1").fetchone() is not None
            # A pure function of the pending point, so a resumed attempt for the same
            # token and binding reaches the decision that its recorded withdrawal used.
            keyed = header_keys is not None and (event_keys is not None or not events_changed)
            unchanged = (keyed and not header_keys and not event_keys and not selection.rowids
                and not prepared.mirror.conn.execute('SELECT 1 FROM cs_native_mirror_changes LIMIT 1').fetchone())
            if state is None:
                proof = UnitWithdrawal.take(cache, adapter.source, scope, selection.old_unit_keys,
                    expected_epoch=read_source(cache.conn, adapter.source, scope))
                if keyed:
                    tables = dict(header_keys or {})
                    if event_keys:
                        tables['ZWAGROUPMEMBERSCHANGE'] = whatsapp_events.observed_keys(
                            cache.conn, adapter.source, scope, event_keys)
                    if tables:
                        proof = proof.with_headers(cache, [], keyed_tables=tables)
                else:
                    proof = proof.with_headers(cache,
                        ['ZWACHATSESSION', 'ZWAGROUPMEMBER', 'ZWAGROUPMEMBERSCHANGE', 'jid', 'me', 'lid_phone_pair'])
                state = CaptureCoverage.begin(cache, **args, full=False, withdrawal=proof)
            return state, set(selection.rowids), unchanged, keyed and not unchanged
        except (CoverageUnavailable, whatsapp_dependencies.RoutingUnavailable):
            return CaptureCoverage.restart_full(cache, **args), None, False, False


def run_prepared_sync(adapter: SourceAdapter, dd: DataDir, cfg: Config, ident: Identity,
                      cache: Cache, prepared: PreparedSync, *, full: bool = False) -> SyncOutcome:
    with _capture_lock(prepared.mirror.path):
        return _run_prepared_sync(adapter, dd, cfg, ident, cache, prepared, full=full)


def _run_prepared_sync(adapter: SourceAdapter, dd: DataDir, cfg: Config, ident: Identity,
                       cache: Cache, prepared: PreparedSync, *, full: bool = False) -> SyncOutcome:
    from .sync import run_sync

    scope = ident.scope_for(adapter.source)
    # Receipt lookup precedes policy checks: a completed capture can be
    # acknowledged after a code upgrade without reinterpreting its old rows.
    receipt = prepared.receipt(cache, adapter.source, scope)
    if receipt is not None:
        state = prepared.mirror.pending() or prepared.mirror.continuation()
        if state != prepared.capture:
            raise MirrorUnavailable('canonical receipt does not match current native mirror point')
        prepared.mirror.acknowledge(prepared.capture.token, receipt)
        run = cache.revision_record(prepared.run_urn, receipt.split(':', 2)[2])
        if run is None:
            raise MirrorUnavailable('canonical native capture run is missing')
        return SyncOutcome(run, 0)
    try:
        prepared.validate(adapter, cfg, scope)
    except MirrorUnavailable:
        if type(adapter) not in (MessagesAdapter, WhatsAppAdapter):
            raise
        prepared = _recover_pending_policy(adapter, cfg, scope, prepared)
        prepared.validate(adapter, cfg, scope)
    _retire_recovered_attempts(cache, prepared, adapter.source, scope)
    if type(adapter) is WhatsAppAdapter and prepared.capture.context.get('whatsapp_aliases') != {'format': 1}:
        raise MirrorUnavailable('prepared WhatsApp capture requires frozen auxiliary alias evidence')
    prepared.check_parent(cache, adapter.source, scope)
    capture_state, selected, reuse_coverage, reuse_headers = None, None, False, False
    if type(adapter) is MessagesAdapter:
        capture_state, selected, reuse_coverage = _messages_coverage(adapter, cfg, cache, prepared, scope, full)
    elif type(adapter) is WhatsAppAdapter:
        capture_state, selected, reuse_coverage, reuse_headers = _whatsapp_coverage(adapter, cache, prepared, scope, full)
    selected_headers = None
    if reuse_headers and prepared.capture.context.get('whatsapp_headers') == {'format': 1}:
        selected_headers = whatsapp_headers.selection(prepared.mirror, prepared.capture)
    selected_events = None
    if reuse_headers and prepared.capture.context.get('whatsapp_events') == {'format': 1}:
        selected_events, _ = whatsapp_events.selection(prepared.mirror, prepared.capture.token)
    outcome = run_sync(adapter, dd, cfg, ident, cache, full=full, prepared=prepared,
                       capture_state=capture_state, selected_message_rowids=selected, reuse_prepared_coverage=reuse_coverage, reuse_prepared_headers=reuse_headers, selected_whatsapp_event_rowids=selected_events, selected_whatsapp_header_keys=selected_headers)
    if outcome.run.get('status') in FINISHED:
        receipt = prepared.receipt(cache, adapter.source, scope)
        if receipt is None:
            raise MirrorUnavailable('complete prepared sync has no committed canonical receipt')
        prepared.mirror.acknowledge(prepared.capture.token, receipt)
    return outcome
