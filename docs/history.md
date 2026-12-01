# History

How chatstore was delivered. The original implementation plan was written up front with four
phases, an acceptance test and a list of decisions to confirm; this page records what each phase
produced and where the plan was corrected by evidence. The plan's substance now lives in
[overview.md](overview.md), [architecture.md](architecture.md), [sources.md](sources.md),
[decisions.md](decisions.md) and the [specs](../specs/README.md); the plan document itself is
retired.

## Phase 1 — contracts and identity (`fad84fd`, 2026-09-10)

- Package layout, `pyproject.toml`, MIT.
- `specs/canonical-model.md`, `specs/identity.md`, `specs/archive-format.md`, `specs/cli-json.md`;
  JSON Schemas generated from code; published UUIDv5 test vectors; namespace frozen.
- Native-key validation against both real sources (`specs/source-findings.md`): WhatsApp stanza-ID
  uniqueness within the identity tuple, duplicate history-sync rows, Messages GUID uniqueness,
  orphan-row prevalence, timestamp units, reaction/reply/edit counts.
- Pins chosen: `imessage-database =4.2.0`, Rust 1.95, `pyzipper 0.4.0` after interop and
  fail-closed evaluation.
- Exit criterion met: identifiers and canonical fixtures round-trip without source apps.

## Phase 2 — ingestion, cache, CLI, skill (`98de4c3`)

- Read-only snapshotting via the SQLite backup API; `doctor` diagnostics incl. Full Disk Access.
- WhatsApp adapter (duplicate collapse, LID aliases, media availability) and Messages adapter with
  the Rust `chatstore-messages-decoder` helper (framed versioned JSONL).
- SQLite/FTS5 cache with revisions and observations; `sync` (initial/incremental);
  `search`, `chats`, `people`, `read`, `resolve`, `context`, `rebuild-index`; JSON envelope; exit
  codes; `skills/chatstore/SKILL.md`.
- Full ingestion of the test machine validated: 195,783 + 77,198 messages, 0 spurious revisions on
  re-sync.

## Phase 3 — encrypted archives and restore (`a8dbf79`)

- Monthly UTC buckets + catalogue, WinZip-AES-256 single-`payload` container, manifest with
  lineage and `payload_digest` over checksums, immutable revisions, atomic publish.
- Fail-closed verify/import: wrong password, tampering, extra members, ZipCrypto, unsafe TAR
  members, size/ratio limits; idempotent import; FTS rebuild; scope adoption.
- Correction: attachment records exported verbatim (rewriting `availability` broke digests).
- Measured: 81 text archives in 4m51s; restore 3m52s with an identical current view.

## Phase 4 — reconciliation, curation, hardening (`d366d5d`, `ab6ca63`)

- Full reconciliation and source-reset detection (`absent_from_source`), identity links and
  suggestions, scope mapping via aliases, conflict inspection/resolution, purge.
- `docs/security.md`, `docs/integration.md`; `scripts/acceptance.py` — 17/17 on real sources
  after two harness fixes.
- Added reconciliation/interruption/DST/concurrency tests.

## Post-acceptance features (2026-09-11)

- Sync/import performance: batched upserts and deferred WAL checkpoints (282 s → 119 s);
  fault-injection tests (`73dddb9`).
- `media status|list` (`62a39ad`).
- `archive export --context minimal`; bucket digests exclude context (`103f855`).

## Design review and corrections (`1b2d08a`, `2123e3a`)

A read-only review against Ousterhout's *A Philosophy of Software Design* checklist found seven
behavioural issues and several structural ones; each behavioural finding was reproduced as a
failing test in `tests/integration/test_review_regressions.py` before being fixed:

1. A → B → A edit left B current after restore (revision identity).
2. Interrupted or `--no-media` import could never restore media later.
3. Archive validation trusted producer digests and skipped several record kinds and counts.
4. An emptied bucket produced no superseding archive.
5. Full sync never reconciled a completely emptied table.
6. `--until YYYY-MM-DD` was inclusive despite the spec.
7. `media status` reported source availability as local presence.

Structural: typed `cli/common.py`, `SourceObservation`, cache-owned record transitions, shared
export tail, `media.py`. Details in [decisions.md](decisions.md).

## Publication (`334e4b9`, `c056925`, v0.1.0)

- Public GitHub repository, MIT `LICENSE`, CI on macOS.
- Release workflow building the helper for arm64 and x86_64 with `SHA256SUMS`;
  `chatstore helper install|status`; `doctor` points at it. Version 0.1.0 tagged.

## v1.1.0 — first round of field-reported issues (2026-09-14)

Six issues filed from agent use against a real cache, each fixed with a regression test that
failed first (`tests/integration/test_issue_regressions.py`), one commit per issue:

- #1 WhatsApp direct/status/broadcast chats had `participants: []`; the adapter now synthesises
  counterpart + `me` memberships (`05d0fea`).
- #2 Unnamed Messages chats were labelled with the raw composite key; labels now fall back to the
  single counterpart's label, then the bare handle (`168d2ad`).
- #3 LID→phone alias targets could be dangling; both sides of every pair get an identity (`2cb7196`).
- #4 `read --order asc|desc` so `--limit N` can mean the newest N (`cdae34f`).
- #5 `chats --label` and `chats --participant` filters (`a11505f`).
- #6 Every adapter error carries a non-sensitive `sample` pointer (`6b890a1`).

Existing caches need one `sync` per source to pick up the new WhatsApp records.

## v1.1.1 — owner identity (2026-09-14)

- #7 The WhatsApp owner's real phone/LID JIDs were `is_me: false`, so the owner appeared as a third
  party in groups and in the "message yourself" chat. Owner JIDs are now detected from incoming
  `ZTOJID`, closed over LID↔phone pairs, and flagged `is_me` (`b927be7`). One `sync` updates an
  existing cache.

## v1.3.0 — one-shot sync without watchers (2026-11-04)

- #22 One-shot `chatstore sync` now takes the native delta path when attachments have local
  files. A persisted `lstat` ledger in the native mirror replaces the per-file vnode watchers:
  each run re-hashes only changed or racy files, and holds no descriptors between runs. Watch
  mode uses the same ledger, so it no longer runs into the descriptor limit (EMFILE). On a real
  history (200k WhatsApp messages, 82k Messages), no-change runs take 0.2-0.7s instead of
  about 52s, and a new message with a photo takes about 2s.
- WhatsApp alias databases (LID, ContactsV2) are re-read only when their file fingerprint
  changes. WhatsApp's per-message chat-row bookkeeping no longer forces every header to be
  rebuilt. Unchanged Messages sources re-sight retained coverage without running the decoder.
- The capture policy hashes the absolute source root instead of the working directory, and
  relative Messages attachment names are never resolved against the cwd. `--mode full`
  re-hashes every media file. Unreadable attachments are recorded as `missing` instead of
  blocking capture. One-shot runs report `capture_retry_required` when a file changes during
  capture.
- The first sync after upgrading rebases the native mirror once. If no native mirror exists
  yet, it builds one, which copies every referenced attachment into the blob store. On the
  history above that was 2.9 GB, and took about 11-15 minutes.

## v1.3.1 — keyed WhatsApp headers (2026-11-04)

- WhatsApp captures that add a chat, contact, group member or alias pair re-extract only
  the changed chat, membership, identity and alias records (#24). Each capture hashes
  every header's inputs in the native mirror and diffs them against the previous point.
  On a 200k-message history, a new chat with a new contact took 1.1s instead of 15-28s.
  Every capture now spends about 0.5s on header hashing.
- The first sync after upgrading re-extracts everything once, because the extraction
  policy changed.

## v1.3.2 — distinct WhatsApp group-change events (2026-11-04)

- WhatsApp group membership changes that share group, time and change type but list
  different members are now separate events (#25). Previously they shared one event URN:
  one change was lost, and every `--mode full` run added a revision by rewriting the
  shared record. The existing URN is kept and holds the row with the lowest `Z_PK`. Each
  other member list gets an extended key (see `specs/identity.md`). Rows that do not
  collide keep their URNs.
- Selective syncs apply the same rule to whole collision groups, and withdraw an extended
  event once its collision resolves. The results match full extraction.

## v1.3.3 — partial captures no longer stall a source (2026-12-01)

- A prepared capture that finishes `partial` (row-level data errors such as a WhatsApp
  message row with no chat) now commits its receipt and acknowledges its native point
  (#26). Previously every poll retried the same frozen point, so one bad row stopped all
  later collection for that source while the run kept exiting 5. The errors are still
  reported, and failed runs still retry. A source stuck on an older version catches up on
  the first sync after upgrading.

## v1.3.4 — finish the partial-capture fix (2026-12-01)

- 1.3.3 also acknowledged a stuck point straight from a partial run record left by an
  older version. That record's coverage never finished, so the next capture failed with
  `coverage recovery cannot discard another prepared attempt`. Only complete run records
  are acknowledged that way now. Full coverage recovery discards an attempt whose capture
  already has a receipt, so an affected cache heals on its next sync with one full
  re-extraction (#27).

## Plan corrections worth remembering

| Plan assumption | What evidence showed |
| --- | --- |
| Messages incremental sync could use a row-id checkpoint | Edits, receipts and tapbacks mutate old rows; full re-decode + fingerprints is cheap enough |
| Attachment `availability` could be rewritten to `not_exported` in text archives | Breaks the content digest; count it in the manifest instead |
| Import could order revisions by ancestry chain | Digests identify content; re-observed content must update `observed_at`; heads are by observation time within lineage |
| Container authentication was sufficient validation | Producer bugs yield authentic but invalid records; recompute every digest |
| Reconciling tables that emitted rows was enough | Emptied tables emit nothing; adapters must report what they scanned |
| Prebuilt helper binaries were "future work" | Shipped in v0.1.0 via the release workflow |
