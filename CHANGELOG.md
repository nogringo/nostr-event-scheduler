## 0.8.3

- Fix a published job being followed forever when one of its DVMs never sends a final status, which cost one sync request per such job on every `startListening`. It is now followed until one day after its schedule. A job that no DVM has published is still followed without limit.

## 0.8.2

- Fix the live feedbacks being read on the bootstrap relays only, so the status of a DVM writing elsewhere waited for the next pass of the sync engine, up to 5 minutes by default. The live subscription now opens on the relays the sync requests read: the NIP-65 write relays of each DVM, or its `dvmReadRelays` and the bootstrap relays when it has none. It is reopened when a DVM's relay list is found or changes.
- Fix the same for what the account's other devices publish: a job scheduled, cancelled or packaged elsewhere is received live on the account's NIP-65 write relays, and no longer on the bootstrap relays only. A list that changes is followed, as are the NIP-37 private relays, which were only listened on when their list was already in the NDK cache at `startListening`.

## 0.8.1

- Fix a DVM reached only through `dvmReadRelays` getting the request but never its cancellation, so the cancelled event was still published. The relays are now remembered per request, and the `kind:5` of `cancel`, `cancelPackage`, `deleteJobs` and `deletePackages` falls back to them as the request does. Jobs scheduled before this version have no relays to remember.
- The feedbacks of such a DVM are read on these relays too, where its jobs stayed `pending`. Each DVM without a resolvable write relay now falls back on its own, where one resolved DVM used to keep the bootstrap relays from being read for the others of the job.

## 0.8.0

- **Breaking**: require `sync_engine_shim_for_ndk: ^0.10.0` and `broadcast_queue_shim_for_ndk: ^0.9.0`, which need `url_set_for_ndk` 0.3.0. The host building the `SyncEngine` and the `OfflineBroadcast` must move to them too.

## 0.7.2

- `dispose` waits for a feedback update already past its timer, and a feedback landing during `dispose` no longer arms a new one. Either could read the store after `dispose` returned, and throw once the caller closed it.

## 0.7.1

- `deleteJobs` and `deletePackages` clear settled schedules from the relays. Unlike `cancel`, they refuse a job that has not settled. The settled requests are deleted without a `p` tag, so their DVMs do not answer with an `error` feedback. A request still open on a DVM, the job having been published through another one, is deleted in a second `kind:5` naming that DVM.

## 0.7.0

- **Breaking**: require `sync_engine_shim_for_ndk: ^0.9.1`. The host building the `SyncEngine` must move to it too, where it takes `store: SembastSyncStore(db)` instead of `db`.
- The sync requests name their relays as `UrlSet`s and let the engine resolve them on every pass: the account's events read `fallback(outbox(account), bootstrap)`, its manifests `private(account)`, and the feedbacks `fallback(union(outbox(dvms)), bootstrap)`. An account moving its relays is followed while listening, where the relays were fixed at the first declaration.
- The account's `kind:10013` is no longer the caller's to fetch: the engine looks it up on the relays, once per `relayListMaxAge`, and another device's private manifests are read without the host doing anything.
- Feedbacks are synced per job, and only for jobs a DVM may still report on. A job settled on every DVM (`published`, `failed`, `cancelled` or `error`) is no longer polled, and a new job no longer resets the coverage of the others.
- A job learned from another device while listening is followed at once, rather than on the next `resync`.
- `JobStatus.isFinal` tells whether a DVM sends anything after a status.

## 0.6.0

- **Breaking**: require `broadcast_queue_shim_for_ndk: ^0.8.0`. The host building the `OfflineBroadcast` must move to it too, where `RelaySet` is now `UrlSet` and the `hide RelaySet` on the ndk import is no longer needed.

## 0.5.5

- Widen the dependency constraints so the next minor lines resolve: `ndk: '>=0.10.0-dev.6 <0.12.0'`, `broadcast_queue_shim_for_ndk: '>=0.6.0 <0.8.0'` and `sync_engine_shim_for_ndk: '>=0.7.1 <0.9.0'`. For tests, `nostr_scheduler_dvm: '>=0.4.0 <0.6.0'`.

## 0.5.4

- Require `ndk: ^0.10.0-dev.6` and `sync_engine_shim_for_ndk: ^0.7.1`.

## 0.5.3

- Read `kind:7000` feedback encrypted with the DVM key, as the spec now describes. A DVM still naming a one-time key in `ephemeral-pubkey` keeps being decrypted.

## 0.5.2

- The `kind:5` deletions of `kind:5905` requests tag each targeted DVM with a `p` tag, as the Scheduler DVM spec now requires.

## 0.5.1

- Fix a DVM's job status regressing when relays return older `kind:7000` feedback after a newer one. The status now follows the latest feedback.

## 0.5.0

- **Breaking**: `EventScheduler` takes a caller-owned `syncEngine`. History comes from `sync_engine_shim_for_ndk` instead of the broken `ndk.fetchedRanges`, so `fetchedRangesEnabled` is no longer needed. The NDK subscriptions stay for real time, and both they and the sync requests now authenticate as the account they act for.
- **Breaking**: require `ndk: ^0.10.0-dev.1`, `broadcast_queue_shim_for_ndk: ^0.6.0` and `sync_engine_shim_for_ndk: ^0.7.0`.
- **Breaking**: the `OfflineBroadcast` given to `EventScheduler` must be able to resolve relay lists, so build it with `OfflineBroadcast.withNdk` or pass it a `relayListFn`. The scheduler no longer resolves relay URLs itself: it describes where each event goes as a `RelaySet` and lets the shim's worker resolve it, offline included. The `kind:5905` requests target `union(nip65(account), fallback(inbox(dvm), dvmReadRelays))` and the `kind:5` deletions `union(nip65(account), inbox(dvms))`.
- Package manifests go to the account's NIP-37 private relays. A `kind:31234` and the `kind:5` retracting it target `fallback(private(account), nip65(account))`, one set and never both, so a public relay never learns that a package exists or how large it is. `cancelPackage` therefore signs two deletions instead of one, the requests keeping their own so the DVMs still see them. Manifests are read from the private relays and the NIP-65 ones alike.
- The account's `kind:10013` is read from the NDK cache only, never from a relay. Fetch it like its NIP-65, at login: without it, manifests are read from the NIP-65 relays only, which stays correct but misses another device's private ones.
- `schedule` and `schedulePackage` no longer throw when the account's NIP-65 or a DVM's relay list cannot be read right now; the requests are queued and delivered once the lists resolve. `dvmReadRelays` keeps its meaning, a fallback for a DVM whose NIP-65 lists no read relay. The relays carried in the encrypted payload are unchanged.

## 0.4.1

- Widen the `ndk` constraint to `>=0.9.0 <0.11.0` so the 0.10.x line resolves.
- Require `broadcast_queue_shim_for_ndk: ^0.5.1` and, for tests, `nostr_scheduler_dvm: ^0.2.2`, the versions that allow `ndk` 0.10.x too.

## 0.4.0

- **Breaking**: require `ndk: ^0.9.0` and `broadcast_queue_shim_for_ndk: ^0.5.0`. `ndk` 0.9.0 is a breaking release, so host apps have to move with it. No source change was needed on this side.
- Update dev dependencies (`nostr_scheduler_dvm: ^0.2.0`, `test: ^1.31.2`).

## 0.3.0

- Support redundant scheduling across multiple Scheduler DVMs (#1). **Breaking**: `schedule` now takes a list of DVM pubkeys, `schedule(event, [dvmA, dvmB])`, and sends one `kind:5905` request per DVM, all sharing the same `job_id` and the exact same payload: every `kind:5905` with the same `job_id` schedules the same event at the same time. Publication stays deterministic because relays deduplicate the signed target event by ID. A single-DVM schedule is `schedule(event, [dvm])`.
- **Breaking**: `ScheduledJob` now models one logical job with one `ScheduledJobRequest` per DVM in `requests`. `dvmPubkey`, `requestEventId`, and the mutable `status`/`lastMessage` fields moved to the request level. The job exposes `dvmPubkeys`, `requestEventIds`, and computed `status`/`lastMessage` aggregated across requests (most advanced wins: `published` > `scheduled` > `pending` > `failed` > `error` > `cancelled`, see `JobStatus.aggregate`). `copyWith` was removed.
- **Breaking**: `StatusUpdate` gains a required `dvmPubkey` identifying the reporting DVM; `status` is that DVM's request status.
- **Breaking**: `SchedulePackageItem` takes `dvmPubkeys` (a list) instead of `dvmPubkey`, so a package item can fan out to several DVMs too.
- `cancel(jobId)` tags every `kind:5905` request of the job in one `kind:5` deletion, cancelling all its DVMs at once.
- Feedbacks are attributed to a request by the `kind:7000` signature pubkey. A feedback signed by a pubkey that is not one of the job's DVMs is ignored.
- Feedbacks cached before their request is known (multi-device sync, rebuild) are applied once the request appears.
- Stop passing explicit NDK subscription ids: NDK generates unique ids, avoiding collisions through the process-wide NDK global state when several instances subscribe with the same id.
- Use direct NDK cache reads for rebuild lookups and feedback reconciliation instead of network-capable queries, removing query timeouts from these paths.
- Add `clearLocalAccountData({required String pubkey})` and `clearAllLocalData()`, matching the cleanup API of `broadcast_queue_shim_for_ndk`. Local-only and scoped. They also drop the account's scheduler events and matching `fetchedRanges` from the NDK cache, without which the next `resync` would rebuild everything.
- **Breaking**: the API is multi-account. Every method takes the account it acts for and resolves its signer through `ndk.accounts`; the logged account is never used implicitly. `stopListening()` without a pubkey stops every account, and `jobsStream` and `schedulesStream` become methods.
- **Breaking**: `ScheduledJob`, `ScheduledPackage`, `StatusUpdate` and `SyncState` carry a required `pubkey`.
- Split local data in two tiers. Raw holds definitive facts: the signed events in the NDK cache, plus `decrypted_payloads` and `tombstones`, keyed by event id and carrying no account. Computed holds the projections, tagged with their account, and is dropped and recomputed on every schema change, so bumps need no migration script.
- Recompute projections from raw instead of from `decrypted_payloads`, lazily and per account, so the owner and the DVM pubkey come from the signed event rather than being guessed.
- Fix raw being incomplete: live subscriptions and the fallback branch of the range-optimised query never wrote to the NDK cache, and locally created events waited on a successful broadcast to reach it.
- Fix `resync` never reporting `SyncStatus.error`, `startListening` staying half-started after a failed setup, and the schedule streams leaking their store subscriptions.
- Bump the computed store schema to v4. Existing installs recompute automatically, per account, on first use.

## 0.2.3

- Relax the `ndk` constraint to `^0.8.4-dev.2` so compatible newer versions resolve.

## 0.2.2

- Prefix Sembast store names with `nostr_event_scheduler/` to avoid collisions on the host app's shared `Database`. Existing installs resync once.

## 0.2.1

- Bump package version to `0.2.1`.
- Update `ndk`, `sembast`, `lints`, and `test` dependency versions.

## 0.2.0

- Add scheduled package support via `kind:31234` manifests that group one or more Scheduler DVM `kind:5905` jobs.
- Add `schedulePackage`, `cancelPackage`, `listPackages`, `listSchedules`, and `schedulesStream`.
- Add `ScheduledPackage`, `SchedulePackageItem`, and `ScheduledItem` models.
- Broadcast Scheduler DVM requests to both the user's NIP-65 relays and the target DVM's read relays. `dvmReadRelays` can be supplied as a fallback when the DVM NIP-65 list is unavailable.
- Cancel scheduled packages with one multi-tag `kind:5` that references all linked `kind:5905` requests and the package manifest.
- Add integration coverage against `nostr_scheduler_dvm` to verify client/DVM interoperability.

## 0.1.1

- Fix `kind:5` sync to filter by `#k` tag (`5905`). Previously all user deletion events were fetched, which is unnecessary and potentially huge.
- Treat `kind:5` as a hard delete. Jobs are now removed from the local store when cancelled by the user, instead of being kept with `status: cancelled`. This prevents divergence between devices when a schedule is created and deleted while another device is offline.

## 0.1.0

- Initial version.
