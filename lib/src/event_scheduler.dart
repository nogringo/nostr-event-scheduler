import 'dart:async';
import 'dart:convert';
import 'dart:math';

import 'package:broadcast_queue_shim_for_ndk/broadcast_queue_shim_for_ndk.dart';
import 'package:ndk/ndk.dart';
import 'package:sembast/sembast.dart' as sembast;
import 'package:sync_engine_shim_for_ndk/sync_engine_shim_for_ndk.dart';

import 'kinds.dart';
import 'models/job_status.dart';
import 'models/schedule_package_item.dart';
import 'models/scheduled_item.dart';
import 'models/scheduled_job.dart';
import 'models/scheduled_job_request.dart';
import 'models/scheduled_package.dart';
import 'models/status_update.dart';
import 'models/sync_state.dart';
import 'scheduler_store.dart';

/// Local-first scheduler for Nostr events via Scheduler DVMs.
///
/// Every method is scoped to an explicit account [pubkey], so a host may drive
/// several accounts against a single instance. The account must be loaded in
/// [Ndk.accounts]; the logged account is never used implicitly.
///
/// Local data is split in two tiers. Raw holds definitive facts: the signed
/// events, kept in the NDK cache, plus their decrypted payloads and deletion
/// tombstones, kept by the scheduler. Computed holds the projections rebuilt
/// from raw, dropped and recomputed whenever their schema changes. Rebuilding
/// therefore reads the NDK cache, and the host must give [Ndk] a persistent
/// [CacheManager] for the scheduler to survive a restart.
class EventScheduler {
  /// How long after its schedule a published job still waits for the DVMs that
  /// have not reported: long enough for one that was offline.
  static const _lateFeedbackWindow = Duration(days: 1);

  final Ndk _ndk;
  final OfflineBroadcast _broadcast;
  final SyncEngine _syncEngine;
  final SchedulerStore _store;

  final Map<String, _AccountSync> _sync = {};
  final Map<String, _AccountDeclaration> _declarations = {};
  final Map<String, Timer> _feedbackTimers = {};
  final Set<Future<void>> _liveUpdates = {};
  final Map<String, Future<void>> _declareLocks = {};
  final Map<String, Future<void>> _building = {};
  final Map<String, Future<void>> _replaying = {};

  final _statusController = StreamController<StatusUpdate>.broadcast();
  final _syncController = StreamController<SyncState>.broadcast();

  bool _disposed = false;

  /// Creates a new [EventScheduler].
  ///
  /// The caller must provide a started [OfflineBroadcast] instance. It must be
  /// able to resolve relay lists, so build it with [OfflineBroadcast.withNdk]
  /// or pass a `relayListFn`: the scheduler targets NIP-65 relay lists rather
  /// than fixed URLs.
  ///
  /// The [SyncEngine] must be started too. It is caller-owned and may be
  /// shared with the rest of the app: the scheduler declares its own requests
  /// and only ever forgets those. Disposing the engine, or clearing everything
  /// it persisted, is the caller's call.
  ///
  /// Relay lists need nothing from the caller either way: [OfflineBroadcast]
  /// resolves them to write, and the [SyncEngine] to read, following an
  /// account that moves its NIP-65 or NIP-37 relays.
  EventScheduler({
    required this._ndk,
    required this._broadcast,
    required this._syncEngine,
    required sembast.Database db,
  }) : _store = SchedulerStore(db);

  // --------------------------------------------------------------------------
  // Streams
  // --------------------------------------------------------------------------

  /// DVM feedbacks for every account being listened to.
  Stream<StatusUpdate> get statusUpdates => _statusController.stream;

  /// Sync progress for every account being listened to.
  Stream<SyncState> get syncState => _syncController.stream;

  // --------------------------------------------------------------------------
  // Network control
  // --------------------------------------------------------------------------

  /// Starts listening to the network for [pubkey], for multi-device sync and
  /// DVM feedbacks. Triggers an initial [resync].
  ///
  /// Each listened account costs its own relay subscriptions, so only start
  /// the accounts whose schedules are actually in use.
  Future<void> startListening({required String pubkey}) async {
    if (_sync.containsKey(pubkey)) return;
    if (!_ndk.accounts.hasAccount(pubkey)) {
      throw StateError('No account loaded for $pubkey');
    }

    final state = _AccountSync(_ndk, _onRawEvent);
    _sync[pubkey] = state;

    try {
      await _ensureBuilt(pubkey);

      await _holdSync(pubkey);
      state.syncHeld = true;

      await _followOwnEvents(pubkey);
      await _followPrivateManifests(pubkey);
    } catch (_) {
      // Never leave a half-started account registered: the guard above would
      // then make every retry a no-op.
      await stopListening(pubkey: pubkey);
      rethrow;
    }

    _scheduleFeedbackUpdate(pubkey);
    await resync(pubkey: pubkey);
  }

  /// Stops the network subscriptions of [pubkey], or of every account when it
  /// is omitted. The scheduler remains fully usable offline.
  Future<void> stopListening({String? pubkey}) async {
    if (pubkey == null) {
      for (final key in _sync.keys.toList()) {
        await stopListening(pubkey: key);
      }
      return;
    }

    final state = _sync.remove(pubkey);
    if (state == null) return;

    _feedbackTimers.remove(pubkey)?.cancel();
    await state.dispose();
    if (state.syncHeld) await _releaseSync(pubkey);
  }

  /// Forces a manual resync of [pubkey]'s schedule requests, deletions, and
  /// feedbacks.
  ///
  /// This is the pull to refresh gesture: the sync engine goes to the relays
  /// however fresh its coverage is, where it otherwise revisits on its own.
  /// A failure is reported on [syncState] rather than thrown: losing the
  /// network is expected, and the local state stays usable.
  Future<void> resync({required String pubkey}) async {
    try {
      await _ensureBuilt(pubkey);
      await _holdSync(pubkey);
    } catch (e) {
      _emitSyncError(pubkey, e);
      return;
    }

    try {
      final declared = _declarations[pubkey]?.requests.toList() ?? [];
      for (final request in declared) {
        await _syncEngine.refresh(request.handle);
      }
      await _replay(pubkey);
      _emitSyncState(pubkey);
    } catch (e) {
      _emitSyncError(pubkey, e);
    } finally {
      await _releaseSync(pubkey);
    }
  }

  // --------------------------------------------------------------------------
  // Local data management
  // --------------------------------------------------------------------------

  /// Decrypts [pubkey]'s events left queued while its signer was unavailable.
  Future<void> decryptPending({required String pubkey}) async {
    _requireSigner(pubkey);

    final pendingIds = await _store.listPendingDecryption(pubkey);
    if (pendingIds.isEmpty) return;

    for (final event in await _ndk.config.cache.loadEvents(ids: pendingIds)) {
      await _onRawEvent(event);
    }
  }

  /// Removes every local trace of [pubkey]: its projections, the decrypted
  /// payloads and tombstones derived from its events, its scheduler events in
  /// the NDK cache, and the sync coverage that would keep them from being
  /// fetched again.
  ///
  /// Listening for [pubkey] is stopped first. This is a local reset, not a
  /// protocol-level forget: the requests still live on the relays, so an
  /// account whose signer is still loaded rebuilds them on its next [resync].
  /// Use [cancel] to actually retract a schedule. The `dvmReadRelays` given to
  /// [schedule] are lost for good, so cancel first the jobs of a DVM reachable
  /// only through them.
  ///
  /// The account's kind:5 deletions are left in the NDK cache: they are
  /// generic and dropping them would resurrect cancelled jobs.
  Future<void> clearLocalAccountData({required String pubkey}) async {
    await stopListening(pubkey: pubkey);

    final jobIds = (await _store.listJobs(pubkey)).map((j) => j.jobId).toSet();
    final eventIds = <String>{};

    for (final event in await _ndk.config.cache.loadEvents(
      pubKeys: [pubkey],
      kinds: [kindScheduleRequest, kindPackageManifest],
    )) {
      eventIds.add(event.id);
      final payload = await _store.getDecryptedPayload(event.id);
      final jobId = payload == null ? null : _jobIdOf(payload);
      if (jobId != null) jobIds.add(jobId);
    }

    // Cancelled requests are hidden from loadEvents by the cache visibility
    // rules, so their ids are recovered from the deletions that hid them.
    for (final deletion in await _ndk.config.cache.loadEvents(
      pubKeys: [pubkey],
      kinds: [kindDeletion],
    )) {
      eventIds.addAll(deletion.getTags('e'));
    }

    final feedbackIds = jobIds.isEmpty
        ? <String>[]
        : (await _ndk.config.cache.loadEvents(
            kinds: [kindFeedback],
            tags: {'r': jobIds.toList()},
          )).map((e) => e.id).toList();
    eventIds.addAll(feedbackIds);

    await _store.clearRaw(eventIds);
    await _store.clearComputed(pubkey);

    await _ndk.config.cache.removeEvents(
      pubKeys: [pubkey],
      kinds: [kindScheduleRequest, kindPackageManifest],
    );
    if (feedbackIds.isNotEmpty) {
      await _ndk.config.cache.removeEvents(ids: feedbackIds);
    }
    await _forgetCoverage(pubkey, jobIds.toList());
  }

  /// Removes every local trace of every account, unattributed records
  /// included. See [clearLocalAccountData] for what a local reset does and
  /// does not guarantee.
  ///
  /// Only the scheduler's own sync coverage is forgotten: the engine is shared,
  /// so wiping everything it persisted is the caller's call.
  Future<void> clearAllLocalData() async {
    final pubkeys = {
      ..._sync.keys,
      ..._ndk.accounts.accounts.keys,
      ...await _store.listKnownPubkeys(),
    };
    final jobIdsByPubkey = {
      for (final pubkey in pubkeys)
        pubkey: (await _store.listJobs(pubkey)).map((j) => j.jobId).toList(),
    };

    await stopListening();
    await _store.clearAll();

    await _ndk.config.cache.removeEvents(
      kinds: [kindScheduleRequest, kindPackageManifest, kindFeedback],
    );
    for (final entry in jobIdsByPubkey.entries) {
      await _forgetCoverage(entry.key, entry.value);
    }
  }

  // --------------------------------------------------------------------------
  // CRUD
  // --------------------------------------------------------------------------

  /// Schedules an event to be published later by one or more Scheduler DVMs,
  /// on behalf of [pubkey].
  ///
  /// Every DVM in [dvmPubkeys] receives its own kind:5905 request carrying
  /// the same job_id and payload, so publishing does not depend on a single
  /// DVM's uptime or policy. Publication stays deterministic because all
  /// DVMs publish the same already-signed [event]; relays deduplicate it by
  /// ID.
  ///
  /// [relays] specifies where the DVMs should publish (payload). If omitted,
  /// falls back to the account's NIP-65 write relays.
  ///
  /// The kind:5905 requests are broadcast via the [OfflineBroadcast] shim to
  /// all the account's NIP-65 relays (read + write) plus each DVM's read
  /// relays. Both are described as a [UrlSet] and resolved by the shim's
  /// worker, so a DVM whose relay list cannot be read right now delays
  /// delivery instead of failing the call.
  ///
  /// [dvmReadRelays] stands in for a DVM whose NIP-65 resolves to no relay: the
  /// request is sent there, then its deletion, and the DVM's feedbacks are read
  /// there. It is remembered on this device only, since no event carries it.
  Future<ScheduledJob> schedule(
    Nip01Event event,
    List<String> dvmPubkeys, {
    required String pubkey,
    DateTime? at,
    List<String>? relays,
    List<String>? dvmReadRelays,
  }) async {
    await _ensureBuilt(pubkey);

    final created = await _createJob(
      event,
      dvmPubkeys,
      pubkey: pubkey,
      at: at,
      relays: relays,
      dvmReadRelays: dvmReadRelays,
    );

    for (final request in created.requests) {
      await _saveRequest(request, created.payload);
    }
    await _store.putJob(created.job);

    await Future.wait([
      for (final request in created.requests)
        _broadcast.broadcast(
          request.event,
          relaySet: request.relaySet,
          pubkey: pubkey,
        ),
    ]);
    _scheduleFeedbackUpdate(pubkey);

    return created.job;
  }

  /// Schedules multiple events as one logical package on behalf of [pubkey].
  Future<ScheduledPackage> schedulePackage(
    List<SchedulePackageItem> items, {
    required String content,
    required String pubkey,
  }) async {
    if (items.isEmpty) {
      throw ArgumentError('Package must contain at least one job');
    }
    await _ensureBuilt(pubkey);

    final signer = _requireSigner(pubkey);

    final created = <_CreatedJob>[];
    for (final item in items) {
      created.add(
        await _createJob(
          item.event,
          item.dvmPubkeys,
          pubkey: pubkey,
          at: item.at,
          relays: item.relays,
          dvmReadRelays: item.dvmReadRelays,
        ),
      );
    }
    final requestEvents = created.expand((job) => job.requests).toList();

    final packageId = _generateJobId();
    final encrypted = await signer.encryptNip44(
      plaintext: content,
      recipientPubKey: pubkey,
    );
    if (encrypted == null) {
      throw StateError('Failed to encrypt package content');
    }

    final manifest = Nip01Event(
      pubKey: pubkey,
      kind: kindPackageManifest,
      tags: [
        ['d', packageId],
        ['k', '$kindScheduleRequest'],
        ...requestEvents.map((request) => ['e', request.event.id]),
      ],
      content: encrypted,
      createdAt: DateTime.now().millisecondsSinceEpoch ~/ 1000,
    );
    final signedManifest = await signer.sign(manifest);

    final now = DateTime.now().millisecondsSinceEpoch ~/ 1000;
    final package = ScheduledPackage(
      pubkey: pubkey,
      packageId: packageId,
      manifestEventId: signedManifest.id,
      content: content,
      requestEventIds: requestEvents
          .map((request) => request.event.id)
          .toList(),
      jobs: created.map((result) => result.job).toList(),
      createdAt: now,
      updatedAt: now,
    );

    for (final result in created) {
      for (final request in result.requests) {
        await _saveRequest(request, result.payload);
      }
      await _store.putJob(result.job);
    }
    await _saveRaw(signedManifest, content);
    await _store.putPackage(package);

    await Future.wait([
      for (final request in requestEvents)
        _broadcast.broadcast(
          request.event,
          relaySet: request.relaySet,
          pubkey: pubkey,
        ),
      _broadcast.broadcast(
        signedManifest,
        relaySet: _manifestRelaySet(pubkey),
        pubkey: pubkey,
      ),
    ]);

    _scheduleFeedbackUpdate(pubkey);

    return package;
  }

  /// Cancels a scheduled job of [pubkey] by broadcasting a kind:5 deletion.
  ///
  /// One deletion tags every kind:5905 request of the job, so all its DVMs
  /// are cancelled at once.
  Future<void> cancel(String jobId, {required String pubkey}) async {
    await _ensureBuilt(pubkey);

    final job = await _store.getJob(jobId);
    if (job == null || job.pubkey != pubkey) {
      throw ArgumentError('Job not found for $pubkey: $jobId');
    }

    final signedDeletion = await _signDeletion(
      pubkey: pubkey,
      eventIds: job.requestEventIds,
      kinds: const [kindScheduleRequest],
      content: 'cancel',
      dvmPubkeys: job.dvmPubkeys,
    );

    await _broadcast.broadcast(
      signedDeletion,
      relaySet: await _deletionRelaySet(pubkey, {
        for (final request in job.requests)
          request.requestEventId: request.dvmPubkey,
      }),
      pubkey: pubkey,
    );

    for (final requestEventId in job.requestEventIds) {
      await _store.putTombstone(
        requestEventId,
        deletionEventId: signedDeletion.id,
      );
    }
    await _store.removeJob(job.jobId);
  }

  /// Cancels a scheduled package of [pubkey] and all Scheduler DVM jobs it
  /// links.
  Future<void> cancelPackage(String packageId, {required String pubkey}) async {
    await _ensureBuilt(pubkey);

    final package = await _store.getPackage(packageId);
    if (package == null || package.pubkey != pubkey) {
      throw ArgumentError('Package not found for $pubkey: $packageId');
    }

    // Two deletions rather than one: the DVMs must see the requests retracted
    // on their inbox relays, where a deletion tagging them all would reveal the
    // package and its size.
    if (package.requestEventIds.isNotEmpty) {
      final requests = {
        for (final requestEventId in package.requestEventIds)
          requestEventId:
              await _dvmPubkeyForRequestEventId(pubkey, requestEventId) ?? '',
      };
      final requestDeletion = await _signDeletion(
        pubkey: pubkey,
        eventIds: package.requestEventIds,
        kinds: const [kindScheduleRequest],
        content: 'cancel package',
        dvmPubkeys: requests.values,
      );
      await _broadcast.broadcast(
        requestDeletion,
        relaySet: await _deletionRelaySet(pubkey, requests),
        pubkey: pubkey,
      );

      for (final requestEventId in package.requestEventIds) {
        await _store.putTombstone(
          requestEventId,
          deletionEventId: requestDeletion.id,
        );
        await _removeRequestFromJobs(requestEventId, pubkey);
      }
    }

    final manifestDeletion = await _signDeletion(
      pubkey: pubkey,
      eventIds: [package.manifestEventId],
      kinds: const [kindPackageManifest],
      content: 'cancel package',
    );
    await _broadcast.broadcast(
      manifestDeletion,
      relaySet: _manifestRelaySet(pubkey),
      pubkey: pubkey,
    );

    await _store.putTombstone(
      package.manifestEventId,
      deletionEventId: manifestDeletion.id,
    );
    await _store.removePackage(package.packageId);
  }

  /// Deletes settled jobs of [pubkey] from the relays, to clear its history.
  ///
  /// Unlike [cancel], this never stops a publication: every job must have
  /// settled, or nothing is deleted. Its DVMs are left out of the deletion,
  /// since a DVM asked to cancel a request it already settled answers with an
  /// error feedback. Only a DVM whose request is still open, the job having
  /// been published through another one, is told to drop it.
  ///
  /// Jobs linked by a package are deleted with [deletePackages].
  Future<void> deleteJobs(
    Iterable<String> jobIds, {
    required String pubkey,
  }) async {
    final ids = {...jobIds};
    if (ids.isEmpty) return;
    await _ensureBuilt(pubkey);

    final packagedRequestIds = {
      for (final package in await _store.listPackages(pubkey))
        ...package.requestEventIds,
    };
    final jobs = <ScheduledJob>[];
    for (final jobId in ids) {
      final job = await _store.getJob(jobId);
      if (job == null || job.pubkey != pubkey) {
        throw ArgumentError('Job not found for $pubkey: $jobId');
      }
      if (!job.status.isFinal) {
        throw ArgumentError('Job $jobId has not settled: ${job.status.name}');
      }
      if (job.requestEventIds.any(packagedRequestIds.contains)) {
        throw ArgumentError('Job $jobId belongs to a package');
      }
      jobs.add(job);
    }

    final settled = <String, String>{};
    final open = <String, String>{};
    for (final request in jobs.expand((job) => job.requests)) {
      final target = request.status.isFinal ? settled : open;
      target[request.requestEventId] = request.dvmPubkey;
    }
    await _retractRequests(pubkey, settled, notifyDvms: false);
    await _retractRequests(pubkey, open, notifyDvms: true);

    for (final job in jobs) {
      await _store.removeJob(job.jobId);
    }
    _scheduleFeedbackUpdate(pubkey);
  }

  /// Deletes settled packages of [pubkey] from the relays: their manifests
  /// and every kind:5905 they link, as [deleteJobs] does for a job.
  ///
  /// A request whose job is unknown here, its payload not decrypted yet, is
  /// deleted without telling its DVM, so a deletion never cancels a job that
  /// may still publish.
  Future<void> deletePackages(
    Iterable<String> packageIds, {
    required String pubkey,
  }) async {
    final ids = {...packageIds};
    if (ids.isEmpty) return;
    await _ensureBuilt(pubkey);

    final packages = <ScheduledPackage>[];
    for (final packageId in ids) {
      final package = await _store.getPackage(packageId);
      if (package == null || package.pubkey != pubkey) {
        throw ArgumentError('Package not found for $pubkey: $packageId');
      }
      final open = package.jobs.where((j) => !j.status.isFinal).firstOrNull;
      if (open != null) {
        throw ArgumentError(
          'Package $packageId has a job that has not settled: ${open.jobId}',
        );
      }
      packages.add(package);
    }

    final settled = <String, String>{};
    final open = <String, String>{};
    for (final package in packages) {
      for (final requestEventId in package.requestEventIds) {
        final request = package.jobs
            .map((job) => job.requestForEventId(requestEventId))
            .nonNulls
            .firstOrNull;
        if (request != null) {
          final target = request.status.isFinal ? settled : open;
          target[requestEventId] = request.dvmPubkey;
        } else if (!await _store.isTombstoned(requestEventId)) {
          settled[requestEventId] =
              await _dvmPubkeyForRequestEventId(pubkey, requestEventId) ?? '';
        }
      }
    }
    await _retractRequests(pubkey, settled, notifyDvms: false);
    await _retractRequests(pubkey, open, notifyDvms: true);
    for (final requestEventId in [...settled.keys, ...open.keys]) {
      await _removeRequestFromJobs(requestEventId, pubkey);
    }

    final manifestDeletion = await _signDeletion(
      pubkey: pubkey,
      eventIds: packages.map((package) => package.manifestEventId),
      kinds: const [kindPackageManifest],
      content: 'delete package',
    );
    await _broadcast.broadcast(
      manifestDeletion,
      relaySet: _manifestRelaySet(pubkey),
      pubkey: pubkey,
    );
    for (final package in packages) {
      await _store.putTombstone(
        package.manifestEventId,
        deletionEventId: manifestDeletion.id,
      );
      await _store.removePackage(package.packageId);
    }
  }

  /// Lists [pubkey]'s scheduled packages from the local computed store.
  Future<List<ScheduledPackage>> listPackages({required String pubkey}) async {
    await _ensureBuilt(pubkey);
    return _store.listPackages(pubkey);
  }

  /// Lists [pubkey]'s scheduled jobs from the local computed store.
  Future<List<ScheduledJob>> listJobs({required String pubkey}) async {
    await _ensureBuilt(pubkey);
    return _store.listJobs(pubkey);
  }

  /// Live stream of [pubkey]'s scheduled jobs.
  Stream<List<ScheduledJob>> jobsStream({required String pubkey}) {
    return _rebuiltFirst(pubkey, () => _store.watchJobs(pubkey));
  }

  /// Lists [pubkey]'s logical schedules.
  ///
  /// Standalone jobs are returned as one item each. Jobs linked by a scheduled
  /// package manifest are returned as a single package item.
  Future<List<ScheduledItem>> listSchedules({required String pubkey}) async {
    await _ensureBuilt(pubkey);
    return _store.listSchedules(pubkey);
  }

  /// Live stream of [pubkey]'s logical schedules.
  Stream<List<ScheduledItem>> schedulesStream({required String pubkey}) {
    late StreamController<List<ScheduledItem>> controller;
    StreamSubscription<List<ScheduledJob>>? jobsSub;
    StreamSubscription<List<ScheduledPackage>>? packagesSub;

    Future<void> emit() async {
      if (!controller.isClosed) {
        controller.add(await _store.listSchedules(pubkey));
      }
    }

    controller = StreamController<List<ScheduledItem>>.broadcast(
      onListen: () async {
        await _ensureBuilt(pubkey);
        if (!controller.hasListener) return;
        jobsSub = _store.watchJobs(pubkey).listen((_) => emit());
        packagesSub = _store.watchPackages(pubkey).listen((_) => emit());
        await emit();
      },
      onCancel: () async {
        await jobsSub?.cancel();
        await packagesSub?.cancel();
        jobsSub = null;
        packagesSub = null;
      },
    );
    return controller.stream;
  }

  // --------------------------------------------------------------------------
  // Lifecycle
  // --------------------------------------------------------------------------

  /// Disposes all resources. The sync engine is caller-owned and outlives this.
  Future<void> dispose() async {
    _disposed = true;
    await stopListening();

    for (final timer in _feedbackTimers.values) {
      timer.cancel();
    }
    _feedbackTimers.clear();
    // An update past its timer still reads the store, which the caller is free
    // to close once this returns.
    await Future.wait([
      for (final update in _liveUpdates.toList()) update.catchError((_) {}),
    ]);

    // A resync still in flight holds declarations of its own.
    for (final declaration in _declarations.values.toList()) {
      await declaration.dispose(_syncEngine);
    }
    _declarations.clear();
    _declareLocks.clear();

    await _statusController.close();
    await _syncController.close();
  }

  // --------------------------------------------------------------------------
  // Internals - Accounts
  // --------------------------------------------------------------------------

  EventSigner? _signerOrNull(String pubkey) =>
      _ndk.accounts.accounts[pubkey]?.signer;

  EventSigner _requireSigner(String pubkey) {
    final signer = _signerOrNull(pubkey);
    if (signer == null) throw StateError('No account loaded for $pubkey');
    if (!signer.canSign()) throw StateError('Account $pubkey cannot sign');
    return signer;
  }

  // --------------------------------------------------------------------------
  // Internals - Computed projections
  // --------------------------------------------------------------------------

  /// Rebuilds [pubkey]'s projections from raw when their schema changed.
  ///
  /// Concurrent callers share the same rebuild.
  Future<void> _ensureBuilt(String pubkey) {
    final running = _building[pubkey];
    if (running != null) return running;

    final future = _rebuildIfNeeded(pubkey);
    _building[pubkey] = future;
    return future.whenComplete(() => _building.remove(pubkey));
  }

  Future<void> _rebuildIfNeeded(String pubkey) async {
    if (!await _store.needsRebuild(pubkey)) return;

    await _store.clearComputed(pubkey);
    await _replayFromCache(pubkey);
    await _store.markBuilt(pubkey);
  }

  /// Serializes [pubkey]'s replays: two passes walking the same cache would
  /// race on the projections they both rebuild.
  Future<void> _replay(String pubkey) {
    final pass = (_replaying[pubkey] ?? Future<void>.value()).then(
      (_) => _replayFromCache(pubkey),
    );
    _replaying[pubkey] = pass.then((_) {}, onError: (_) {});
    return pass;
  }

  /// Rebuilds [pubkey]'s projections from the events sitting in the NDK cache.
  ///
  /// The sync engine hands back handles, never events, so what it lands in the
  /// cache only reaches the projections through here.
  Future<void> _replayFromCache(String pubkey) async {
    final requests = await _ndk.config.cache.loadEvents(
      pubKeys: [pubkey],
      kinds: [kindScheduleRequest],
    );
    requests.sort((a, b) => a.createdAt.compareTo(b.createdAt));
    for (final event in requests) {
      await _onRawEvent(event);
    }

    // Manifests come second: they link the jobs the first pass just built.
    for (final event in await _ndk.config.cache.loadEvents(
      pubKeys: [pubkey],
      kinds: [kindPackageManifest],
    )) {
      await _onRawEvent(event);
    }

    // Deletions last, so a cancellation landing in the same pass as the
    // request it retracts still wins.
    for (final event in await _ndk.config.cache.loadEvents(
      pubKeys: [pubkey],
      kinds: [kindDeletion],
    )) {
      await _onRawEvent(event);
    }

    final jobIds = (await _store.listJobs(pubkey)).map((j) => j.jobId).toList();
    if (jobIds.isEmpty) return;
    for (final event in await _ndk.config.cache.loadEvents(
      kinds: [kindFeedback],
      tags: {'r': jobIds},
    )) {
      await _onRawEvent(event);
    }
  }

  /// Defers [open] until [pubkey]'s projections are current.
  Stream<T> _rebuiltFirst<T>(String pubkey, Stream<T> Function() open) {
    late StreamController<T> controller;
    StreamSubscription<T>? sub;

    controller = StreamController<T>.broadcast(
      onListen: () async {
        await _ensureBuilt(pubkey);
        if (!controller.hasListener) return;
        sub = open().listen(controller.add);
      },
      onCancel: () async {
        await sub?.cancel();
        sub = null;
      },
    );
    return controller.stream;
  }

  // --------------------------------------------------------------------------
  // Internals - Network sync
  // --------------------------------------------------------------------------

  Filter _feedbackFilter(List<String> jobIds) {
    final filter = Filter(kinds: [kindFeedback]);
    filter.setTag('r', jobIds);
    return filter;
  }

  Filter _ownFilter(String pubkey) => Filter(
    authors: [pubkey],
    kinds: [kindScheduleRequest, kindPackageManifest, kindDeletion],
  );

  /// The manifest branch, read on the private relays. [_ownFilter] still reads
  /// kind:31234 on the NIP-65 relays, for the manifests written before the
  /// account had a kind:10013, or by a client without NIP-37.
  Filter _manifestFilter(String pubkey) =>
      Filter(authors: [pubkey], kinds: [kindPackageManifest, kindDeletion]);

  /// Serializes [pubkey]'s declarations: two of them racing would register the
  /// same request twice and leave a handle no release can match.
  Future<void> _declaring(String pubkey, Future<void> Function() body) {
    final pass = (_declareLocks[pubkey] ?? Future<void>.value()).then(
      (_) => body(),
    );
    _declareLocks[pubkey] = pass.then((_) {}, onError: (_) {});
    return pass;
  }

  /// Declares [pubkey]'s sync requests and takes a hold on them. Cheap to call
  /// again: the engine hands the same handles back.
  Future<void> _holdSync(String pubkey) =>
      _declaring(pubkey, () => _holdSyncNow(pubkey));

  Future<void> _holdSyncNow(String pubkey) async {
    final declaration = _declarations.putIfAbsent(
      pubkey,
      _AccountDeclaration.new,
    );
    declaration.holders++;

    declaration.own ??= _register(
      pubkey,
      SyncRequest(
        filters: [_ownFilter(pubkey)],
        relays: _orBootstrap(UrlSet.outbox(pubkey)),
        authPubkey: pubkey,
      ),
      onSynced: () => _runLiveUpdate(_followOwnEvents(pubkey)),
    );
    declaration.manifests ??= _register(
      pubkey,
      SyncRequest(
        filters: [_manifestFilter(pubkey)],
        relays: UrlSet.private(pubkey),
        authPubkey: pubkey,
      ),
      onSynced: () => _runLiveUpdate(_followPrivateManifests(pubkey)),
    );
    await _declareFeedbackNow(pubkey);
  }

  Future<void> _releaseSync(String pubkey) =>
      _declaring(pubkey, () => _releaseSyncNow(pubkey));

  Future<void> _releaseSyncNow(String pubkey) async {
    final declaration = _declarations[pubkey];
    if (declaration == null) return;

    declaration.holders--;
    if (declaration.holders > 0) return;

    _declarations.remove(pubkey);
    await declaration.dispose(_syncEngine);
  }

  /// Declares one feedback request per job of [pubkey] still awaiting a
  /// feedback, and releases the others. The job ids are part of what identifies
  /// a request, so one request per job keeps each coverage as jobs come and go.
  Future<void> _declareFeedbackNow(String pubkey) async {
    final jobs = await _jobsAwaitingFeedback(pubkey);
    final dvmReadRelays = await _store.getDvmReadRelays(
      jobs.expand((job) => job.requestEventIds),
    );
    final declaration = _declarations[pubkey];
    if (declaration == null) return;

    final wanted = {for (final job in jobs) _feedbackKey(job): job};
    for (final key in declaration.feedback.keys.toList()) {
      if (wanted.containsKey(key)) continue;
      await declaration.feedback.remove(key)!.dispose(_syncEngine);
    }
    for (final MapEntry(:key, value: job) in wanted.entries) {
      declaration.feedback[key] ??= _register(
        pubkey,
        SyncRequest(
          filters: [
            _feedbackFilter([job.jobId]),
          ],
          relays: _feedbackRelaySet(job, dvmReadRelays),
          authPubkey: pubkey,
        ),
        onSynced: () => _followResolvedRelays(pubkey),
        // One DVM without a resolvable list fails the request for all of them.
        onFailed: () => _followResolvedRelays(pubkey),
      );
    }
  }

  /// A job's DVMs pick its relays, so a DVM joining it is a new request.
  String _feedbackKey(ScheduledJob job) =>
      '${job.jobId}|${(job.dvmPubkeys..sort()).join(',')}';

  /// [pubkey]'s jobs a DVM may still report on. A final status is the last
  /// feedback a DVM sends, so a job settled on every DVM is not followed. Nor
  /// is a published one past [_lateFeedbackWindow]: a DVM gone for good never
  /// sends its own.
  Future<List<ScheduledJob>> _jobsAwaitingFeedback(String pubkey) async {
    final lateFeedbackLimit =
        DateTime.now().subtract(_lateFeedbackWindow).millisecondsSinceEpoch ~/
        1000;
    final jobs = [
      for (final job in await _store.listJobs(pubkey))
        if (job.requests.any((r) => !r.status.isFinal) &&
            (job.status != JobStatus.published ||
                job.scheduleAt > lateFeedbackLimit))
          job,
    ];
    return jobs..sort((a, b) => a.jobId.compareTo(b.jobId));
  }

  _DeclaredRequest _register(
    String pubkey,
    SyncRequest request, {
    void Function()? onSynced,
    void Function()? onFailed,
  }) {
    final handle = _syncEngine.ensure(request);
    late final _DeclaredRequest declared;
    declared = _DeclaredRequest(
      handle: handle,
      request: request,
      subscription: _syncEngine.watchStatus(handle).listen((status) {
        _emitSyncState(pubkey);

        if (status.phase == SyncRequestPhase.synced) onSynced?.call();
        if (status.phase == SyncRequestPhase.failed) onFailed?.call();

        final progress = status.progress;
        if (progress == null || progress.eventCount == 0) return;
        if (identical(progress, declared.lastProgress)) return;
        declared.lastProgress = progress;
        unawaited(_replay(pubkey));
      }),
    );
    return declared;
  }

  Future<void> _forgetCoverage(String pubkey, Iterable<String> jobIds) async {
    await _syncEngine.forgetFilter(_ownFilter(pubkey), authPubkey: pubkey);
    await _syncEngine.forgetFilter(_manifestFilter(pubkey), authPubkey: pubkey);
    for (final jobId in jobIds) {
      await _syncEngine.forgetFilter(
        _feedbackFilter([jobId]),
        authPubkey: pubkey,
      );
    }
  }

  /// [set] as far as the NDK cache knows it, for the live subscriptions. The
  /// sync engine fetches the lists itself.
  Future<List<String>> _cachedUrls(UrlSet set) async =>
      switch (await resolveUrlSet(set, ndkUrlListFn(_ndk, offline: true))) {
        UrlsResolved(:final urls) => urls,
        UrlsUnavailable() => const [],
      };

  /// Where [job]'s DVMs publish their kind:7000: their own NIP-65 write relays,
  /// a feedback carrying no `p` tag to route on. A DVM without any is looked for
  /// on its [dvmReadRelays], keyed by request, and on the bootstrap relays:
  /// where it reads need not be where it writes.
  UrlSet _feedbackRelaySet(
    ScheduledJob job,
    Map<String, List<String>> dvmReadRelays,
  ) => UrlSet.union([
    for (final request in job.requests)
      UrlSet.fallback([
        UrlSet.outbox(request.dvmPubkey),
        UrlSet.explicit(
          _feedbackFallback(dvmReadRelays[request.requestEventId]),
        ),
      ]),
  ]);

  List<String> _feedbackFallback(List<String>? dvmReadRelays) => [
    ...?dvmReadRelays,
    ..._ndk.config.bootstrapRelays,
  ];

  /// The relays of [_feedbackRelaySet] for all [jobs], read from the NDK cache.
  /// A DVM whose list is not there yet is followed on its fallback meanwhile.
  Future<Set<String>> _cachedFeedbackRelays(List<ScheduledJob> jobs) async {
    final dvmReadRelays = await _store.getDvmReadRelays(
      jobs.expand((job) => job.requestEventIds),
    );
    final outboxes = <String, List<String>>{};
    final relays = <String>{};
    for (final request in jobs.expand((job) => job.requests)) {
      final outbox = outboxes[request.dvmPubkey] ??= await _cachedUrls(
        UrlSet.outbox(request.dvmPubkey),
      );
      relays.addAll(
        outbox.isNotEmpty
            ? outbox
            : _feedbackFallback(dvmReadRelays[request.requestEventId]),
      );
    }
    return relays;
  }

  UrlSet _orBootstrap(UrlSet set) =>
      UrlSet.fallback([set, UrlSet.explicit(_ndk.config.bootstrapRelays)]);

  AuthPolicy? _authOf(String pubkey) {
    final account = _ndk.accounts.accounts[pubkey];
    return account == null ? null : AuthPolicy.require(account);
  }

  void _emitSyncError(String pubkey, Object error) {
    _syncController.add(
      SyncState(
        pubkey: pubkey,
        status: SyncStatus.error,
        error: error.toString(),
      ),
    );
  }

  /// Reports [pubkey]'s sync state from the phases of its declared requests,
  /// so the engine's own passes surface too and not just a manual [resync].
  void _emitSyncState(String pubkey) {
    final declaration = _declarations[pubkey];
    if (declaration == null) return;

    final statuses = [
      for (final declared in declaration.requests)
        _syncEngine.status(declared.handle),
    ];
    if (statuses.isEmpty) return;

    final failed = statuses
        .where((s) => s.phase == SyncRequestPhase.failed)
        .firstOrNull;
    final SyncState state;
    if (failed != null) {
      state = SyncState(
        pubkey: pubkey,
        status: SyncStatus.error,
        error: (failed.lastError ?? 'sync failed').toString(),
      );
    } else if (statuses.any((s) => s.phase == SyncRequestPhase.syncing)) {
      state = SyncState(pubkey: pubkey, status: SyncStatus.syncing);
    } else if (statuses.every((s) => s.phase == SyncRequestPhase.synced)) {
      state = SyncState(
        pubkey: pubkey,
        status: SyncStatus.synced,
        lastSyncAt: DateTime.now(),
      );
    } else {
      return;
    }

    if (declaration.lastStatus == state.status &&
        declaration.lastError == state.error) {
      return;
    }
    declaration.lastStatus = state.status;
    declaration.lastError = state.error;
    _syncController.add(state);
  }

  // --------------------------------------------------------------------------
  // Internals - Event handling
  // --------------------------------------------------------------------------

  Future<void> _onRawEvent(Nip01Event event) async {
    switch (event.kind) {
      case kindScheduleRequest:
        await _onScheduleEvent(event);
      case kindPackageManifest:
        await _onPackageEvent(event);
      case kindFeedback:
        await _onFeedbackEvent(event);
      case kindDeletion:
        await _onDeletionEvent(event);
    }
  }

  Future<void> _onScheduleEvent(Nip01Event event) async {
    final payload = await _decryptedPayload(event, event.pubKey);
    if (payload == null) return;
    await _processSchedulePayload(event, payload);
  }

  Future<void> _onPackageEvent(Nip01Event event) async {
    final payload = await _decryptedPayload(event, event.pubKey);
    if (payload == null) return;
    await _processPackagePayload(event, payload);
  }

  /// A kind:7000 is signed by the DVM, so it is attributed to an account
  /// through the job its `r` tag points to.
  ///
  /// A feedback whose payload is already known was seen before, and replaying
  /// the cache must not notify a second time for it.
  Future<void> _onFeedbackEvent(Nip01Event event) async {
    final jobId = event.getFirstTag('r');
    if (jobId == null) return;

    final job = await _store.getJob(jobId);
    if (job == null) return;

    final known = await _store.getDecryptedPayload(event.id);
    final payload = known ?? await _decryptedPayload(event, job.pubkey);
    if (payload == null) return;
    await _processFeedbackPayload(
      event,
      payload,
      job: job,
      notify: known == null,
    );
  }

  Future<void> _onDeletionEvent(Nip01Event event) async {
    for (final requestEventId in event.getTags('e')) {
      await _store.putTombstone(requestEventId, deletionEventId: event.id);
      await _removeRequestFromJobs(requestEventId, event.pubKey);
      await _store.removePackageByManifestEventId(requestEventId);
    }
  }

  /// Removes the request identified by [requestEventId] from [pubkey]'s job.
  /// The job itself is removed once its last request is gone.
  Future<void> _removeRequestFromJobs(
    String requestEventId,
    String pubkey,
  ) async {
    final job = (await _store.listJobs(pubkey))
        .where((job) => job.requestForEventId(requestEventId) != null)
        .firstOrNull;
    if (job == null) return;

    job.requests.removeWhere((r) => r.requestEventId == requestEventId);
    if (job.requests.isEmpty) {
      await _store.removeJob(job.jobId);
    } else {
      job.updatedAt = DateTime.now().millisecondsSinceEpoch ~/ 1000;
      await _store.putJob(job);
    }
    _scheduleFeedbackUpdate(pubkey);
  }

  // --------------------------------------------------------------------------
  // Internals - Decryption
  // --------------------------------------------------------------------------

  /// The plaintext of [event] as seen by [pubkey], from raw when already
  /// known. Queues the event for [decryptPending] when no signer can read it.
  Future<String?> _decryptedPayload(Nip01Event event, String pubkey) async {
    final known = await _store.getDecryptedPayload(event.id);
    if (known != null) return known;

    final counterparty = _counterpartyOf(event);
    if (counterparty == null) return null;

    String? decrypted;
    final signer = _signerOrNull(pubkey);
    if (signer != null) {
      try {
        decrypted = await signer.decryptNip44(
          ciphertext: event.content,
          senderPubKey: counterparty,
        );
      } catch (_) {
        decrypted = null;
      }
    }

    if (decrypted == null) {
      await _store.addPendingDecryption(event.id, pubkey: pubkey);
      return null;
    }

    await _store.putDecryptedPayload(event.id, decrypted);
    await _store.removePendingDecryption(event.id);
    return decrypted;
  }

  /// The pubkey [event] was NIP-44 encrypted against. A feedback from a DVM
  /// written against the earlier spec names a throwaway key in
  /// `ephemeral-pubkey`; without that tag the DVM signed and encrypted it.
  String? _counterpartyOf(Nip01Event event) => switch (event.kind) {
    kindScheduleRequest => event.getFirstTag('p'),
    kindFeedback => event.getFirstTag('ephemeral-pubkey') ?? event.pubKey,
    kindPackageManifest => event.pubKey,
    _ => null,
  };

  // --------------------------------------------------------------------------
  // Internals - Payload processing
  // --------------------------------------------------------------------------

  Future<void> _processSchedulePayload(Nip01Event event, String payload) async {
    try {
      if (await _store.isTombstoned(event.id)) return;

      final json = jsonDecode(payload) as Map<String, dynamic>;
      final jobId = json['job_id'] as String;
      final signedEventMap = json['signed_event'] as Map<String, dynamic>;

      final now = DateTime.now().millisecondsSinceEpoch ~/ 1000;
      final request = ScheduledJobRequest(
        dvmPubkey: event.getFirstTag('p') ?? '',
        requestEventId: event.id,
        updatedAt: now,
      );

      // Requests sharing a job_id schedule the same event: merge them.
      final existing = await _store.getJob(jobId);
      ScheduledJob job;
      if (existing != null) {
        if (existing.requestForEventId(event.id) != null) return;
        existing.requests.add(request);
        existing.updatedAt = now;
        job = existing;
      } else {
        job = ScheduledJob(
          pubkey: event.pubKey,
          jobId: jobId,
          scheduleAt: json['schedule_at'] as int,
          targetEvent: _eventFromJson(signedEventMap),
          targetRelays: (json['relays'] as List<dynamic>)
              .map((e) => e as String)
              .toList(),
          requests: [request],
          createdAt: now,
          updatedAt: now,
        );
      }

      await _store.putJob(job);
      await _applyCachedFeedbacks(job);
      _scheduleFeedbackUpdate(job.pubkey);
    } catch (_) {
      // Invalid payload, ignore
    }
  }

  Future<void> _processPackagePayload(Nip01Event event, String content) async {
    try {
      if (await _store.isTombstoned(event.id)) return;

      final packageId = event.getFirstTag('d');
      if (packageId == null || packageId.isEmpty) return;
      if (event.getFirstTag('k') != '$kindScheduleRequest') return;

      final requestEventIds = event.getTags('e');
      if (requestEventIds.isEmpty) return;

      final existing = await _store.getPackage(packageId);
      if (existing != null && existing.manifestEventId == event.id) return;

      final now = DateTime.now().millisecondsSinceEpoch ~/ 1000;
      final jobs = (await _store.listJobs(event.pubKey))
          .where((job) => job.requestEventIds.any(requestEventIds.contains))
          .toList();

      await _store.putPackage(
        ScheduledPackage(
          pubkey: event.pubKey,
          packageId: packageId,
          manifestEventId: event.id,
          content: content,
          requestEventIds: requestEventIds,
          jobs: jobs,
          createdAt: now,
          updatedAt: now,
        ),
      );
    } catch (_) {
      // Invalid package manifest, ignore
    }
  }

  Future<void> _processFeedbackPayload(
    Nip01Event event,
    String payload, {
    required ScheduledJob job,
    bool notify = true,
  }) async {
    try {
      final json = jsonDecode(payload) as Map<String, dynamic>;
      final status = JobStatus.values.byName(json['status'] as String);
      final message = json['message'] as String?;

      // The kind:7000 is signed by the DVM, so its pubkey attributes the
      // feedback to one of the job's requests.
      final request = job.requestForDvm(event.pubKey);
      if (request == null) return;
      if (!request.isSupersededBy(event.createdAt, status)) return;

      request.status = status;
      request.lastMessage = message;
      request.feedbackAt = event.createdAt;
      request.updatedAt = DateTime.now().millisecondsSinceEpoch ~/ 1000;
      job.updatedAt = request.updatedAt;
      await _store.putJob(job);
      if (status.isFinal) _scheduleFeedbackUpdate(job.pubkey);

      if (notify) {
        _statusController.add(
          StatusUpdate(
            pubkey: job.pubkey,
            jobId: job.jobId,
            dvmPubkey: event.pubKey,
            status: status,
            message: message,
            receivedAt: DateTime.now(),
          ),
        );
      }
    } catch (_) {
      // Invalid payload, ignore
    }
  }

  /// Applies feedbacks already sitting in the NDK cache to [job].
  ///
  /// Covers requests learned after their feedback (multi-device sync or
  /// rebuild). Feedbacks are applied oldest first so every request converges
  /// to its latest known status.
  Future<void> _applyCachedFeedbacks(ScheduledJob job) async {
    final feedbacks = await _ndk.config.cache.loadEvents(
      kinds: [kindFeedback],
      tags: {
        'r': [job.jobId],
      },
    );
    if (feedbacks.isEmpty) return;

    feedbacks.sort((a, b) => a.createdAt.compareTo(b.createdAt));
    for (final feedback in feedbacks) {
      final payload = await _decryptedPayload(feedback, job.pubkey);
      if (payload == null) continue;
      await _processFeedbackPayload(feedback, payload, job: job, notify: false);
    }
  }

  // --------------------------------------------------------------------------
  // Internals - Live subscriptions
  // --------------------------------------------------------------------------

  /// Tracks [update] for [dispose] to wait for.
  void _runLiveUpdate(Future<void> update) {
    _liveUpdates.add(update);
    unawaited(update.whenComplete(() => _liveUpdates.remove(update)));
  }

  /// Follows what [pubkey]'s other devices publish on its NIP-65 write relays,
  /// or on the bootstrap relays until the NDK cache knows them.
  Future<void> _followOwnEvents(String pubkey) async {
    final state = _sync[pubkey];
    if (state == null) return;

    final outbox = await _cachedUrls(UrlSet.outbox(pubkey));
    await state.own.follow(
      [
        for (final kind in [
          kindScheduleRequest,
          kindPackageManifest,
          kindDeletion,
        ])
          Filter(authors: [pubkey], kinds: [kind]),
      ],
      relays: outbox.isNotEmpty ? outbox : _ndk.config.bootstrapRelays,
      auth: _authOf(pubkey),
    );
  }

  /// Only run on listening and after a pass that decrypted the list: reading
  /// it may otherwise prompt the signer.
  Future<void> _followPrivateManifests(String pubkey) async {
    final state = _sync[pubkey];
    if (state == null) return;

    await state.manifests.follow(
      [_manifestFilter(pubkey)],
      relays: await _cachedUrls(UrlSet.private(pubkey)),
      auth: _authOf(pubkey),
    );
  }

  /// A feedback landing while [dispose] runs must not arm a timer it already
  /// went past.
  void _scheduleFeedbackUpdate(String pubkey) {
    if (_disposed) return;
    _feedbackTimers[pubkey]?.cancel();
    _feedbackTimers[pubkey] = Timer(const Duration(milliseconds: 500), () {
      _feedbackTimers.remove(pubkey);
      _runLiveUpdate(_updateFeedbackTargets(pubkey));
    });
  }

  /// A pass of the sync engine may have fetched a DVM's relay list. Leaves a
  /// pending update alone: passes ending in a row would keep postponing it.
  void _followResolvedRelays(String pubkey) {
    if (!_sync.containsKey(pubkey)) return;
    if (_feedbackTimers.containsKey(pubkey)) return;
    _scheduleFeedbackUpdate(pubkey);
  }

  /// Retargets the live subscription and the sync requests following
  /// [pubkey]'s feedbacks after the jobs awaiting one, or the relays of their
  /// DVMs, changed.
  Future<void> _updateFeedbackTargets(String pubkey) =>
      _declaring(pubkey, () async {
        await _declareFeedbackNow(pubkey);
        await _followFeedbackNow(pubkey);
      });

  Future<void> _followFeedbackNow(String pubkey) async {
    final state = _sync[pubkey];
    if (state == null) return;

    final jobs = await _jobsAwaitingFeedback(pubkey);
    await state.feedback.follow(
      [
        if (jobs.isNotEmpty)
          _feedbackFilter([for (final job in jobs) job.jobId]),
      ],
      relays: await _cachedFeedbackRelays(jobs),
      auth: _authOf(pubkey),
    );
  }

  // --------------------------------------------------------------------------
  // Helpers
  // --------------------------------------------------------------------------

  /// Creates one job for [dvmPubkeys]: a single job_id and payload, one
  /// signed kind:5905 request per DVM.
  Future<_CreatedJob> _createJob(
    Nip01Event event,
    List<String> dvmPubkeys, {
    required String pubkey,
    DateTime? at,
    List<String>? relays,
    List<String>? dvmReadRelays,
  }) async {
    final signer = _requireSigner(pubkey);

    final dvms = {...dvmPubkeys}.toList();
    if (dvms.isEmpty) {
      throw ArgumentError('At least one DVM pubkey is required');
    }

    final jobId = _generateJobId();
    final scheduleAt =
        (at ?? DateTime.fromMillisecondsSinceEpoch(event.createdAt * 1000))
            .millisecondsSinceEpoch ~/
        1000;

    final targetRelays = await _targetRelays(pubkey, relays);
    if (targetRelays.isEmpty) {
      throw StateError('No target relays found for scheduled event');
    }

    final payload = jsonEncode({
      'job_id': jobId,
      'schedule_at': scheduleAt,
      'signed_event': _eventToJson(event),
      'relays': targetRelays,
    });

    final now = DateTime.now().millisecondsSinceEpoch ~/ 1000;
    final requests = <_CreatedJobRequest>[];
    for (final dvmPubkey in dvms) {
      final encrypted = await signer.encryptNip44(
        plaintext: payload,
        recipientPubKey: dvmPubkey,
      );
      if (encrypted == null) throw StateError('Failed to encrypt payload');

      final requestEvent = Nip01Event(
        pubKey: pubkey,
        kind: kindScheduleRequest,
        tags: [
          ['p', dvmPubkey],
          ['encrypted'],
        ],
        content: encrypted,
        createdAt: DateTime.now().millisecondsSinceEpoch ~/ 1000,
      );
      requests.add(
        _CreatedJobRequest(
          dvmPubkey: dvmPubkey,
          event: await signer.sign(requestEvent),
          relaySet: UrlSet.union([
            UrlSet.nip65(pubkey),
            _dvmInbox(dvmPubkey, dvmReadRelays ?? const []),
          ]),
          dvmReadRelays: dvmReadRelays ?? const [],
        ),
      );
    }

    final job = ScheduledJob(
      pubkey: pubkey,
      jobId: jobId,
      scheduleAt: scheduleAt,
      targetEvent: event,
      targetRelays: targetRelays,
      requests: [
        for (final request in requests)
          ScheduledJobRequest(
            dvmPubkey: request.dvmPubkey,
            requestEventId: request.event.id,
            updatedAt: now,
          ),
      ],
      createdAt: now,
      updatedAt: now,
    );

    return _CreatedJob(job: job, requests: requests, payload: payload);
  }

  Future<Nip01Event> _signDeletion({
    required String pubkey,
    required Iterable<String> eventIds,
    required List<int> kinds,
    required String content,
    Iterable<String> dvmPubkeys = const [],
  }) async {
    final signer = _requireSigner(pubkey);
    final deletion = Nip01Event(
      pubKey: pubkey,
      kind: kindDeletion,
      tags: [
        for (final eventId in eventIds) ['e', eventId],
        for (final kind in kinds) ['k', '$kind'],
        for (final dvmPubkey in {...dvmPubkeys})
          if (dvmPubkey.isNotEmpty) ['p', dvmPubkey],
      ],
      content: content,
      createdAt: DateTime.now().millisecondsSinceEpoch ~/ 1000,
    );
    final signed = await signer.sign(deletion);
    await _ndk.config.cache.saveEvent(signed);
    return signed;
  }

  /// Retracts the kind:5905 [requests], keyed by event id to their DVM, with
  /// one deletion that goes wherever they were sent. Only when [notifyDvms]
  /// does it name the DVMs, which then cancel: a DVM tagged in a deletion acts
  /// on every request of its own the deletion lists.
  Future<void> _retractRequests(
    String pubkey,
    Map<String, String> requests, {
    required bool notifyDvms,
  }) async {
    if (requests.isEmpty) return;

    final deletion = await _signDeletion(
      pubkey: pubkey,
      eventIds: requests.keys,
      kinds: const [kindScheduleRequest],
      content: 'delete',
      dvmPubkeys: notifyDvms ? requests.values : const [],
    );
    await _broadcast.broadcast(
      deletion,
      relaySet: await _deletionRelaySet(pubkey, requests),
      pubkey: pubkey,
    );
    for (final requestEventId in requests.keys) {
      await _store.putTombstone(requestEventId, deletionEventId: deletion.id);
    }
  }

  /// The relays come first: a replay may build the job as soon as its request
  /// is in the cache.
  Future<void> _saveRequest(_CreatedJobRequest request, String payload) async {
    if (request.dvmReadRelays.isNotEmpty) {
      await _store.putDvmReadRelays(request.event.id, request.dvmReadRelays);
    }
    await _saveRaw(request.event, payload);
  }

  /// Writes a locally created event and its plaintext to the raw tier.
  ///
  /// The broadcast shim may hold the event offline for a long time, so the
  /// scheduler cannot wait for the network to make it part of raw.
  Future<void> _saveRaw(Nip01Event event, String payload) async {
    await _ndk.config.cache.saveEvent(event);
    await _store.putDecryptedPayload(event.id, payload);
  }

  Future<List<String>> _targetRelays(
    String pubkey,
    List<String>? relays,
  ) async {
    if (relays != null && relays.isNotEmpty) {
      return relays;
    }

    final userRelayList = await _ndk.userRelayLists.getSingleUserRelayList(
      pubkey,
    );
    return userRelayList?.writeUrls.toList() ?? [];
  }

  /// The read relays [dvmPubkey] publishes, with [dvmReadRelays] as a last
  /// resort.
  UrlSet _dvmInbox(String dvmPubkey, Iterable<String> dvmReadRelays) {
    return UrlSet.fallback([
      UrlSet.inbox(dvmPubkey),
      UrlSet.explicit(dvmReadRelays.toList()),
    ]);
  }

  /// Where a kind:31234 manifest and the kind:5 retracting it go: the NIP-37
  /// private relays of [pubkey], or its NIP-65 when it publishes none. One set
  /// and never both, so a public relay never learns a package exists.
  UrlSet _manifestRelaySet(String pubkey) {
    return UrlSet.fallback([UrlSet.private(pubkey), UrlSet.nip65(pubkey)]);
  }

  /// Where the kind:5 retracting [requests], keyed by event id to their DVM,
  /// goes: wherever they were sent.
  Future<UrlSet> _deletionRelaySet(
    String pubkey,
    Map<String, String> requests,
  ) async {
    final dvmReadRelays = await _store.getDvmReadRelays(requests.keys);
    final relaysByDvm = <String, Set<String>>{};
    for (final MapEntry(key: eventId, value: dvmPubkey) in requests.entries) {
      if (dvmPubkey.isEmpty) continue;
      (relaysByDvm[dvmPubkey] ??= {}).addAll(
        dvmReadRelays[eventId] ?? const [],
      );
    }
    return UrlSet.union([
      UrlSet.nip65(pubkey),
      for (final MapEntry(key: dvmPubkey, value: relays) in relaysByDvm.entries)
        _dvmInbox(dvmPubkey, relays),
    ]);
  }

  Future<String?> _dvmPubkeyForRequestEventId(
    String pubkey,
    String requestEventId,
  ) async {
    final job = (await _store.listJobs(pubkey))
        .where((job) => job.requestForEventId(requestEventId) != null)
        .firstOrNull;
    final dvmPubkey = job?.requestForEventId(requestEventId)?.dvmPubkey;
    if (dvmPubkey != null && dvmPubkey.isNotEmpty) {
      return dvmPubkey;
    }

    final events = await _ndk.config.cache.loadEvents(
      ids: [requestEventId],
      kinds: [kindScheduleRequest],
    );
    if (events.isEmpty) return null;
    return events.first.getFirstTag('p');
  }

  String? _jobIdOf(String payload) {
    try {
      return (jsonDecode(payload) as Map<String, dynamic>)['job_id'] as String?;
    } catch (_) {
      return null;
    }
  }

  Nip01Event _eventFromJson(Map<String, dynamic> json) {
    return Nip01Event(
      id: json['id'] as String,
      pubKey: json['pubkey'] as String,
      createdAt: json['created_at'] as int,
      kind: json['kind'] as int,
      tags: (json['tags'] as List<dynamic>)
          .map((t) => (t as List<dynamic>).map((e) => e as String).toList())
          .toList(),
      content: json['content'] as String,
      sig: json['sig'] as String,
    );
  }

  Map<String, dynamic> _eventToJson(Nip01Event event) {
    return {
      'id': event.id,
      'pubkey': event.pubKey,
      'created_at': event.createdAt,
      'kind': event.kind,
      'tags': event.tags,
      'content': event.content,
      'sig': event.sig,
    };
  }

  String _generateJobId() {
    final random = Random.secure();
    final bytes = List<int>.generate(32, (_) => random.nextInt(256));
    return bytes.map((b) => b.toRadixString(16).padLeft(2, '0')).join();
  }
}

/// Relay subscriptions held for one listened account.
class _AccountSync {
  final _LiveSubscription own;
  final _LiveSubscription manifests;
  final _LiveSubscription feedback;

  /// Whether listening took a hold on the account's sync requests.
  bool syncHeld = false;

  _AccountSync(Ndk ndk, void Function(Nip01Event) onEvent)
    : own = _LiveSubscription(ndk, onEvent),
      manifests = _LiveSubscription(ndk, onEvent),
      feedback = _LiveSubscription(ndk, onEvent);

  Future<void> dispose() =>
      Future.wait([own.close(), manifests.close(), feedback.close()]);
}

/// A live subscription that moves as its filters or its relays change.
class _LiveSubscription {
  final Ndk _ndk;
  final void Function(Nip01Event) _onEvent;

  List<(NdkResponse, StreamSubscription<Nip01Event>)> _opened = [];
  String? _target;
  bool _closed = false;

  _LiveSubscription(this._ndk, this._onEvent);

  /// Opens one NDK subscription per filter in place of the current ones, unless
  /// they already cover this. No filter or no relay opens nothing.
  Future<void> follow(
    List<Filter> filters, {
    required Iterable<String> relays,
    required AuthPolicy? auth,
  }) async {
    final urls = {...relays}.toList()..sort();
    final target = jsonEncode([filters, urls]);
    if (_closed || target == _target) return;

    final previous = _opened;
    _target = target;
    _opened = [
      // NDK takes an empty relay list for its bootstrap relays.
      if (urls.isNotEmpty)
        for (final filter in filters) _open(filter, urls, auth),
    ];
    await _closeAll(previous);
  }

  Future<void> close() async {
    _closed = true;
    final previous = _opened;
    _opened = [];
    await _closeAll(previous);
  }

  (NdkResponse, StreamSubscription<Nip01Event>) _open(
    Filter filter,
    List<String> relays,
    AuthPolicy? auth,
  ) {
    final response = _ndk.requests.subscription(
      filter: filter,
      explicitRelays: relays,
      cacheWrite: true,
      auth: auth,
    );
    return (response, response.stream.listen(_onEvent));
  }

  Future<void> _closeAll(
    List<(NdkResponse, StreamSubscription<Nip01Event>)> opened,
  ) async {
    for (final (response, subscription) in opened) {
      await subscription.cancel();
      await _ndk.requests.closeSubscription(response.requestId);
    }
  }
}

/// Sync requests declared for one account, held until the last holder goes.
class _AccountDeclaration {
  int holders = 0;
  _DeclaredRequest? own;
  _DeclaredRequest? manifests;
  final Map<String, _DeclaredRequest> feedback = {};

  /// Last state pushed on `syncState`, so a stream of progress pages does not
  /// repeat it.
  SyncStatus? lastStatus;
  String? lastError;

  Iterable<_DeclaredRequest> get requests => [
    ?own,
    ?manifests,
    ...feedback.values,
  ];

  Future<void> dispose(SyncEngine engine) async {
    for (final declared in requests.toList()) {
      await declared.dispose(engine);
    }
    own = null;
    manifests = null;
    feedback.clear();
  }
}

/// One registered [SyncRequest], with what it was declared from.
class _DeclaredRequest {
  final SyncHandle handle;
  final SyncRequest request;
  final StreamSubscription<SyncRequestStatus> subscription;

  /// The last page reconciled, so a status re-emitting it does not replay the
  /// cache a second time.
  SyncProgress? lastProgress;

  _DeclaredRequest({
    required this.handle,
    required this.request,
    required this.subscription,
  });

  Future<void> dispose(SyncEngine engine) async {
    await subscription.cancel();
    engine.release(handle);
  }
}

class _CreatedJob {
  final ScheduledJob job;
  final List<_CreatedJobRequest> requests;
  final String payload;

  _CreatedJob({
    required this.job,
    required this.requests,
    required this.payload,
  });
}

class _CreatedJobRequest {
  final String dvmPubkey;
  final Nip01Event event;
  final UrlSet relaySet;
  final List<String> dvmReadRelays;

  _CreatedJobRequest({
    required this.dvmPubkey,
    required this.event,
    required this.relaySet,
    required this.dvmReadRelays,
  });
}
