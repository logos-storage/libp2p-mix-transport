# SPDX-License-Identifier: MIT

{.push raises: [].}

import chronos, chronos/asyncsync, results, sets, tables
import libp2p/utils/opt

type
  ConnectOperation*[K, T] = proc(
    key: K
  ): Future[Result[T, string]].Raising([CancelledError]) {.gcsafe, raises: [].}

  ExistingConnectionLookup*[G, T] = proc(group: G): Opt[T] {.gcsafe, raises: [].}

  ConnectAttempt[T] = ref object
    outcome: Future[Result[T, string]].Raising([])
    task: Future[void].Raising([CancelledError])
    waiterCount: int
    cancelling: bool
    cancellationReason: string
    retryAfterCancellation: bool
    supersededOutcome: Opt[Result[T, string]]

  ConnectAttemptCoordinator*[K, G, T] = ref object
    lock: AsyncLock
    attempts: Table[K, ConnectAttempt[T]]
    groups: Table[G, HashSet[K]]
    maxAttemptsPerGroup: int
    cancelAllGeneration: uint64
    lastCancelAllReason: string

proc newConnectAttemptCoordinator*[K, G, T](
    maxAttemptsPerGroup = 0
): ConnectAttemptCoordinator[K, G, T] =
  doAssert maxAttemptsPerGroup >= 0,
    "maximum concurrent connect attempts per group must not be negative"
  ConnectAttemptCoordinator[K, G, T](
    lock: newAsyncLock(),
    attempts: initTable[K, ConnectAttempt[T]](),
    groups: initTable[G, HashSet[K]](),
    maxAttemptsPerGroup: maxAttemptsPerGroup,
  )

proc activeAttemptCount*[K, G, T](
    coordinator: ConnectAttemptCoordinator[K, G, T]
): int =
  coordinator.attempts.len

proc activeAttemptCount*[K, G, T](
    coordinator: ConnectAttemptCoordinator[K, G, T], group: G
): int =
  coordinator.groups.withValue(group, groupKeys):
    return sets.len(groupKeys[])
  0

proc releaseLock[K, G, T](coordinator: ConnectAttemptCoordinator[K, G, T]) =
  try:
    coordinator.lock.release()
  except AsyncLockError:
    doAssert false, "connect-attempt lock released twice"

proc removeAttemptLocked[K, G, T](
    coordinator: ConnectAttemptCoordinator[K, G, T],
    key: K,
    group: G,
    attempt: ConnectAttempt[T],
) =
  var removed = false
  coordinator.attempts.withValue(key, currentAttempt):
    if currentAttempt[] == attempt:
      coordinator.attempts.del(key)
      removed = true
  if removed:
    var groupEmpty = false
    coordinator.groups.withValue(group, groupKeys):
      sets.excl(groupKeys[], key)
      groupEmpty = sets.len(groupKeys[]) == 0
    if groupEmpty:
      coordinator.groups.del(group)

proc supersedeGroupLocked[K, G, T](
    coordinator: ConnectAttemptCoordinator[K, G, T],
    group: G,
    outcome: Result[T, string],
    excludeKey = Opt.none(K),
) =
  var siblingKeys: seq[K]
  coordinator.groups.withValue(group, groupKeys):
    siblingKeys = newSeqOfCap[K](sets.len(groupKeys[]))
    for key in sets.items(groupKeys[]):
      if excludeKey.isNone or key != excludeKey.get():
        siblingKeys.add(key)

  for siblingKey in siblingKeys:
    coordinator.attempts.withValue(siblingKey, siblingAttempt):
      let cancelledByCancelAll =
        siblingAttempt[].cancelling and not siblingAttempt[].retryAfterCancellation
      if not siblingAttempt[].outcome.finished and not cancelledByCancelAll:
        siblingAttempt[].supersededOutcome = Opt.some(outcome)
        siblingAttempt[].cancellationReason = "connection attempt superseded"
        siblingAttempt[].retryAfterCancellation = true
        if not siblingAttempt[].cancelling:
          siblingAttempt[].cancelling = true
          siblingAttempt[].task.cancelSoon()

proc supersedeGroup*[K, G, T](
    coordinator: ConnectAttemptCoordinator[K, G, T],
    group: G,
    outcome: Result[T, string],
    excludeKey = Opt.none(K),
) {.async: (raises: []).} =
  await noCancel coordinator.lock.acquire()
  try:
    coordinator.supersedeGroupLocked(group, outcome, excludeKey)
  finally:
    coordinator.releaseLock()

proc finishAttempt[K, G, T](
    coordinator: ConnectAttemptCoordinator[K, G, T],
    key: K,
    group: G,
    attempt: ConnectAttempt[T],
    outcome: Result[T, string],
) {.async: (raises: []).} =
  await noCancel coordinator.lock.acquire()
  try:
    coordinator.removeAttemptLocked(key, group, attempt)
    let
      cancelledByCancelAll = attempt.cancelling and not attempt.retryAfterCancellation
      finalOutcome =
        if cancelledByCancelAll:
          err(Result[T, string], attempt.cancellationReason)
        elif attempt.supersededOutcome.isSome:
          attempt.supersededOutcome.get()
        else:
          outcome
    if not attempt.outcome.finished:
      attempt.outcome.complete(finalOutcome)
    if outcome.isOk and attempt.supersededOutcome.isNone and not cancelledByCancelAll:
      coordinator.supersedeGroupLocked(group, outcome)
  finally:
    coordinator.releaseLock()

proc runAttempt[K, G, T](
    coordinator: ConnectAttemptCoordinator[K, G, T],
    key: K,
    group: G,
    attempt: ConnectAttempt[T],
    operation: ConnectOperation[K, T],
): Future[void] {.async: (raises: [CancelledError]).} =
  var
    outcome = err(Result[T, string], "connection attempt was cancelled")
    cancellation: ref CancelledError

  try:
    outcome = await operation(key)
  except CancelledError as exc:
    cancellation = exc
    if attempt.cancellationReason.len > 0:
      outcome = err(Result[T, string], attempt.cancellationReason)
  except CatchableError as exc:
    outcome = err(Result[T, string], exc.msg)

  await noCancel coordinator.finishAttempt(key, group, attempt, outcome)
  if not cancellation.isNil:
    raise cancellation

proc releaseWaiter[K, G, T](
    coordinator: ConnectAttemptCoordinator[K, G, T], key: K, attempt: ConnectAttempt[T]
) {.async: (raises: []).} =
  await noCancel coordinator.lock.acquire()
  try:
    doAssert attempt.waiterCount > 0
    dec attempt.waiterCount
    if attempt.waiterCount == 0 and not attempt.outcome.finished and
        not attempt.cancelling:
      attempt.cancelling = true
      attempt.cancellationReason = "connection attempt has no remaining callers"
      attempt.retryAfterCancellation = true
      attempt.task.cancelSoon()
  finally:
    coordinator.releaseLock()

proc connect*[K, G, T](
    coordinator: ConnectAttemptCoordinator[K, G, T],
    key: K,
    group: G,
    operation: ConnectOperation[K, T],
    getExisting: ExistingConnectionLookup[G, T],
): Future[Result[tuple[connection: T, existing: bool], string]] {.
    async: (raises: [CancelledError])
.} =
  var
    hasStartGeneration = false
    startGeneration = 0'u64
  while true:
    await coordinator.lock.acquire()

    if not hasStartGeneration:
      startGeneration = coordinator.cancelAllGeneration
      hasStartGeneration = true
    elif coordinator.cancelAllGeneration != startGeneration:
      let reason = coordinator.lastCancelAllReason
      coordinator.releaseLock()
      return err(reason)

    let existing = getExisting(group)
    if existing.isSome:
      coordinator.releaseLock()
      return ok((existing.get(), true))

    var
      attempt: ConnectAttempt[T]
      existingAttempt = false
      atGroupLimit = false
    try:
      attempt = coordinator.attempts[key]
      existingAttempt = true
      if not attempt.cancelling:
        inc attempt.waiterCount
    except KeyError:
      if coordinator.maxAttemptsPerGroup > 0 and
          coordinator.activeAttemptCount(group) >= coordinator.maxAttemptsPerGroup:
        atGroupLimit = true
      else:
        attempt = ConnectAttempt[T](
          outcome: Future[Result[T, string]].Raising([]).init(
              "connect-attempt.outcome", {FutureFlag.OwnCancelSchedule}
            ),
          waiterCount: 1,
        )
        coordinator.attempts[key] = attempt
        if not coordinator.groups.hasKey(group):
          coordinator.groups[group] = sets.initHashSet[K]()
        try:
          sets.incl(coordinator.groups[group], key)
        except KeyError:
          doAssert false, "connect-attempt group entry disappeared"
        attempt.task = coordinator.runAttempt(key, group, attempt, operation)
    finally:
      coordinator.releaseLock()

    if atGroupLimit:
      return err("too many concurrent connection attempts for destination")

    if existingAttempt and attempt.cancelling:
      # Do not overlap a new attempt with a worker that is still unwinding.
      await attempt.outcome.join()
      if attempt.retryAfterCancellation:
        continue
      return err(attempt.cancellationReason)

    var outcome: Result[T, string]
    try:
      await attempt.outcome.join()
      try:
        outcome = attempt.outcome.read()
      except FuturePendingError:
        doAssert false, "joined connection outcome is still pending"
    finally:
      await noCancel coordinator.releaseWaiter(key, attempt)

    let connection = outcome.valueOr:
      return err(error)
    let reused = existingAttempt or attempt.supersededOutcome.isSome
    return ok((connection, reused))

proc cancelAll*[K, G, T](
    coordinator: ConnectAttemptCoordinator[K, G, T], reason: string
) {.async: (raises: []).} =
  await noCancel coordinator.lock.acquire()
  var attempts: seq[ConnectAttempt[T]]
  try:
    inc coordinator.cancelAllGeneration
    coordinator.lastCancelAllReason = reason
    attempts = newSeqOfCap[ConnectAttempt[T]](coordinator.attempts.len)
    for attempt in coordinator.attempts.values:
      attempt.cancellationReason = reason
      attempt.retryAfterCancellation = false
      attempt.supersededOutcome = Opt.none(Result[T, string])
      if not attempt.cancelling:
        attempt.cancelling = true
        attempt.task.cancelSoon()
      attempts.add(attempt)
  finally:
    coordinator.releaseLock()

  for attempt in attempts:
    await noCancel attempt.task.cancelAndWait()

{.pop.}
