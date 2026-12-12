# SPDX-License-Identifier: MIT

{.push raises: [].}

import std/hashes
import chronicles, chronos, results, sets, tables
import libp2p/crypto/secp
import libp2p/multistream
import libp2p/peerid
import libp2p/protocols/protocol
import libp2p/stream/bufferstream
import libp2p/stream/connection
import libp2p/utils/opt
import libp2p_mix
import libp2p_mix/curve25519
import ./address/parse
import ./[connect_attempts, reply_credentials, sessions, streams, trace, wire]

logScope:
  topics = "mix-transport transport"

const
  DefaultConnectTimeout* = 30.seconds
  DefaultStreamOpenTimeout* = 30.seconds
  DefaultStreamCloseTimeout* = 2.minutes
  DefaultDataRetransmissionTimeout* = 30.seconds
  DefaultSurbSupplyRetransmissionTimeout* = 30.seconds
  DefaultReverseActivityTimeout* = 2.minutes
  DefaultSurbStatusProbeRetryInterval* = 30.seconds
  DefaultMaxSurbStatusProbeAttempts* = 3
  DefaultMaxConcurrentConnectsPerDestination* = 32
  DefaultMaxEarlyResetSessions* = 256
  DefaultEarlyResetSessionTtl* = 2.minutes
  DefaultSurbReplenishmentLowWatermark* =
    DefaultRecipientSurbCapacity - MaxSurbSupplyPerFrame
  UnknownStreamRejectionReason = "remote rejected the stream for an unknown reason"

type
  SurbSender = proc(
    surb: sink SURB, payload: sink seq[byte]
  ): Future[Result[void, string]].Raising([CancelledError]) {.gcsafe, raises: [].}

  DestinationSender = proc(
    destination: PeerId, info: Opt[MixPubInfo], payload: sink seq[byte]
  ): Future[Result[void, string]].Raising([CancelledError]) {.gcsafe, raises: [].}

  SessionEventKind* {.pure.} = enum
    Established
    Closed

  SessionEvent* = object
    kind*: SessionEventKind
    peerId*: PeerId
    sessionId*: PeerId
    role*: SessionRole

  SessionEventHandler* = proc(event: SessionEvent): Future[void] {.
    gcsafe, async: (raises: [CancelledError])
  .}

  ClosingHandler =
    tuple[session: TransportSession, task: Future[void].Raising([CancelledError])]

  CanonicalMixCandidate = object
    multiAddr: seq[byte]
    libp2pPubKey: seq[byte]
    mixPubKey: seq[byte]

  ConnectAttemptKey = object
    destination: PeerId
    candidates: seq[CanonicalMixCandidate]

  MixTransport* = ref object
    mix: MixProtocol
    addressDestinations: Table[PeerId, MixPubInfo]
    sessionAttemptKeys: Table[PeerId, ConnectAttemptKey]
    earlyResetSessions: OrderedTable[PeerId, Moment]
    pendingResetTasks: Table[uint64, Future[void].Raising([])]
    nextResetTaskId: uint64
    maxEarlyResetSessions: int
    earlyResetSessionTtl: Duration
    surbSender: SurbSender
    destinationSender: DestinationSender
    replyCredentials: ReplyCredentialStore
    sessions: SessionStore
    closingHandlers: Table[TransportStream, ClosingHandler]
    sessionEventHandlers: OrderedSet[SessionEventHandler]
    publishedSessionIds: HashSet[PeerId]
    connectTimeout: Duration
    streamOpenTimeout: Duration
    streamCloseTimeout: Duration
    connectAttempts: ConnectAttemptCoordinator[ConnectAttemptKey, PeerId, TransportSession]
    dataRetransmissionTimeout: Duration
    surbSupplyRetransmissionTimeout: Duration
    reverseActivityTimeout: Duration
    surbStatusProbeRetryInterval: Duration
    maxSurbStatusProbeAttempts: int
    surbReplenishmentLowWatermark: int
    dataRetransmissionsEnabled: bool
    started: bool
    stopping: bool
    stopTeardownFuture: Future[void].Raising([])
    stopFuture: Future[void].Raising([])

func hash(candidate: CanonicalMixCandidate): Hash =
  var h: Hash = 0
  h = h !& hash(candidate.multiAddr)
  h = h !& hash(candidate.libp2pPubKey)
  h = h !& hash(candidate.mixPubKey)
  !$h

func hash(key: ConnectAttemptKey): Hash =
  var h: Hash = 0
  h = h !& hash(key.destination)
  h = h !& hash(key.candidates)
  !$h

func canonicalCandidate(info: MixPubInfo): CanonicalMixCandidate =
  CanonicalMixCandidate(
    multiAddr: info.multiAddr.data.buffer,
    libp2pPubKey: info.libp2pPubKey.getBytes(),
    mixPubKey: info.mixPubKey.fieldElementToBytes(),
  )

type PreparedReplySurbs = object
  encoded: seq[seq[byte]]
  identifiers: seq[SURBIdentifier]

proc handleData(self: MixTransport, frame: MixTransportFrame) {.gcsafe, raises: [].}
proc handleAcknowledgement(
  self: MixTransport, frame: MixTransportFrame
) {.gcsafe, raises: [].}

proc handleTeardownFrame(
  self: MixTransport, frame: MixTransportFrame
): Future[void] {.async: (raises: [CancelledError]).}

proc startSurbSupplier(
  self: MixTransport, session: TransportSession
) {.gcsafe, raises: [].}

proc scheduleBestEffortReset(
  self: MixTransport,
  destination: PeerId,
  sessionId: PeerId,
  info: Opt[MixPubInfo],
) {.gcsafe, raises: [].}

proc discardDuplicateInitiatorSession(
  self: MixTransport, session: TransportSession
): Future[void] {.async: (raises: [CancelledError]).}

proc isLiveEstablishedSession(
    self: MixTransport, session: TransportSession
): bool =
  self.started and not self.stopping and
    session.state == SessionState.Established and
    self.sessions.get(session.sessionId).get(nil) == session

proc addSessionEventHandler*(
    self: MixTransport, handler: SessionEventHandler
) {.raises: [].} =
  ## Register a handler for established and closed MixTransport sessions.
  if not handler.isNil:
    self.sessionEventHandlers.incl(handler)

proc removeSessionEventHandler*(
    self: MixTransport, handler: SessionEventHandler
) {.raises: [].} =
  self.sessionEventHandlers.excl(handler)

proc publishSessionEvent(
    self: MixTransport, session: TransportSession, kind: SessionEventKind
) {.async: (raises: [CancelledError]).} =
  case kind
  of SessionEventKind.Established:
    if session.sessionId in self.publishedSessionIds:
      return
    self.publishedSessionIds.incl(session.sessionId)
  of SessionEventKind.Closed:
    if session.sessionId notin self.publishedSessionIds:
      return
    self.publishedSessionIds.excl(session.sessionId)

  let event = SessionEvent(
    kind: kind, peerId: session.peerId, sessionId: session.sessionId, role: session.role
  )
  var handlers = newSeqOfCap[Future[void]](self.sessionEventHandlers.len)
  for handler in self.sessionEventHandlers:
    handlers.add(handler(event))
  if handlers.len > 0:
    checkFutures(await allFinished(handlers))

proc retainClosingHandler(
    self: MixTransport,
    session: TransportSession,
    stream: TransportStream,
    task: Future[void].Raising([CancelledError]),
) =
  if not task.isNil and not task.finished:
    self.closingHandlers[stream] = (session, task)
    if not self.started or session.handlersAborted:
      task.cancelSoon()

proc cancelClosingHandlers(self: MixTransport, session: TransportSession = nil) =
  # A handler may be calling stop or resetSession itself. Request cancellation
  # without joining application code from its own teardown operation.
  if not session.isNil:
    session.markHandlersAborted()
  for handler in self.closingHandlers.values:
    if session.isNil or handler.session == session:
      handler.task.cancelSoon()

proc removeAndShutdownSession(
    self: MixTransport,
    session: TransportSession,
    waitForHandlers = true,
    publishClosed = true,
) {.async: (raises: [CancelledError]).} =
  self.addressDestinations.del(session.sessionId)
  self.sessionAttemptKeys.del(session.sessionId)
  discard self.sessions.remove(session.sessionId)
  discard self.replyCredentials.removeSession(session.sessionId)
  await session.shutdown(waitForHandlers)
  if publishClosed:
    await self.publishSessionEvent(session, SessionEventKind.Closed)

proc runProtocolHandler(
    self: MixTransport,
    session: TransportSession,
    stream: TransportStream,
    protocol: LPProtocol,
) {.async: (raises: [CancelledError]).} =
  defer:
    self.closingHandlers.del(stream)
    stream.clearHandlerTask()
    await noCancel stream.close()
    # Remote completion already cancelled the stream tasks.
    if not stream.remoteReadEnded:
      await noCancel stream.cancelAndWaitForStreamTasks()
    protocol.releaseIncoming(stream.peerId)
    discard session.removeStream(stream.streamId)

  # Binding the template accessor preserves LPProtoHandler's raises list.
  let handler: LPProtoHandler = protocol.handler
  await handler(stream, stream.codec)

proc attachSurbSupplySnapshot(session: TransportSession, frame: var MixTransportFrame) =
  let snapshot = session.surbSupplySnapshot()
  frame.surbSupplyReceiveBase = Opt.some(snapshot.receiveBase)
  frame.surbSupplyAcknowledgementBitmap = Opt.some(snapshot.acknowledgementBitmap)
  frame.surbSupplyLimit = Opt.some(snapshot.supplyLimit)

proc applySurbSupplySnapshot(
    session: TransportSession, frame: MixTransportFrame
): bool =
  if frame.surbSupplyReceiveBase.isNone:
    return true
  session.applySurbSupplySnapshot(
    SurbSupplySnapshot(
      receiveBase: frame.surbSupplyReceiveBase.get(),
      acknowledgementBitmap: frame.surbSupplyAcknowledgementBitmap.get(),
      supplyLimit: frame.surbSupplyLimit.get(),
    )
  )

proc handleOpenStream(
  self: MixTransport, frame: MixTransportFrame
): Future[void] {.async: (raises: [CancelledError]).}

proc startCloseTimer(
  self: MixTransport, session: TransportSession, stream: TransportStream
) {.gcsafe.}

proc sessionAttemptKey(
    self: MixTransport, sessionId: PeerId
): Opt[ConnectAttemptKey] =
  self.sessionAttemptKeys.withValue(sessionId, key):
    return Opt.some(key[])
  Opt.none(ConnectAttemptKey)

proc pruneEarlyResetSessions(self: MixTransport, now = Moment.now()) =
  var expired: seq[PeerId]
  for sessionId, expiresAt in self.earlyResetSessions.pairs:
    if expiresAt <= now:
      expired.add(sessionId)
    else:
      # OrderedTable preserves insertion order and TTL is fixed per transport.
      break
  for sessionId in expired:
    self.earlyResetSessions.del(sessionId)

proc recordEarlyResetSession(self: MixTransport, sessionId: PeerId) =
  if not self.started or self.stopping or self.maxEarlyResetSessions <= 0 or
      self.earlyResetSessionTtl <= ZeroDuration:
    return
  let now = Moment.now()
  self.pruneEarlyResetSessions(now)
  self.earlyResetSessions.del(sessionId)
  while self.earlyResetSessions.len >= self.maxEarlyResetSessions:
    var
      oldest: PeerId
      hasOldest = false
    for key in self.earlyResetSessions.keys:
      oldest = key
      hasOldest = true
      break
    if not hasOldest:
      break
    self.earlyResetSessions.del(oldest)
  self.earlyResetSessions[sessionId] = now + self.earlyResetSessionTtl

proc consumeEarlyResetSession(self: MixTransport, sessionId: PeerId): bool =
  let now = Moment.now()
  self.pruneEarlyResetSessions(now)
  if sessionId in self.earlyResetSessions:
    self.earlyResetSessions.del(sessionId)
    return true
  false

proc handleReplyFrame(
    self: MixTransport, frame: MixTransportFrame
): Future[void] {.async: (raises: [CancelledError]).} =
  logScope:
    sessionId = frame.sessionId
    kind = frame.kind

  traceInbound(frame)

  let session = self.sessions.get(frame.sessionId).valueOr:
    trace "discard reply frame - unknown session"
    return

  if not session.applySurbSupplySnapshot(frame):
    return
  if frame.surbSupplyReceiveBase.isSome:
    session.noteReverseActivity(self.reverseActivityTimeout)

  case frame.kind
  of FrameKind.ConnectAck:
    if not self.started or self.stopping:
      trace "discard reply frame - transport is not running"
      return
    if session.role != SessionRole.Initiator:
      trace "discard reply frame - we are not the initiator"
      return
    if session.state != SessionState.Pending:
      trace "discard reply frame - not in Pending state"
      return
    if self.sessions.establish(session, notify = false).isErr:
      await self.discardDuplicateInitiatorSession(session)
      return
    let excludeKey = self.sessionAttemptKey(session.sessionId)
    defer:
      session.notifyEstablished()
    self.startSurbSupplier(session)
    await self.publishSessionEvent(session, SessionEventKind.Established)
    if session.destination.isSome and self.isLiveEstablishedSession(session):
      await noCancel self.connectAttempts.supersedeGroup(
        session.destination.get(), Result[TransportSession, string].ok(session), excludeKey
      )
  of FrameKind.StreamAck, FrameKind.StreamReject:
    if session.state != SessionState.Established:
      trace "discard reply frame - session not established"
      return
    let stream = session.getStream(frame.streamId.get()).valueOr:
      trace "discard reply frame - unknown stream id", streamId = frame.streamId.get()
      return
    if stream.direction != StreamDirection.Outbound or
        stream.state != StreamState.Pending:
      return
    if frame.kind == FrameKind.StreamAck:
      stream.establish()
      self.startCloseTimer(session, stream)
    else:
      let rejectionReason = frame.rejectionReason.get("")
      stream.reject(
        if rejectionReason.len == 0: UnknownStreamRejectionReason else: rejectionReason
      )
  of FrameKind.OpenStream:
    await self.handleOpenStream(frame)
  of FrameKind.Data:
    self.handleData(frame)
  of FrameKind.Ack:
    self.handleAcknowledgement(frame)
  of FrameKind.SurbStatus:
    discard
  of FrameKind.CloseStream, FrameKind.ResetStream, FrameKind.Disconnect,
      FrameKind.ResetSession:
    await self.handleTeardownFrame(frame)
  else:
    discard

proc sendWithSurbRedundancyBatch(
    self: MixTransport,
    surbs: sink seq[SURB],
    payload: sink seq[byte],
    concurrentCopies = false,
): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
  var sent = false
  if concurrentCopies:
    var sends: seq[Future[Result[void, string]].Raising([CancelledError])]
    try:
      for surb in surbs.mitems:
        traceOutbound(surb, payload)
        sends.add(self.surbSender(move(surb), payload))
      for sending in sends:
        if (await sending).isOk:
          sent = true
    finally:
      # Own all started sends through completion, including on cancellation.
      for sending in sends:
        if not sending.finished:
          sending.cancelSoon()
      await noCancel allFutures(sends)
  else:
    for surb in surbs.mitems:
      # Each SURB is consumed once, but every redundant packet needs the same
      # payload. Passing payload without move lets Nim copy it for each send.
      traceOutbound(surb, payload)
      if (await self.surbSender(move(surb), payload)).isOk:
        sent = true

  if not sent:
    return err("could not send through any SURB in the redundancy batch")
  ok()

proc waitForReplySurbs(
    session: TransportSession, count: int
): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
  while session.receivedSurbCount < count:
    if session.state != SessionState.Established:
      return err("session closed while waiting for reply SURBs")
    session.clearReplyCapacityStateChanged()
    if session.receivedSurbCount < count:
      await session.waitForReplyCapacityStateChange()
  ok()

proc destinationInfo(self: MixTransport, sessionId: PeerId): Opt[MixPubInfo] =
  self.addressDestinations.withValue(sessionId, info):
    return Opt.some(info[])
  Opt.none(MixPubInfo)

proc sendPayloadToDestination(
    self: MixTransport,
    destination: PeerId,
    info: Opt[MixPubInfo],
    payload: sink seq[byte],
): Future[Result[void, string]] {.async: (raw: true, raises: [CancelledError]).} =
  self.destinationSender(destination, info, move(payload))

proc sendToDestination(
    self: MixTransport, destination: PeerId, sessionId: PeerId, payload: sink seq[byte]
): Future[Result[void, string]] {.async: (raw: true, raises: [CancelledError]).} =
  self.sendPayloadToDestination(
    destination, self.destinationInfo(sessionId), move(payload)
  )

proc sendBestEffortReset(
    self: MixTransport,
    destination: PeerId,
    sessionId: PeerId,
    info: Opt[MixPubInfo],
): Future[void] {.async: (raises: [CancelledError]).} =
  if not self.started or self.stopping:
    return
  let frame = MixTransportFrame(
    version: MixTransportVersion,
    sessionId: sessionId,
    kind: FrameKind.ResetSession,
  )
  let payload = frame.encode().valueOr:
    return
  traceOutbound(frame)
  discard await self.sendPayloadToDestination(destination, info, payload)

proc runTrackedBestEffortReset(
    self: MixTransport,
    taskId: uint64,
    destination: PeerId,
    sessionId: PeerId,
    info: Opt[MixPubInfo],
) {.async: (raises: []).} =
  defer:
    self.pendingResetTasks.del(taskId)
  try:
    discard await self
      .sendBestEffortReset(destination, sessionId, info)
      .withTimeout(self.connectTimeout)
  except CancelledError:
    discard

proc scheduleBestEffortReset(
    self: MixTransport,
    destination: PeerId,
    sessionId: PeerId,
    info: Opt[MixPubInfo],
) {.gcsafe, raises: [].} =
  if not self.started or self.stopping:
    return
  inc self.nextResetTaskId
  let
    taskId = self.nextResetTaskId
    task = self.runTrackedBestEffortReset(taskId, destination, sessionId, info)
  if not task.finished:
    self.pendingResetTasks[taskId] = task

proc discardDuplicateInitiatorSession(
    self: MixTransport, session: TransportSession
): Future[void] {.async: (raises: [CancelledError]).} =
  let
    sessionId = session.sessionId
    destination = session.destination
    info = self.destinationInfo(sessionId)

  self.addressDestinations.del(sessionId)
  self.sessionAttemptKeys.del(sessionId)
  discard self.sessions.remove(sessionId)
  discard self.replyCredentials.removeSession(sessionId)
  await noCancel session.shutdown(waitForHandlers = false)

  if destination.isSome:
    self.scheduleBestEffortReset(destination.get(), sessionId, info)

proc sendStreamFrame(
    self: MixTransport, session: TransportSession, frame: MixTransportFrame
): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
  trace "sending stream frame",
    frameKind = frame.kind, sessionId = session.sessionId, role = session.role

  case session.role
  of SessionRole.Initiator:
    let payload = frame.encode().valueOr:
      return err("could not encode " & $frame.kind & " frame: " & error)

    traceOutbound(frame)
    let destination = session.destination.valueOr:
      return err("initiator session has no destination")
    (await self.sendToDestination(destination, session.sessionId, payload)).isOkOr:
      return err("could not send " & $frame.kind & " frame: " & error)
  of SessionRole.Recipient:
    await session.acquireReplySend()
    defer:
      session.releaseReplySend()
    (await session.waitForReplySurbs(DefaultReplySurbRedundancy)).isOkOr:
      return err(error)
    var replyBatch = session.takeReceivedSurbs(DefaultReplySurbRedundancy).valueOr:
      return err(error)
    var replyFrame = frame
    session.attachSurbSupplySnapshot(replyFrame)
    let payload = replyFrame.encode().valueOr:
      return err("could not encode " & $frame.kind & " frame: " & error)
    # Overlap redundant Data sends while keeping control copies sequential.
    # The reply-send lock covers the whole batch, including both completions.
    let concurrentCopies = frame.kind == FrameKind.Data
    (await self.sendWithSurbRedundancyBatch(replyBatch, payload, concurrentCopies)).isOkOr:
      return err("could not send " & $frame.kind & " frame: " & error)
  ok()

proc sendTeardownFrame(
    self: MixTransport, session: TransportSession, frame: MixTransportFrame
): Future[bool] {.async: (raises: []).} =
  # Teardown is best effort. In particular, a recipient must not wait forever
  # for reply SURBs merely to report that its local stream has already closed.
  case session.role
  of SessionRole.Initiator:
    let payload = frame.encode().valueOr:
      return false
    let destination = session.destination.valueOr:
      return false
    return (
      await noCancel self.sendToDestination(destination, session.sessionId, payload)
    ).isOk
  of SessionRole.Recipient:
    if session.receivedSurbCount < DefaultReplySurbRedundancy:
      return false
    await noCancel session.acquireReplySend()
    defer:
      session.releaseReplySend()
    if session.receivedSurbCount < DefaultReplySurbRedundancy:
      return false
    var replyBatch = session.takeReceivedSurbs(DefaultReplySurbRedundancy).valueOr:
      return false
    var replyFrame = frame
    session.attachSurbSupplySnapshot(replyFrame)
    let payload = replyFrame.encode().valueOr:
      return false
    return (await noCancel self.sendWithSurbRedundancyBatch(replyBatch, payload)).isOk

proc writeStream(
    self: MixTransport,
    session: TransportSession,
    stream: TransportStream,
    data: sink seq[byte],
): Future[void] {.async: (raises: [CancelledError, LPStreamError]).} =
  if stream.state != StreamState.Established:
    raise newException(LPStreamError, "MixTransport stream is not established")

  var offset = 0
  while offset < data.len:
    await stream.waitForOutboundCapacity()
    let chunkLength = min(MaxDataPayloadBytes, data.len - offset)
    var chunk = data[offset ..< offset + chunkLength]
    let reservedSequence = stream.reserveOutbound(chunk).valueOr:
      raise newException(LPStreamError, error)
    let frame = MixTransportFrame(
      version: MixTransportVersion,
      sessionId: session.sessionId,
      kind: FrameKind.Data,
      streamId: Opt.some(stream.streamId),
      sequence: Opt.some(reservedSequence),
      payload: Opt.some(move(chunk)),
    )
    await stream.submitOutbound(reservedSequence, self.sendStreamFrame(session, frame))
    if self.dataRetransmissionsEnabled:
      stream.scheduleOutboundRetransmission(
        reservedSequence, self.dataRetransmissionTimeout
      )
    offset += chunkLength
    stream.activity = true

proc finishRemoteSession(
    self: MixTransport, session: TransportSession
): Future[void] {.async: (raises: [CancelledError]).} =
  await self.removeAndShutdownSession(session)

proc finishRemoteStream(
    self: MixTransport, session: TransportSession, stream: TransportStream
): Future[void] {.async: (raises: []).} =
  stream.suppressRemoteTeardown()
  if stream.remoteReadEnded:
    # A graceful session Disconnect may follow before the application reads.
    self.retainClosingHandler(session, stream, stream.takeHandlerTask())
  discard session.removeStream(stream.streamId)
  await stream.close()
  if session.remoteDisconnectRequested and session.streamCount == 0:
    await noCancel self.finishRemoteSession(session)

proc startCloseTimer(
    self: MixTransport, session: TransportSession, stream: TransportStream
) =
  if not stream.missingRemoteData:
    return

  proc expire() {.async: (raises: [CancelledError]).} =
    await sleepAsync(self.streamCloseTimeout)
    # A chunk blocked on application backpressure is already in the bitmap.
    if not stream.closed and stream.missingRemoteData:
      stream.markIncompleteRemoteClose()
      await noCancel self.finishRemoteStream(session, stream)

  stream.trackStreamTask(expire())

proc runInboundDelivery(
    self: MixTransport, session: TransportSession, stream: TransportStream
) {.async: (raises: [CancelledError]).} =
  while not stream.closed:
    stream.clearInboundDataAvailable()
    while not stream.remoteCloseReady:
      var inbound = stream.takeNextInbound().valueOr:
        break
      try:
        await stream.pushData(move(inbound.payload))
      except LPStreamError:
        return
      stream.advanceReceiveWindow(inbound.sequence)
    if stream.remoteCloseReady:
      stream.markGracefulRemoteClose()
      await noCancel self.finishRemoteStream(session, stream)
      return
    await stream.waitForInboundData()

proc runAcknowledgements(
    self: MixTransport, session: TransportSession, stream: TransportStream
) {.async: (raises: [CancelledError]).} =
  while not stream.closed:
    await stream.waitForShouldSendAck()
    if stream.closed:
      return
    stream.clearShouldSendAck()
    let snapshot = stream.acknowledgementSnapshot()

    let frame = MixTransportFrame(
      version: MixTransportVersion,
      sessionId: session.sessionId,
      kind: FrameKind.Ack,
      streamId: Opt.some(stream.streamId),
      receiveBase: Opt.some(snapshot.receiveBase),
      acknowledgementBitmap: Opt.some(snapshot.acknowledgementBitmap),
    )
    if (await self.sendStreamFrame(session, frame)).isErr:
      return

proc runRetransmissions(
    self: MixTransport, session: TransportSession, stream: TransportStream
) {.async: (raises: [CancelledError]).} =
  while not stream.closed:
    stream.clearRetransmissionStateChanged()

    var retransmission = stream.takeDueOutboundRetransmission().valueOr:
      let deadline = stream.earliestRetransmissionDeadline().valueOr:
        await stream.waitForRetransmissionStateChange()
        continue
      let waitTime = deadline - Moment.now()
      if waitTime > ZeroDuration:
        discard await stream.waitForRetransmissionStateChange().withTimeout(waitTime)
      continue

    let frame = MixTransportFrame(
      version: MixTransportVersion,
      sessionId: session.sessionId,
      kind: FrameKind.Data,
      streamId: Opt.some(stream.streamId),
      sequence: Opt.some(retransmission.sequence),
      payload: Opt.some(move(retransmission.payload)),
    )
    let sent = await self.sendStreamFrame(session, frame)
    if sent.isErr:
      debug "Could not retransmit Data frame",
        sessionId = session.sessionId,
        streamId = stream.streamId,
        sequence = retransmission.sequence,
        error = sent.error
    stream.scheduleOutboundRetransmission(
      retransmission.sequence, self.dataRetransmissionTimeout
    )

proc configureStream(
    self: MixTransport, session: TransportSession, stream: TransportStream
) =
  let writeHandler: StreamWriteHandler = proc(
      data: sink seq[byte]
  ): Future[void] {.async: (raw: true, raises: [CancelledError, LPStreamError]).} =
    self.writeStream(session, stream, move(data))
  stream.setWriteHandler(writeHandler)
  let teardownHandler: StreamTeardownHandler = proc(
      reset: bool, finalSequence: SequenceNumber
  ): Future[void] {.async: (raises: []).} =
    let frame = MixTransportFrame(
      version: MixTransportVersion,
      sessionId: session.sessionId,
      kind: if reset: FrameKind.ResetStream else: FrameKind.CloseStream,
      streamId: Opt.some(stream.streamId),
      finalSequence:
        if reset:
          Opt.none(SequenceNumber)
        else:
          Opt.some(finalSequence),
    )
    discard await self.sendTeardownFrame(session, frame)
    await stream.cancelAndWaitForStreamTasks()
    discard session.removeStream(stream.streamId)
    if session.remoteDisconnectRequested and session.streamCount == 0:
      await noCancel self.finishRemoteSession(session)
  stream.setTeardownHandler(teardownHandler)
  stream.trackStreamTask(runInboundDelivery(self, session, stream))
  stream.trackStreamTask(runAcknowledgements(self, session, stream))
  if self.dataRetransmissionsEnabled:
    stream.trackStreamTask(runRetransmissions(self, session, stream))

proc handleData(self: MixTransport, frame: MixTransportFrame) {.gcsafe, raises: [].} =
  logScope:
    sessionId = frame.sessionId
    frameKind = frame.kind

  let session = self.sessions.get(frame.sessionId).valueOr:
    debug "discarding frame: session not found"
    return
  if session.state != SessionState.Established:
    debug "discarding frame: session not yet established"
    return
  let stream = session.getStream(frame.streamId.get()).valueOr:
    debug "discarding frame: stream not found"
    return
  if stream.state != StreamState.Established:
    debug "discarding frame: stream not yet established"
    return
  discard stream.receiveData(frame.sequence.get(), frame.payload.get())

proc handleAcknowledgement(
    self: MixTransport, frame: MixTransportFrame
) {.gcsafe, raises: [].} =
  let session = self.sessions.get(frame.sessionId).valueOr:
    debug "Dropping Ack frame for unknown session", sessionId = frame.sessionId
    return
  if session.state != SessionState.Established:
    debug "Dropping Ack frame because session is not established",
      sessionId = frame.sessionId, sessionState = session.state
    return
  let stream = session.getStream(frame.streamId.get()).valueOr:
    debug "Dropping Ack frame for unknown stream",
      sessionId = frame.sessionId, streamId = frame.streamId.get()
    return
  if stream.state != StreamState.Established:
    debug "Dropping Ack frame because stream is not established",
      sessionId = frame.sessionId,
      streamId = stream.streamId,
      streamState = stream.state
    return
  discard stream.applyAcknowledgement(
    frame.receiveBase.get(), frame.acknowledgementBitmap.get()
  )

proc handleTeardownFrame(
    self: MixTransport, frame: MixTransportFrame
): Future[void] {.async: (raises: [CancelledError]).} =
  let session = self.sessions.get(frame.sessionId).valueOr:
    if frame.kind == FrameKind.ResetSession and self.started and not self.stopping:
      self.recordEarlyResetSession(frame.sessionId)
      trace "Recorded early ResetSession for unknown session",
        sessionId = frame.sessionId
    else:
      debug "Dropping teardown frame for unknown session",
        sessionId = frame.sessionId, frameKind = frame.kind
    return

  case frame.kind
  of FrameKind.CloseStream, FrameKind.ResetStream:
    let stream = session.getStream(frame.streamId.get()).valueOr:
      debug "Dropping teardown frame for unknown stream",
        sessionId = frame.sessionId,
        streamId = frame.streamId.get(),
        frameKind = frame.kind
      return
    if frame.kind == FrameKind.ResetStream:
      stream.receiveRemoteReset()
      await noCancel self.finishRemoteStream(session, stream)
      return
    let firstClose = not stream.hasRemoteClose
    discard stream.receiveRemoteClose(frame.finalSequence.get()).valueOr:
      debug "Dropping invalid CloseStream frame",
        sessionId = frame.sessionId, streamId = frame.streamId.get(), error
      return
    if firstClose and stream.state == StreamState.Established:
      self.startCloseTimer(session, stream)
  of FrameKind.Disconnect:
    session.requestRemoteDisconnect()
    if session.streamCount == 0:
      await noCancel self.finishRemoteSession(session)
  of FrameKind.ResetSession:
    session.receiveRemoteReset()
    await noCancel self.finishRemoteSession(session)
    self.cancelClosingHandlers(session)
  else:
    discard

proc handleSurbSupply(
    self: MixTransport, frame: MixTransportFrame
) {.gcsafe, raises: [].} =
  let session = self.sessions.get(frame.sessionId).valueOr:
    debug "Dropping SurbSupply frame for unknown session", sessionId = frame.sessionId
    return
  if session.role != SessionRole.Recipient:
    debug "Dropping SurbSupply frame for session with unexpected role",
      sessionId = frame.sessionId, sessionRole = session.role
    return
  if session.state != SessionState.Established:
    debug "Dropping SurbSupply frame because session is not established",
      sessionId = frame.sessionId, sessionState = session.state
    return

  let firstSequence = frame.firstSurbSequence.get()
  for index, encodedSurb in frame.surbs:
    let sequence = firstSequence + SurbSupplySequence(index)
    let surb = encodedSurb.deserializeSurb().valueOr:
      continue
    discard session.acceptSurbSupply(sequence, surb)

proc sendStreamResponse(
    self: MixTransport,
    session: TransportSession,
    replyBatch: sink seq[SURB],
    streamId: StreamId,
    kind: FrameKind,
    rejectionReason = "",
): Future[bool] {.async: (raises: [CancelledError]).} =
  doAssert kind in {FrameKind.StreamAck, FrameKind.StreamReject}
  doAssert (kind == FrameKind.StreamReject) == (rejectionReason.len > 0)

  logScope:
    sessionId = session.sessionId
    streamId = streamId
    kind = kind

  let boundedRejectionReason =
    if rejectionReason.len > MaxStreamRejectionReasonBytes:
      rejectionReason[0 ..< MaxStreamRejectionReasonBytes]
    else:
      rejectionReason

  trace "sending stream response", rejectionReason = boundedRejectionReason
  var response = MixTransportFrame(
    version: MixTransportVersion,
    sessionId: session.sessionId,
    kind: kind,
    streamId: Opt.some(streamId),
    rejectionReason:
      if kind == FrameKind.StreamReject:
        Opt.some(boundedRejectionReason)
      else:
        Opt.none(string),
  )
  if session.role == SessionRole.Initiator:
    return (await self.sendStreamFrame(session, response)).isOk
  session.attachSurbSupplySnapshot(response)
  let payload = response.encode().valueOr:
    return false
  (await self.sendWithSurbRedundancyBatch(replyBatch, payload)).isOk

proc handleConnect(
    self: MixTransport, frame: MixTransportFrame
): Future[void] {.async: (raises: [CancelledError]).} =
  logScope:
    sessionId = frame.sessionId

  if not self.started or self.stopping:
    trace "ignoring Connect because transport is not running"
    return
  if self.sessions.get(frame.sessionId).isSome:
    trace "session already exists, ignoring connect"
    return
  if self.consumeEarlyResetSession(frame.sessionId):
    trace "ignoring Connect for session already reset"
    return

  var replyBatch = newSeqOfCap[SURB](DefaultReplySurbRedundancy)
  for index in 0 ..< DefaultReplySurbRedundancy:
    let surb = frame.surbs[index].deserializeSurb().valueOr:
      return
    replyBatch.add(surb)
  let session = self.sessions.addRecipientSession(frame.sessionId).valueOr:
    error "error registering session", error = error
    return

  var
    keepSession = false
    establishmentNotified = false
  defer:
    if not keepSession and self.sessions.get(frame.sessionId).get(nil) == session:
      let removed = self.sessions.remove(frame.sessionId)
      if removed.isSome and session.state != SessionState.Closed:
        await noCancel session.shutdown(waitForHandlers = false)
    if not establishmentNotified:
      session.notifyEstablished()

  session.initializeSurbSupply().isOkOr:
    return
  if frame.surbs.len > DefaultReplySurbRedundancy:
    let firstSequence = frame.firstSurbSequence.get()
    for index in DefaultReplySurbRedundancy ..< frame.surbs.len:
      let surb = frame.surbs[index].deserializeSurb().valueOr:
        continue
      let sequence =
        firstSequence + SurbSupplySequence(index - DefaultReplySurbRedundancy)
      discard session.acceptSurbSupply(sequence, surb)
  var acknowledgement = MixTransportFrame(
    version: MixTransportVersion, sessionId: frame.sessionId, kind: FrameKind.ConnectAck
  )
  session.attachSurbSupplySnapshot(acknowledgement)
  let payload = acknowledgement.encode().valueOr:
    return

  # Marks the session as established BEFORE sending out ACKs
  # or the other side might try to use it before it's ready
  # and have its frames dropped.
  self.sessions.establish(session, notify = false).isOkOr:
    return
  (await self.sendWithSurbRedundancyBatch(replyBatch, payload)).isOkOr:
    return

  if not self.isLiveEstablishedSession(session):
    if self.stopping and self.sessions.get(frame.sessionId).get(nil) == session:
      # ConnectAck was already sent while stop() is still ahead of
      # takeSessions(); keep the session registered so runStop sends
      # ResetSession to the initiator, while still suppressing Established.
      keepSession = true
    return
  keepSession = true
  establishmentNotified = true
  session.notifyEstablished()
  await self.publishSessionEvent(session, SessionEventKind.Established)

proc handleOpenStream(
    self: MixTransport, frame: MixTransportFrame
): Future[void] {.async: (raises: [CancelledError]).} =
  let session = self.sessions.get(frame.sessionId).valueOr:
    debug "Dropping OpenStream frame for unknown session", sessionId = frame.sessionId
    return
  if (
    session.role == SessionRole.Recipient and
    frame.surbs.len < DefaultReplySurbRedundancy
  ) or (session.role == SessionRole.Initiator and frame.surbs.len != 0):
    debug "Dropping OpenStream with invalid SURBs for session role",
      sessionId = frame.sessionId, sessionRole = session.role
    return
  if session.state != SessionState.Established:
    debug "Dropping OpenStream frame because session is not established",
      sessionId = frame.sessionId, sessionState = session.state
    return
  # Record the attempt before any await or protocol rejection. Removing its
  # stream later must not make a redundant OpenStream acceptable again.
  if not session.acceptInboundStreamOpening(frame.streamId.get()):
    debug "Dropping duplicate, old or invalid OpenStream",
      sessionId = frame.sessionId, streamId = frame.streamId.get()
    return

  var replyBatch = newSeqOfCap[SURB](DefaultReplySurbRedundancy)
  for index in 0 ..< min(frame.surbs.len, DefaultReplySurbRedundancy):
    let surb = frame.surbs[index].deserializeSurb().valueOr:
      return
    replyBatch.add(surb)
  if frame.surbs.len > DefaultReplySurbRedundancy:
    let firstSequence = frame.firstSurbSequence.get()
    for index in DefaultReplySurbRedundancy ..< frame.surbs.len:
      let surb = frame.surbs[index].deserializeSurb().valueOr:
        continue
      let sequence =
        firstSequence + SurbSupplySequence(index - DefaultReplySurbRedundancy)
      discard session.acceptSurbSupply(sequence, surb)

  let protocol = self.mix.switch.ms.lookupProtocol(frame.codec.get()).valueOr:
    discard await self.sendStreamResponse(
      session,
      move(replyBatch),
      frame.streamId.get(),
      FrameKind.StreamReject,
      "requested protocol is not supported",
    )
    return

  if not protocol.reserveIncoming(session.peerId):
    discard await self.sendStreamResponse(
      session,
      move(replyBatch),
      frame.streamId.get(),
      FrameKind.StreamReject,
      "requested protocol cannot accept another incoming stream",
    )
    return

  var keepReservation = false
  defer:
    if not keepReservation:
      protocol.releaseIncoming(session.peerId)

  let streamResult = session.addInboundStream(frame.streamId.get(), frame.codec.get())
  if streamResult.isErr:
    discard await self.sendStreamResponse(
      session,
      move(replyBatch),
      frame.streamId.get(),
      FrameKind.StreamReject,
      streamResult.error,
    )
    return
  let stream = streamResult.get()
  var keepStream = false
  defer:
    if not keepStream:
      discard session.removeStream(stream.streamId)
      await noCancel stream.shutdown()

  # Install the stream's Data delivery, acknowledgement, retransmission and
  # teardown machinery before the first StreamAck can reach the initiator.
  # The initiator may start using the stream as soon as that first redundant
  # acknowledgement arrives.
  self.configureStream(session, stream)
  stream.establish()
  if not await self.sendStreamResponse(
    session, move(replyBatch), stream.streamId, FrameKind.StreamAck
  ):
    return

  # The reply submission can outlive a reset or stop. A gracefully retired
  # stream can still have readable bytes waiting for its protocol handler.
  if not self.started or session.handlersAborted or
      (stream.closed and not stream.remoteReadEnded):
    return
  let handlerTask = self.runProtocolHandler(session, stream, protocol)
  # If the handler dies immediately, don't set it: the cleanup in
  # runProtocolHandler has already run, and will fail to clear it.
  if not handlerTask.finished:
    if stream.remoteReadEnded:
      self.retainClosingHandler(session, stream, handlerTask)
    else:
      stream.setHandlerTask(handlerTask)

  keepStream = true
  keepReservation = true

proc handleSurbStatusProbe(
    self: MixTransport, frame: MixTransportFrame
): Future[void] {.async: (raises: [CancelledError]).} =
  let session = self.sessions.get(frame.sessionId).valueOr:
    return
  if session.role != SessionRole.Recipient or session.state != SessionState.Established:
    return

  var replyBatch = newSeqOfCap[SURB](DefaultReplySurbRedundancy)
  for encodedSurb in frame.surbs:
    let surb = encodedSurb.deserializeSurb().valueOr:
      continue
    replyBatch.add(surb)
    if replyBatch.len == DefaultReplySurbRedundancy:
      break
  if replyBatch.len < DefaultReplySurbRedundancy:
    return

  var response = MixTransportFrame(
    version: MixTransportVersion,
    sessionId: session.sessionId,
    kind: FrameKind.SurbStatus,
  )
  session.attachSurbSupplySnapshot(response)
  let payload = response.encode().valueOr:
    return
  discard await self.sendWithSurbRedundancyBatch(replyBatch, payload)

proc handleDelivery(
    self: MixTransport, delivery: MixDelivery
): Future[void] {.async: (raises: [CancelledError]).} =
  let frame = MixTransportFrame.decode(delivery.payload).valueOr:
    error "failed to decode mix transport frame", error = error
    return

  traceInbound(frame)

  trace "handling request transport frame",
    frameKind = frame.kind, sessionId = frame.sessionId
  case frame.kind
  of FrameKind.Connect:
    await self.handleConnect(frame)
  of FrameKind.OpenStream:
    await self.handleOpenStream(frame)
  of FrameKind.StreamAck, FrameKind.StreamReject:
    await self.handleReplyFrame(frame)
  of FrameKind.Data:
    self.handleData(frame)
  of FrameKind.Ack:
    self.handleAcknowledgement(frame)
  of FrameKind.SurbSupply:
    self.handleSurbSupply(frame)
  of FrameKind.SurbStatusProbe:
    await self.handleSurbStatusProbe(frame)
  of FrameKind.CloseStream, FrameKind.ResetStream, FrameKind.Disconnect,
      FrameKind.ResetSession:
    await self.handleTeardownFrame(frame)
  else:
    discard

proc handleRawSurbReply(
    self: MixTransport, reply: RawSurbReply
): Future[RawSurbReplyDisposition] {.async: (raises: [CancelledError]).} =
  traceInbound(reply)
  if self.replyCredentials.isRetiredIdentifier(reply.identifier):
    return RawSurbReplyDisposition.Handled

  let recovered = self.replyCredentials.recoverReply(reply).valueOr:
    return RawSurbReplyDisposition.Handled

  if recovered.isSome:
    let value = recovered.get()
    let frame = MixTransportFrame.decode(value.payload).valueOr:
      return RawSurbReplyDisposition.Handled
    if frame.sessionId == value.sessionId:
      await self.handleReplyFrame(frame)
    return RawSurbReplyDisposition.Handled

  RawSurbReplyDisposition.Unhandled

proc newMixTransport*(
    mix: MixProtocol,
    connectTimeout = DefaultConnectTimeout,
    streamOpenTimeout = DefaultStreamOpenTimeout,
    dataRetransmissionTimeout = DefaultDataRetransmissionTimeout,
    surbSupplyRetransmissionTimeout = DefaultSurbSupplyRetransmissionTimeout,
    reverseActivityTimeout = DefaultReverseActivityTimeout,
    surbStatusProbeRetryInterval = DefaultSurbStatusProbeRetryInterval,
    maxSurbStatusProbeAttempts = DefaultMaxSurbStatusProbeAttempts,
    surbReplenishmentLowWatermark = DefaultSurbReplenishmentLowWatermark,
    enableDataRetransmissions = true,
    recipientSurbCapacity = DefaultRecipientSurbCapacity,
    streamCloseTimeout = DefaultStreamCloseTimeout,
    maxConcurrentConnectsPerDestination = DefaultMaxConcurrentConnectsPerDestination,
): MixTransport =
  doAssert not mix.isNil, "MixProtocol must not be nil"
  doAssert not mix.keyRotationEnabled(),
    "Mix key rotation is not supported by this MixTransport version"
  doAssert connectTimeout > ZeroDuration, "connect timeout must be positive"
  doAssert streamOpenTimeout > ZeroDuration, "stream open timeout must be positive"
  doAssert streamCloseTimeout > ZeroDuration, "stream close timeout must be positive"
  doAssert dataRetransmissionTimeout > ZeroDuration,
    "Data retransmission timeout must be positive"
  doAssert surbSupplyRetransmissionTimeout > ZeroDuration,
    "SURB supply retransmission timeout must be positive"
  doAssert reverseActivityTimeout > ZeroDuration,
    "reverse activity timeout must be positive"
  doAssert surbStatusProbeRetryInterval > ZeroDuration,
    "SURB status probe retry interval must be positive"
  doAssert maxSurbStatusProbeAttempts > 0,
    "maximum SURB status probe attempts must be positive"
  doAssert surbReplenishmentLowWatermark >= 0,
    "SURB replenishment low watermark must not be negative"
  doAssert surbReplenishmentLowWatermark < recipientSurbCapacity,
    "SURB replenishment low watermark must be below recipient capacity"
  doAssert recipientSurbCapacity >= MaxConnectSurbs - DefaultReplySurbRedundancy,
    "recipient SURB capacity must hold the Connect bootstrap supply"
  doAssert maxConcurrentConnectsPerDestination > 0,
    "maximum concurrent connects per destination must be positive"
  let surbSender: SurbSender = proc(
      surb: sink SURB, payload: sink seq[byte]
  ): Future[Result[void, string]] {.async: (raw: true, raises: [CancelledError]).} =
    mix.sendWithSurb(move(surb), move(payload))

  let destinationSender: DestinationSender = proc(
      destination: PeerId, info: Opt[MixPubInfo], payload: sink seq[byte]
  ): Future[Result[void, string]] {.async: (raw: true, raises: [CancelledError]).} =
    if info.isSome:
      return mix.send(info.get(), MixTransportCodec, move(payload))
    mix.send(MixDestination.exitNode(destination), MixTransportCodec, move(payload))

  MixTransport(
    mix: mix,
    addressDestinations: initTable[PeerId, MixPubInfo](),
    sessionAttemptKeys: initTable[PeerId, ConnectAttemptKey](),
    earlyResetSessions: initOrderedTable[PeerId, Moment](),
    pendingResetTasks: initTable[uint64, Future[void].Raising([])](),
    maxEarlyResetSessions: DefaultMaxEarlyResetSessions,
    earlyResetSessionTtl: DefaultEarlyResetSessionTtl,
    surbSender: surbSender,
    destinationSender: destinationSender,
    replyCredentials: ReplyCredentialStore.new(),
    sessions: newSessionStore(recipientSurbCapacity),
    sessionEventHandlers: initOrderedSet[SessionEventHandler](),
    publishedSessionIds: initHashSet[PeerId](),
    connectTimeout: connectTimeout,
    streamOpenTimeout: streamOpenTimeout,
    streamCloseTimeout: streamCloseTimeout,
    connectAttempts: newConnectAttemptCoordinator[
      ConnectAttemptKey, PeerId, TransportSession
    ](maxConcurrentConnectsPerDestination),
    dataRetransmissionTimeout: dataRetransmissionTimeout,
    surbSupplyRetransmissionTimeout: surbSupplyRetransmissionTimeout,
    reverseActivityTimeout: reverseActivityTimeout,
    surbStatusProbeRetryInterval: surbStatusProbeRetryInterval,
    maxSurbStatusProbeAttempts: maxSurbStatusProbeAttempts,
    surbReplenishmentLowWatermark: surbReplenishmentLowWatermark,
    dataRetransmissionsEnabled: enableDataRetransmissions,
  )

proc createReplySurbs(
    self: MixTransport, destination: PeerId, sessionId: PeerId, count: int
): Result[PreparedReplySurbs, string] =
  let mixDestination = MixDestination.exitNode(destination)
  var prepared = PreparedReplySurbs(
    encoded: newSeqOfCap[seq[byte]](count),
    identifiers: newSeqOfCap[SURBIdentifier](count),
  )

  var credentials = newSeqOfCap[ReplyCredential](count)
  defer:
    for credential in credentials.mitems:
      credential.wipe()
  for _ in 0 ..< count:
    var created = self.mix.createSurb(mixDestination)
    if created.isErr:
      return err("could not create SURB: " & created.error)
    defer:
      created.get().credential.wipe()
    let encoded = created.get().surb.serializeSurb().valueOr:
        return err("could not serialize SURB: " & error)
    prepared.encoded.add(encoded)
    prepared.identifiers.add(created.get().credential.identifier)
    credentials.add(move(created.get().credential))

  self.replyCredentials.add(sessionId, credentials).isOkOr:
    return err("could not register reply credentials: " & error)

  ok(prepared)

proc retireReplyCredentials(
    self: MixTransport, identifiers: openArray[SURBIdentifier]
) =
  for identifier in identifiers:
    self.replyCredentials.consume(identifier)

proc sendSurbSupply(
    self: MixTransport,
    session: TransportSession,
    firstSequence: SurbSupplySequence,
    encodedSurbs: seq[seq[byte]],
): Future[void] {.async: (raises: [CancelledError]).} =
  let frame = MixTransportFrame(
    version: MixTransportVersion,
    sessionId: session.sessionId,
    kind: FrameKind.SurbSupply,
    firstSurbSequence: Opt.some(firstSequence),
    surbs: encodedSurbs,
  )
  let sent = await self.sendStreamFrame(session, frame)
  if sent.isErr:
    debug "Could not send SURB supply",
      sessionId = session.sessionId, firstSequence, error = sent.error
  session.scheduleSurbSupplyRetransmission(
    firstSequence, encodedSurbs.len, self.surbSupplyRetransmissionTimeout
  )

proc createAndSendSurbSupply(
    self: MixTransport, session: TransportSession, count: int
): Future[bool] {.async: (raises: [CancelledError]).} =
  let destination = session.destination.valueOr:
    return false
  let prepared = self.createReplySurbs(destination, session.sessionId, count).valueOr:
    debug "Could not create SURB supply", sessionId = session.sessionId, error
    return false
  let firstSequence = session.registerSurbSupply(prepared.encoded, prepared.identifiers).valueOr:
    self.retireReplyCredentials(prepared.identifiers)
    debug "Could not register SURB supply", sessionId = session.sessionId, error
    return false
  await self.sendSurbSupply(session, firstSequence, prepared.encoded)
  true

proc retransmitSurbSupply(
    self: MixTransport,
    session: TransportSession,
    sequence: SurbSupplySequence,
    encodedSurb: seq[byte],
): Future[void] {.async: (raises: [CancelledError]).} =
  await self.sendSurbSupply(session, sequence, @[encodedSurb])

proc sendSurbStatusProbe(
    self: MixTransport, session: TransportSession
): Future[void] {.async: (raises: [CancelledError]).} =
  let destination = session.destination.valueOr:
    return
  let prepared = self.createReplySurbs(
    destination, session.sessionId, DefaultReplySurbRedundancy
  ).valueOr:
    debug "Could not create SURB status probe reply paths",
      sessionId = session.sessionId, error
    return
  let probe = MixTransportFrame(
    version: MixTransportVersion,
    sessionId: session.sessionId,
    kind: FrameKind.SurbStatusProbe,
    surbs: prepared.encoded,
  )
  (await self.sendStreamFrame(session, probe)).isOkOr:
    self.retireReplyCredentials(prepared.identifiers)
    return

proc runSurbSupplier(
    self: MixTransport, session: TransportSession
) {.async: (raises: [CancelledError]), gcsafe.} =
  defer:
    session.clearSurbSupplierTask()

  var replenishing = false
  session.noteReverseActivity(self.reverseActivityTimeout)
  while session.state == SessionState.Established:
    session.clearSurbSupplyStateChanged()

    let probeWait = session.timeUntilSurbStatusProbe()
    let statusProbeIsDue = probeWait.isSome and probeWait.get() <= ZeroDuration
    if statusProbeIsDue:
      if session.unansweredSurbStatusProbeCount >= self.maxSurbStatusProbeAttempts:
        error "MixTransport session did not respond to SURB status probes",
          sessionId = session.sessionId,
          attempts = session.unansweredSurbStatusProbeCount
        session.clearSurbSupplierTask()
        await self.removeAndShutdownSession(session)
        self.cancelClosingHandlers(session)
        return
      session.recordSurbStatusProbeAttempt(self.surbStatusProbeRetryInterval)
      await self.sendSurbStatusProbe(session)
      continue

    if replenishing and session.availableSurbSupplySlots == 0:
      trace "Completed SURB replenishment cycle",
        sessionId = session.sessionId,
        projectedInventory = session.estimatedRemoteSurbInventory
      replenishing = false
    elif not replenishing and
        session.isSurbReplenishmentDue(self.surbReplenishmentLowWatermark):
      trace "Starting SURB replenishment cycle",
        sessionId = session.sessionId,
        projectedInventory = session.estimatedRemoteSurbInventory,
        lowWatermark = self.surbReplenishmentLowWatermark,
        availableSlots = session.availableSurbSupplySlots
      replenishing = true

    if replenishing and session.availableSurbSupplySlots > 0:
      let count = min(MaxSurbSupplyPerFrame, session.availableSurbSupplySlots)
      if await self.createAndSendSurbSupply(session, count):
        continue

    let retransmission = session.takeDueSurbSupplyRetransmission()
    if retransmission.isSome:
      let value = retransmission.get()
      discard self.replyCredentials.purgeExpired()
      if self.replyCredentials.get(value.credentialIdentifier).isNone:
        session.removePendingSurbSupply(value.sequence)
        debug "Discarding pending SURB supply without an active reply credential",
          sessionId = session.sessionId, sequence = value.sequence
        continue
      await self.retransmitSurbSupply(session, value.sequence, value.encodedSurb)
      continue

    var waitTime = Opt.none(Duration)
    let earliestDeadline = session.earliestSurbSupplyRetransmission()
    if earliestDeadline.isSome:
      let deadline = earliestDeadline.get()
      waitTime = Opt.some(
        if deadline <= Moment.now():
          ZeroDuration
        else:
          deadline - Moment.now()
      )
    if probeWait.isSome:
      let value = probeWait.get()
      if waitTime.isNone or value < waitTime.get():
        waitTime = Opt.some(value)

    if waitTime.isSome:
      let value = waitTime.get()
      if value <= ZeroDuration:
        continue
      discard await session.waitForSurbSupplyStateChange().withTimeout(value)
      continue
    await session.waitForSurbSupplyStateChange()

proc startSurbSupplier(
    self: MixTransport, session: TransportSession
) {.gcsafe, raises: [].} =
  let task = self.runSurbSupplier(session)
  if not task.finished:
    session.setSurbSupplierTask(task)

proc createConnectFrame(
    self: MixTransport, destination: PeerId, session: TransportSession
): Result[MixTransportFrame, string] =
  var frame = MixTransportFrame(
    version: MixTransportVersion, sessionId: session.sessionId, kind: FrameKind.Connect
  )
  let surbCount = MaxConnectSurbs
  if surbCount < DefaultReplySurbRedundancy:
    return err("Connect frame cannot hold one reply redundancy batch")
  let prepared = self.createReplySurbs(destination, session.sessionId, surbCount).valueOr:
    return err("could not prepare Connect reply SURBs: " & error)
  frame.surbs = prepared.encoded

  let suppliedCount = surbCount - DefaultReplySurbRedundancy
  if suppliedCount > 0:
    let firstSequence = session.registerInitialSurbSupply(
      prepared.encoded.toOpenArray(DefaultReplySurbRedundancy, prepared.encoded.high),
      prepared.identifiers.toOpenArray(
        DefaultReplySurbRedundancy, prepared.identifiers.high
      ),
    ).valueOr:
      return err("could not register initial SURB supply: " & error)
    frame.firstSurbSequence = Opt.some(firstSequence)

  ok(frame)

proc getExisting(
    self: MixTransport, destination: PeerId
): Opt[TransportSession] {.nimcall, gcsafe.} =
  if not self.started or self.stopping:
    return Opt.none(TransportSession)
  let bySessionId = self.sessions.get(destination)
  if bySessionId.isSome:
    let existing = bySessionId.get()
    if existing.role == SessionRole.Recipient and
        existing.state == SessionState.Established:
      return Opt.some(existing)
  let byDestination = self.sessions.getByDestination(destination)
  if byDestination.isSome:
    let existing = byDestination.get()
    if existing.state == SessionState.Established:
      return Opt.some(existing)
  return Opt.none(TransportSession)

proc connectInternal(
    self: MixTransport,
    destination: PeerId,
    attemptKey: ConnectAttemptKey,
    info: Opt[MixPubInfo] = Opt.none(MixPubInfo),
): Future[Result[TransportSession, string]] {.async: (raises: [CancelledError]).} =
  if not self.started or self.stopping:
    return err("MixTransport is not started")
  let sessionId = PeerId.random(self.mix.switch.rng).valueOr:
    return err("could not generate session identifier: " & $error)
  let session = self.sessions.addInitiatorSession(destination, sessionId).valueOr:
    let existing = self.getExisting(destination)
    if existing.isSome:
      await existing.get().waitUntilEstablished()
      if self.isLiveEstablishedSession(existing.get()):
        return ok(existing.get())
    return err(error)

  self.sessionAttemptKeys[sessionId] = attemptKey
  if info.isSome:
    self.addressDestinations[sessionId] = info.get()

  var
    keepSession = false
    connectSendAttempted = false
  defer:
    self.sessionAttemptKeys.del(sessionId)
    if not keepSession and
        not (
          session.state == SessionState.Established and
          self.sessions.get(sessionId).get(nil) == session
        ):
      self.addressDestinations.del(sessionId)
      let removed = self.sessions.remove(sessionId)
      discard self.replyCredentials.removeSession(sessionId)
      if removed.isSome and session.state != SessionState.Closed:
        await noCancel session.shutdown(waitForHandlers = false)
      if removed.isSome and connectSendAttempted and self.started and
          not self.stopping:
        let winner = self.getExisting(destination)
        if winner.isSome:
          let winnerInfo = self.destinationInfo(winner.get().sessionId)
          self.scheduleBestEffortReset(destination, sessionId, winnerInfo)

  let frame = self.createConnectFrame(destination, session).valueOr:
    return err(error)
  let payload = frame.encode().valueOr:
    return err("could not encode Connect frame: " & error)

  traceOutbound(frame)
  connectSendAttempted = true
  (await self.sendToDestination(destination, session.sessionId, payload)).isOkOr:
    return err("could not send Connect frame: " & error)

  let suppliedCount = frame.surbs.len - DefaultReplySurbRedundancy
  if suppliedCount > 0:
    session.scheduleSurbSupplyRetransmission(
      frame.firstSurbSequence.get(), suppliedCount, self.surbSupplyRetransmissionTimeout
    )

  if not await session.waitUntilEstablished().withTimeout(self.connectTimeout):
    if self.isLiveEstablishedSession(session):
      keepSession = true
      await session.waitUntilEstablished()
      if self.isLiveEstablishedSession(session):
        return ok(session)
      return err("MixTransport session closed while connecting")
    let existing = self.getExisting(destination)
    if existing.isSome:
      if existing.get() == session:
        keepSession = true
      await existing.get().waitUntilEstablished()
      if self.isLiveEstablishedSession(existing.get()):
        return ok(existing.get())
    return err("MixTransport connect timed out")

  if self.isLiveEstablishedSession(session):
    keepSession = true
    return ok(session)

  let existing = self.getExisting(destination)
  if existing.isSome:
    if existing.get() == session:
      keepSession = true
    await existing.get().waitUntilEstablished()
    if self.isLiveEstablishedSession(existing.get()):
      return ok(existing.get())
  err("MixTransport session closed while connecting")

proc connect*(
    self: MixTransport, destination: PeerId, addrs: seq[MultiAddress]
): Future[Result[TransportSession, string]] {.async: (raises: [CancelledError]).} =
  if not self.started or self.stopping:
    return err("MixTransport is not started")

  # Candidate order is preserved intentionally in ConnectAttemptKey so callers
  # with different fallback priorities (e.g. [good, bad] vs [bad, good]) do not
  # block behind another caller's leading failing address.
  var
    candidates: seq[MixPubInfo]
    canonicalCandidates: seq[CanonicalMixCandidate]
    seenCandidates = initHashSet[CanonicalMixCandidate]()
    lastError = "no usable mix address"
  for address in addrs:
    let mixinfo = MixPubInfo.fromMixAddress(address, Opt.some(destination)).valueOr:
      lastError = error
      continue
    let canonical = canonicalCandidate(mixinfo)
    if canonical notin seenCandidates:
      seenCandidates.incl(canonical)
      candidates.add(mixinfo)
      canonicalCandidates.add(canonical)

  if addrs.len > 0 and candidates.len == 0:
    return err(lastError)

  if candidates.len == 0 and not self.mix.nodePool.isNil:
    let poolInfo = self.mix.nodePool.get(destination)
    if poolInfo.isSome:
      candidates.add(poolInfo.get())
      canonicalCandidates.add(canonicalCandidate(poolInfo.get()))

  let attemptKey = ConnectAttemptKey(
    destination: destination, candidates: move(canonicalCandidates)
  )

  let withMixInfo: ConnectOperation[ConnectAttemptKey, TransportSession] = proc(
      key: ConnectAttemptKey
  ): Future[Result[TransportSession, string]] {.async: (raises: [CancelledError]).} =
    if not self.started or self.stopping:
      return err("MixTransport is not started")
    if candidates.len == 0:
      return await self.connectInternal(destination, key)
    var failure: string
    for candidate in candidates:
      if not self.started or self.stopping:
        return err("MixTransport is not started")
      let existing = self.getExisting(destination)
      if existing.isSome:
        await existing.get().waitUntilEstablished()
        if self.isLiveEstablishedSession(existing.get()):
          return ok(existing.get())
      let attempt = await self.connectInternal(destination, key, Opt.some(candidate))
      if attempt.isOk:
        return attempt
      failure = attempt.error
    return err(failure)

  let paGetExisting: ExistingConnectionLookup[PeerId, TransportSession] = proc(
      p: PeerId
  ): Opt[TransportSession] =
    getExisting(self, p)

  trace "connect requested", destination, candidateCount = candidates.len
  let (session, existing) = (
    await self.connectAttempts.connect(
      attemptKey, destination, withMixInfo, paGetExisting
    )
  ).valueOr:
    return err(error)

  if existing:
    if session.role == SessionRole.Recipient:
      # Recipient marks a session Established before sending ConnectAck so
      # early inbound frames are accepted, and signals established once the
      # ACK batch succeeds (before publishing Established). Waiting here
      # prevents returning or publishing a session whose ACK failed or was
      # removed by stop(), without deadlocking recipient Established handlers.
      await session.waitUntilEstablished()
    # Do not await waitUntilEstablished() for an existing initiator session:
    # Chronos cannot distinguish a re-entrant connect/dial inside an
    # Established handler from a concurrent external caller, so awaiting here
    # would deadlock the callback. Matching base behavior, concurrent callers
    # may therefore receive an established initiator session while its
    # Established handlers are still running.
    if not self.isLiveEstablishedSession(session):
      return err("MixTransport session closed while connecting")
    await self.publishSessionEvent(session, SessionEventKind.Established)

  if not self.isLiveEstablishedSession(session):
    return err("MixTransport session closed while connecting")

  ok(session)

proc connect*(
    self: MixTransport, destination: PeerId
): Future[Result[TransportSession, string]] {.async: (raises: [CancelledError]).} =
  await self.connect(destination, @[])

proc sendOpenStream(
    self: MixTransport, session: TransportSession, stream: TransportStream
): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
  var frame = MixTransportFrame(
    version: MixTransportVersion,
    sessionId: session.sessionId,
    kind: FrameKind.OpenStream,
    streamId: Opt.some(stream.streamId),
    codec: Opt.some(stream.codec),
  )
  if session.role == SessionRole.Recipient:
    return await self.sendStreamFrame(session, frame)
  let destination = session.destination.get()
  let
    suppliedCount = min(
      MaxOpenStreamSurbs - DefaultReplySurbRedundancy, session.availableSurbSupplySlots
    )
    surbCount = DefaultReplySurbRedundancy + suppliedCount
  let prepared = self.createReplySurbs(destination, session.sessionId, surbCount).valueOr:
    return err("could not prepare OpenStream reply SURBs: " & error)
  frame.surbs = prepared.encoded

  var firstSupplySequence = Opt.none(SurbSupplySequence)
  var keepReplyCredentials = false
  defer:
    if not keepReplyCredentials:
      self.retireReplyCredentials(prepared.identifiers)
      if firstSupplySequence.isSome:
        session.removePendingSurbSupply(firstSupplySequence.get(), suppliedCount)

  if suppliedCount > 0:
    let firstSequence = session.registerSurbSupply(
      prepared.encoded.toOpenArray(DefaultReplySurbRedundancy, prepared.encoded.high),
      prepared.identifiers.toOpenArray(
        DefaultReplySurbRedundancy, prepared.identifiers.high
      ),
    ).valueOr:
      return err("could not register OpenStream SURB supply: " & error)
    firstSupplySequence = Opt.some(firstSequence)
    frame.firstSurbSequence = firstSupplySequence

  let payload = frame.encode().valueOr:
    return err("could not encode OpenStream frame: " & error)

  traceOutbound(frame)
  (await self.sendToDestination(destination, session.sessionId, payload)).isOkOr:
    return err("could not send OpenStream frame: " & error)

  keepReplyCredentials = true
  if firstSupplySequence.isSome:
    session.scheduleSurbSupplyRetransmission(
      firstSupplySequence.get(), suppliedCount, self.surbSupplyRetransmissionTimeout
    )

  ok()

proc dial*(
    self: MixTransport, destination: PeerId, addrs: seq[MultiAddress], codec: string
): Future[Result[TransportStream, string]] {.async: (raises: [CancelledError]).} =
  if not self.started or self.stopping:
    return err("MixTransport is not started")
  if codec.len == 0:
    return err("stream codec must not be empty")
  if codec.len > MaxCodecBytes:
    return err("stream codec is too long")

  let session = (await self.connect(destination, addrs)).valueOr:
    return err(error)
  let stream = session.addOutboundStream(codec).valueOr:
    return err(error)
  var keepStream = false
  defer:
    if not keepStream:
      discard session.removeStream(stream.streamId)
      await noCancel stream.shutdown()

  (await self.sendOpenStream(session, stream)).isOkOr:
    return err(error)

  if not await stream.waitUntilResolved().withTimeout(self.streamOpenTimeout):
    return err("MixTransport stream opening timed out")
  if stream.closed:
    return err("MixTransport stream closed while opening")
  if stream.state == StreamState.Rejected:
    return err(stream.rejectionReason)

  self.configureStream(session, stream)
  keepStream = true
  ok(stream)

proc dial*(
    self: MixTransport, destination: PeerId, codec: string
): Future[Result[TransportStream, string]] {.async: (raises: [CancelledError]).} =
  await self.dial(destination, @[], codec)

proc disconnect*(
    self: MixTransport, session: TransportSession
): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
  if not self.started or self.stopping:
    return err("MixTransport is not started")
  if self.sessions.get(session.sessionId).get(nil) != session:
    return err("session is not registered by this transport")
  if session.state != SessionState.Established:
    return err("session is not established")
  if session.streamCount != 0:
    return err("cannot disconnect a session while it has active streams")

  let frame = MixTransportFrame(
    version: MixTransportVersion,
    sessionId: session.sessionId,
    kind: FrameKind.Disconnect,
  )
  if not await self.sendTeardownFrame(session, frame):
    return err("could not send Disconnect frame")

  await self.removeAndShutdownSession(session)
  ok()

proc resetSession*(
    self: MixTransport, session: TransportSession
): Future[void] {.async: (raises: [CancelledError]).} =
  if self.sessions.get(session.sessionId).get(nil) != session:
    return
  let frame = MixTransportFrame(
    version: MixTransportVersion,
    sessionId: session.sessionId,
    kind: FrameKind.ResetSession,
  )
  discard await self.sendTeardownFrame(session, frame)
  await noCancel self.removeAndShutdownSession(session, waitForHandlers = false)
  self.cancelClosingHandlers(session)

proc start*(
    self: MixTransport
): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
  while not self.stopTeardownFuture.isNil:
    await self.stopTeardownFuture.join()
  if self.started:
    return ok()

  let deliveryHandler: MixDeliveryHandler = proc(
      delivery: MixDelivery
  ): Future[void] {.async: (raw: true, raises: [CancelledError]).} =
    self.handleDelivery(delivery)

  self.mix.registerMixDeliveryHandler(MixTransportCodec, deliveryHandler).isOkOr:
    return err(error)

  let rawSurbReplyHandler: RawSurbReplyHandler = proc(
      reply: RawSurbReply
  ): Future[RawSurbReplyDisposition] {.async: (raw: true, raises: [CancelledError]).} =
    self.handleRawSurbReply(reply)

  self.mix.registerRawSurbReplyHandler(rawSurbReplyHandler).isOkOr:
    self.mix.unregisterMixDeliveryHandler(MixTransportCodec)
    return err(error)

  self.started = true
  ok()

proc runStop(
    self: MixTransport,
    stopTeardownDone: Future[void].Raising([]),
    stopDone: Future[void].Raising([]),
): Future[void] {.async: (raises: []).} =
  var sessions: seq[TransportSession]
  try:
    try:
      await self.connectAttempts.cancelAll("MixTransport stopped during connection attempt")

      var resetTasks =
        newSeqOfCap[Future[void].Raising([])](self.pendingResetTasks.len)
      for task in self.pendingResetTasks.values:
        resetTasks.add(task)
      self.pendingResetTasks.clear()
      for task in resetTasks:
        await noCancel task.cancelAndWait()

      sessions = self.sessions.takeSessions()
      for session in sessions:
        session.markHandlersAborted()
        let frame = MixTransportFrame(
          version: MixTransportVersion,
          sessionId: session.sessionId,
          kind: FrameKind.ResetSession,
        )
        discard await noCancel self.sendTeardownFrame(session, frame)

      self.mix.unregisterRawSurbReplyHandler()
      self.mix.unregisterMixDeliveryHandler(MixTransportCodec)
      var shutdownTasks = newSeqOfCap[Future[void]](sessions.len)
      for session in sessions:
        shutdownTasks.add(
          self.removeAndShutdownSession(
            session, waitForHandlers = false, publishClosed = false
          )
        )
      if shutdownTasks.len > 0:
        checkFutures(await noCancel allFinished(shutdownTasks))
      self.addressDestinations.clear()
      self.sessionAttemptKeys.clear()
      self.earlyResetSessions.clear()
      self.replyCredentials.clear()
      self.started = false
      self.cancelClosingHandlers()
    finally:
      self.stopping = false
      if self.stopTeardownFuture == stopTeardownDone:
        self.stopTeardownFuture = nil
      if self.stopFuture == stopDone:
        self.stopFuture = nil
      if not stopTeardownDone.finished:
        stopTeardownDone.complete()

    # Publish Closed session events after transport-owned teardown completes and
    # both stop futures are cleared from self so Closed handlers can safely await
    # stop() or start() without deadlocking, while the initiating stop() and any
    # overlapping stop() callers that joined during teardown wait on stopDone
    # until all Closed handlers finish.
    if sessions.len > 0:
      var closeEventTasks = newSeqOfCap[Future[void]](sessions.len)
      for session in sessions:
        closeEventTasks.add(self.publishSessionEvent(session, SessionEventKind.Closed))
      checkFutures(await noCancel allFinished(closeEventTasks))
  finally:
    if not stopDone.finished:
      stopDone.complete()

proc stop*(self: MixTransport): Future[void] {.async: (raises: [CancelledError]).} =
  if not self.stopFuture.isNil:
    await self.stopFuture.join()
    return
  if not self.started:
    return

  let
    stopTeardownDone = Future[void].Raising([]).init(
      "mix-transport.stop-teardown", {FutureFlag.OwnCancelSchedule}
    )
    stopDone = Future[void].Raising([]).init(
      "mix-transport.stop", {FutureFlag.OwnCancelSchedule}
    )
  self.stopping = true
  self.stopTeardownFuture = stopTeardownDone
  self.stopFuture = stopDone
  let stopTask = self.runStop(stopTeardownDone, stopDone)
  await stopTask.join()

{.pop.}
