# SPDX-License-Identifier: MIT

{.used.}

import std/[importutils, tables, unittest]

import chronicles, chronos, results
import stew/byteutils
import
  libp2p/[
    builders,
    crypto/crypto,
    crypto/secp,
    peerid,
    peerstore,
    protocols/protocol,
    stream/connection,
    switch,
    utils/opt,
  ]
import libp2p_mix
import libp2p_mix/pool
import libp2p_mix/delay_strategy
import libp2p_mix/serialization
import libp2p_mix/curve25519
import protobuf_serialization

import libp2p_mix_transport
import libp2p_mix_transport/[connect_attempts, reply_credentials]
import libp2p_mix_transport/transport {.all.}

import ./logging

privateAccess(MixProtocol)
privateAccess(MixTransport)
privateAccess(PreparedReplySurbs)

proc createMixNodes(
    count: int, initiatorRing = Opt.none(MixKeyRing)
): seq[MixProtocol] =
  # Every node is a normal Mix relay. The first and last nodes will also run
  # MixTransport, while the middle nodes provide independent forward and
  # return paths for the actual handshake.
  let
    rng = newRng()
    nodeInfos = MixNodeInfo.generateRandomMany(count, rng)

  for i, nodeInfo in nodeInfos:
    let
      privateKey = PrivateKey(scheme: Secp256k1, skkey: nodeInfo.libp2pPrivKey)
      switch = SwitchBuilder
        .new()
        .withRng(rng)
        .withPrivateKey(privateKey)
        .withAddress(nodeInfo.multiAddr)
        .withTcpTransport()
        .withMplex()
        .withNoise()
        .build()
      mix = MixProtocol.new(
        nodeInfo,
        switch,
        keyRing = (if i == 0: initiatorRing else: Opt.none(MixKeyRing)),
        # Cryptographic routing remains real, but deterministic zero delays
        # keep this transport test focused on delivery rather than timing.
        delayStrategy = Opt.some(DelayStrategy(NoSamplingDelayStrategy.new(rng))),
      )

    mix.nodePool.add(nodeInfos.includeAllExcept(nodeInfo))
    switch.mount(mix)
    result.add(mix)

proc testSurb(marker: byte): SURB =
  var key = newSeq[byte](k)
  for value in key.mitems:
    value = marker

  SURB(
    hop: Hop.init(newSeq[byte](AddrSize)),
    header: Header.init(
      newSeq[byte](AlphaSize), newSeq[byte](BetaSize), newSeq[byte](GammaSize)
    ),
    key: move(key),
  )

const
  TestCodec = "/mix-transport/test/1.0.0"
  UnsupportedCodec = "/mix-transport/unsupported/1.0.0"
  TestRequest = "request through MixTransport"
  TestResponse = "response through MixTransport"
  TestOperationTimeout = 15.seconds

type ProtocolInvocation = object
  stream: Stream
  selectedCodec: string

proc newTestProtocol(
    codec: string,
    invocations: AsyncQueue[ProtocolInvocation],
    requests: AsyncQueue[seq[byte]],
    keepHandlerRunning: AsyncEvent,
): LPProtocol =
  let handler: LPProtoHandler = proc(
      stream: Stream, selectedCodec: string
  ): Future[void] {.async: (raises: [CancelledError]).} =
    await invocations.put(
      ProtocolInvocation(stream: stream, selectedCodec: selectedCodec)
    )
    try:
      let request = await stream.readLp(1024)
      await requests.put(request)
      await stream.writeLp(TestResponse)
    except LPStreamError:
      await requests.put(@[])
    await keepHandlerRunning.wait()
  LPProtocol.new(@[codec], handler)

type RoundTripOutcome = object
  destination: PeerId
  session: TransportSession
  establishedSessionState: SessionState
  reused: TransportSession
  initiatorStream: TransportStream
  recipientStream: TransportStream
  initialRecipientReplySurbs: int
  recipientReplySurbs: int
  rejectionError: string
  initiatorStreamCount: int
  recipientStreamCount: int
  replyDispositions: seq[RawSurbReplyDisposition]
  handlerPeerId: PeerId
  handlerCodec: string
  handlerReceivedStream: bool
  receivedRequest: seq[byte]
  receivedResponse: seq[byte]
  initiatorSessionEvents: seq[SessionEvent]
  recipientSessionEvents: seq[SessionEvent]

proc delayAcknowledgementCopies(transport: MixTransport, interAckDelay: Duration) =
  let originalSurbSender = transport.surbSender
  transport.surbSender = proc(
      surb: sink SURB, payload: sink seq[byte]
  ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
    let
      frame = MixTransportFrame.decode(payload).get()
      isAcknowledgement =
        frame.kind == FrameKind.ConnectAck or frame.kind == FrameKind.StreamAck
      sendResult = await originalSurbSender(move(surb), move(payload))

    if isAcknowledgement:
      info "delaying next ack send", duration = $interAckDelay, frameKind = frame.kind
      await sleepAsync(interAckDelay)

    sendResult

type ConnectionMode {.pure.} = enum
  PeerIdConnect
  PeerIdDial
  AddressConnect
  AddressDial

proc establishSessionAndStream(
    interAckDelay: Opt[Duration] = Opt.none(Duration),
    mode: ConnectionMode = ConnectionMode.PeerIdConnect,
): Future[RoundTripOutcome] {.async: (raises: [CancelledError, LPError]).} =
  let
    nodes = createMixNodes(5)
    initiatorMix = nodes[0]
    recipientMix = nodes[^1]
    initiator = newMixTransport(
      initiatorMix,
      connectTimeout = TestOperationTimeout,
      streamOpenTimeout = TestOperationTimeout,
    )
    initiatorSessionEvents = newAsyncQueue[SessionEvent]()
    recipientSessionEvents = newAsyncQueue[SessionEvent]()
    recipient = newMixTransport(
      recipientMix,
      connectTimeout = TestOperationTimeout,
      streamOpenTimeout = TestOperationTimeout,
    )

  if interAckDelay.isSome:
    recipient.delayAcknowledgementCopies(interAckDelay.get())

  let initiatorSessionEventHandler: SessionEventHandler = proc(
      event: SessionEvent
  ): Future[void] {.async: (raises: [CancelledError]).} =
    await initiatorSessionEvents.put(event)
  let recipientSessionEventHandler: SessionEventHandler = proc(
      event: SessionEvent
  ): Future[void] {.async: (raises: [CancelledError]).} =
    await recipientSessionEvents.put(event)
  initiator.addSessionEventHandler(initiatorSessionEventHandler)
  recipient.addSessionEventHandler(recipientSessionEventHandler)

  # StreamAck confirms that the recipient has a mounted handler for the
  # requested application codec. The handler remains active until transport
  # teardown so the test can inspect the connection passed to it.
  let
    protocolInvocations = newAsyncQueue[ProtocolInvocation]()
    receivedRequests = newAsyncQueue[seq[byte]]()
    keepHandlerRunning = newAsyncEvent()
  recipientMix.switch.mount(
    newTestProtocol(
      TestCodec, protocolInvocations, receivedRequests, keepHandlerRunning
    )
  )

  for node in nodes:
    await node.switch.start()
    await node.start()

  defer:
    await initiator.stop()
    await recipient.stop()
    for node in nodes:
      await node.stop()
      await node.switch.stop()

  (await initiator.start()).expect("could not start initiating transport")
  (await recipient.start()).expect("could not start recipient transport")

  # Observe the handler installed by MixTransport without changing its result.
  # Waiting for both observations gives teardown an exact synchronization point
  # after both redundant replies have completed their return paths.
  let
    originalHandler = initiatorMix.rawSurbReplyHandler
    observedReplies = newAsyncQueue[RawSurbReplyDisposition]()
  let observingHandler: RawSurbReplyHandler = proc(
      reply: RawSurbReply
  ): Future[RawSurbReplyDisposition] {.async: (raises: [CancelledError]).} =
    let disposition = await originalHandler(reply)
    await observedReplies.put(disposition)
    disposition
  initiatorMix.rawSurbReplyHandler = observingHandler

  # Exercise three public API paths through the same live network. The address
  # cases must discover the destination from the supplied address, so remove it
  # from the initiator's relay pool before making either call.
  let destination = recipientMix.switch.peerInfo.peerId
  var addrs: seq[MultiAddress]
  if mode in {ConnectionMode.AddressConnect, ConnectionMode.AddressDial}:
    # The first candidate is deliberately not a mix address, to exercise
    # skipping unusable candidates before trying the advertised destination.
    addrs = @[
      MultiAddress.init("/ip4/127.0.0.1/tcp/1").expect("non-mix address"),
      recipientMix.mixNodeInfo.toMixPubInfo().toMixAddress().expect("mix address"),
    ]
    discard initiatorMix.nodePool.remove(destination)
  let originalPool = initiatorMix.nodePool
  let poolSize = originalPool.len
  var
    session: TransportSession
    initiatorStream: TransportStream
  case mode
  of ConnectionMode.PeerIdConnect:
    session = (await initiator.connect(destination)).expect("PeerId connect")
  of ConnectionMode.PeerIdDial:
    initiatorStream =
      (await initiator.dial(destination, TestCodec)).expect("PeerId dial")
    session = initiator.sessions.get(initiatorStream.sessionId).expect("dial session")
  of ConnectionMode.AddressConnect:
    let connecting = initiator.connect(destination, addrs)
    # Inspect the pool while the operation is pending, not just after success:
    # unrelated flows must never see the destination as an available relay.
    doAssert initiatorMix.nodePool == originalPool
    doAssert initiatorMix.nodePool.get(destination).isNone
    session = (await connecting).expect("address connect")
  of ConnectionMode.AddressDial:
    # Deliberately do NOT connect first. This case proves that dial(address)
    # performs both handshakes: Connect/ConnectAck and OpenStream/StreamAck.
    # Calling connect beforehand would test only reuse of an existing session.
    let dialing = initiator.dial(destination, addrs, TestCodec)
    doAssert initiatorMix.nodePool == originalPool
    doAssert initiatorMix.nodePool.get(destination).isNone
    initiatorStream = (await dialing).expect("address-only dial")
    session = initiator.sessions.get(initiatorStream.sessionId).expect(
        "dial did not retain the session it created"
      )

  # Once the anonymous round trip has established the session, connecting to
  # the same destination reuses its stable pseudonym instead of sending another
  # Connect frame.
  let reused = (await initiator.connect(destination)).expect(
    "could not reuse established MixTransport session"
  )

  let recipientSession = recipient.sessions.get(session.sessionId).expect(
      "recipient did not retain the established session"
    )
  while recipientSession.receivedSurbCount < recipientSession.recipientSurbCapacity:
    recipientSession.clearReplyCapacityStateChanged()
    if recipientSession.receivedSurbCount < recipientSession.recipientSurbCapacity:
      let supplyChanged = recipientSession.waitForReplyCapacityStateChange()
      if not await supplyChanged.withTimeout(TestOperationTimeout):
        raise newException(LPError, "SURB supplier did not fill its credit")
  let initialRecipientReplySurbs = recipientSession.receivedSurbCount

  # The connect cases still need a stream: dial reuses their established
  # session and completes OpenStream/StreamAck. AddressDial already did both
  # handshakes above. From here all cases run identical data and teardown checks.
  if mode notin {ConnectionMode.AddressDial, ConnectionMode.PeerIdDial}:
    initiatorStream = (await initiator.dial(destination, TestCodec)).expect(
      "could not establish MixTransport stream"
    )
  let recipientStream = recipientSession.getStream(initiatorStream.streamId).expect(
      "recipient did not retain the inbound stream"
    )

  # When we're delaying ACKs, we want the initiator to start sending data
  # as quickly as possible, or this will cover up the state transition bugs
  # we're trying to test for.
  let invocationFuture = protocolInvocations.get()
  if interAckDelay.isNone:
    if not await invocationFuture.withTimeout(TestOperationTimeout):
      raise newException(LPError, "recipient protocol handler was not invoked")

  # Application bytes use the ordinary libp2p Connection interface. The
  # transport divides the write into Data frames, restores stream order at the
  # recipient and supplies the bytes to the mounted protocol's read call.
  await initiatorStream.writeLp(TestRequest)
  let receivedRequestFuture = receivedRequests.get()
  if not await receivedRequestFuture.withTimeout(TestOperationTimeout):
    raise newException(LPError, "recipient protocol did not receive stream data")
  let receivedRequest = await receivedRequestFuture

  # The handler writes its response through the same virtual connection. On
  # the recipient this consumes one temporary SURB redundancy batch. The
  # supply snapshot carried by that response grants credit for replacing it.
  let receivedResponseFuture = initiatorStream.readLp(1024)
  if not await receivedResponseFuture.withTimeout(TestOperationTimeout):
    raise newException(LPError, "initiator did not receive stream response")
  let receivedResponse = await receivedResponseFuture

  # The destination has no handler for this codec. It returns StreamReject,
  # allowing dial to fail without waiting for its timeout. The rejected stream
  # is removed on both endpoints while the established session remains usable.
  let rejected = await initiator.dial(destination, UnsupportedCodec)
  if rejected.isOk:
    raise newException(LPError, "unsupported codec unexpectedly opened a stream")

  var replyDispositions: seq[RawSurbReplyDisposition]
  let expectedReplies = 3 * DefaultReplySurbRedundancy
  for _ in 0 ..< expectedReplies:
    let observed = observedReplies.get()
    if not await observed.withTimeout(TestOperationTimeout):
      raise newException(LPError, "redundant reply did not reach the initiator")
    replyDispositions.add(await observed)

  # These futures must've been completed
  let invocation = await invocationFuture

  # Closing the initiating connection emits CloseStream. The recipient waits
  # until every Data sequence named by that frame has entered its BufferStream,
  # then closes the connection passed to the protocol handler.
  await initiatorStream.close()
  let recipientStreamClosed = recipientStream.join()
  if not await recipientStreamClosed.withTimeout(TestOperationTimeout):
    raise newException(LPError, "recipient did not process CloseStream")

  # Once the final stream has closed, Disconnect removes the long-lived
  # pseudonymous session on both endpoints.
  let establishedSessionState = session.state
  (await initiator.disconnect(session)).expect("could not disconnect session")
  let recipientSessionClosed = recipientSession.waitUntilClosed()
  if not await recipientSessionClosed.withTimeout(TestOperationTimeout):
    raise newException(LPError, "recipient did not process Disconnect")

  var
    observedInitiatorSessionEvents: seq[SessionEvent]
    observedRecipientSessionEvents: seq[SessionEvent]
  for _ in 0 ..< 2:
    let initiatorEvent = initiatorSessionEvents.get()
    if not await initiatorEvent.withTimeout(TestOperationTimeout):
      raise newException(LPError, "initiator session event was not published")
    observedInitiatorSessionEvents.add(await initiatorEvent)

    let recipientEvent = recipientSessionEvents.get()
    if not await recipientEvent.withTimeout(TestOperationTimeout):
      raise newException(LPError, "recipient session event was not published")
    observedRecipientSessionEvents.add(await recipientEvent)

  if mode in {ConnectionMode.AddressConnect, ConnectionMode.AddressDial}:
    doAssert initiatorMix.nodePool == originalPool
    doAssert initiatorMix.nodePool.len == poolSize
    doAssert initiatorMix.nodePool.get(destination).isNone
    doAssert initiator.addressDestinations.len == 0

  RoundTripOutcome(
    destination: destination,
    session: session,
    establishedSessionState: establishedSessionState,
    reused: reused,
    initiatorStream: initiatorStream,
    recipientStream: recipientStream,
    initialRecipientReplySurbs: initialRecipientReplySurbs,
    recipientReplySurbs: recipientSession.receivedSurbCount,
    rejectionError: rejected.error,
    initiatorStreamCount: session.streamCount,
    recipientStreamCount: recipientSession.streamCount,
    replyDispositions: replyDispositions,
    handlerPeerId: invocation.stream.peerId,
    handlerCodec: invocation.selectedCodec,
    handlerReceivedStream: invocation.stream == recipientStream,
    receivedRequest: receivedRequest,
    receivedResponse: receivedResponse,
    initiatorSessionEvents: move(observedInitiatorSessionEvents),
    recipientSessionEvents: move(observedRecipientSessionEvents),
  )

suite "MixTransport session and stream handshakes":
  test "transport construction rejects Mix key rotation":
    let
      ring = MixKeyRing.new(KeyRotationConfig.init().get(), newRng(), 16)
      mix = createMixNodes(1, Opt.some(ring))[0]

    expect AssertionDefect:
      discard newMixTransport(mix)

  test "recipient reuses its anonymous session and opens bidirectional streams":
    proc run() {.async.} =
      let
        nodes = createMixNodes(5)
        initiator = newMixTransport(nodes[0])
        recipient = newMixTransport(nodes[^1])
        invocations = newAsyncQueue[ProtocolInvocation]()
        requests = newAsyncQueue[seq[byte]]()
        keepRunning = newAsyncEvent()
      nodes[0].switch.mount(
        newTestProtocol(TestCodec, invocations, requests, keepRunning)
      )
      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        await recipient.stop()
        await initiator.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()
      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")
      let session =
        (await initiator.connect(nodes[^1].switch.peerInfo.peerId)).expect("connect")
      let reverseSession = recipient.sessions.get(session.sessionId).get()
      doAssert (await recipient.connect(reverseSession.peerId)).get() == reverseSession
      for attempt in 0 ..< 2:
        let stream = (await recipient.dial(reverseSession.peerId, TestCodec)).expect(
          "recipient dial"
        )
        doAssert stream.streamId mod 2 == 0
        let invoked = invocations.get()
        doAssert await invoked.withTimeout(TestOperationTimeout)
        doAssert TransportStream((await invoked).stream).streamId == stream.streamId
        await stream.writeLp(TestRequest)
        let request = requests.get()
        doAssert await request.withTimeout(TestOperationTimeout)
        doAssert (await request) == TestRequest.toBytes
        let response = stream.readLp(1024)
        doAssert await response.withTimeout(TestOperationTimeout)
        doAssert (await response) == TestResponse.toBytes
      let rejected = await recipient.dial(reverseSession.peerId, UnsupportedCodec)
      doAssert rejected.isErr
      doAssert rejected.error == "requested protocol is not supported"
      doAssert recipient.sessions.len == 1
      doAssert initiator.sessions.len == 1

    waitFor run()

  setup:
    updateLogLevel("INFO;trace:mix-transport")

  test "explicit destination sends leave absent and existing peer-store state untouched":
    for alreadyKnown in [false, true]:
      let
        mix = createMixNodes(1)[0]
        transport = newMixTransport(mix)
        info = MixNodeInfo.generateRandom(4243, newRng()).toMixPubInfo()
        destination = info.peerId
        sessionId = PeerId.random(newRng()).expect("session id")
        mixKeys = mix.switch.peerStore[MixPubKeyBook]
        keys = mix.switch.peerStore[KeyBook]
        observed = mix.switch.peerStore[LastSeenOutboundBook]
        addresses = mix.switch.peerStore[AddressBook]
      var stale = info
      stale.multiAddr =
        MultiAddress.init("/ip4/127.0.0.1/tcp/4244").expect("stale address")
      stale.mixPubKey = MixNodeInfo.generateRandom(4244, newRng()).mixPubKey
      if alreadyKnown:
        mix.nodePool.add(stale)
        observed[destination] = Opt.some(stale.multiAddr)
      let addressEntries = addresses.entries(destination)
      var notifications = 0
      let onChange: PeerBookChangeHandler = proc(peer: PeerId) {.gcsafe, raises: [].} =
        inc notifications
      mixKeys.addHandler(onChange)
      keys.addHandler(onChange)
      observed.addHandler(onChange)
      addresses.addHandler(onChange)

      transport.addressDestinations[sessionId] = info
      # No relays are available, so send fails during route construction.
      # Providing destination information must not modify the peer store,
      # including when the pool already contains different information.
      let sending = transport.sendToDestination(destination, sessionId, @[1.byte])
      check (destination in mixKeys) == alreadyKnown
      check (destination in keys) == alreadyKnown
      check (destination in observed) == alreadyKnown
      check addresses.entries(destination) == addressEntries
      check notifications == 0
      if alreadyKnown:
        check mixKeys[destination].fieldElementToBytes() ==
          stale.mixPubKey.fieldElementToBytes()
        check keys[destination].skkey.getBytes() == stale.libp2pPubKey.getBytes()
        check observed[destination] == Opt.some(stale.multiAddr)
      check (waitFor sending).isErr

  test "failed address connection releases private destination information":
    let mix = createMixNodes(1)[0]
    let transport = newMixTransport(mix)
    let info = MixNodeInfo.generateRandom(4243, newRng()).toMixPubInfo()
    let address = info.toMixAddress().expect("mix address")
    (waitFor transport.start()).expect("start")
    defer:
      waitFor transport.stop()
    check (waitFor transport.connect(info.peerId, @[address])).isErr
    check mix.nodePool.len == 0
    check transport.addressDestinations.len == 0

  test "PeerId-only dial creates a session without an explicit connect":
    let outcome = waitFor establishSessionAndStream(mode = ConnectionMode.PeerIdDial)
    check outcome.session.state == SessionState.Closed

  test "connect by address works without enrolling destination as a relay":
    let outcome =
      waitFor establishSessionAndStream(mode = ConnectionMode.AddressConnect)
    check outcome.session.state == SessionState.Closed
    check outcome.reused == outcome.session

  test "dial by address creates a session and carries traffic without pool membership":
    let outcome = waitFor establishSessionAndStream(mode = ConnectionMode.AddressDial)
    check outcome.session.state == SessionState.Closed
    check outcome.reused == outcome.session

  test "StreamAck establishes a stream and StreamReject rejects an unsupported codec":
    let outcome = waitFor establishSessionAndStream()

    check:
      outcome.session.role == SessionRole.Initiator
      outcome.establishedSessionState == SessionState.Established
      outcome.session.state == SessionState.Closed
      outcome.session.peerId == outcome.destination
      outcome.reused == outcome.session
      outcome.initiatorStream.sessionId == outcome.session.sessionId
      outcome.initiatorStream.streamId == outcome.recipientStream.streamId
      outcome.initiatorStream.codec == TestCodec
      outcome.recipientStream.codec == TestCodec
      outcome.initiatorStream.peerId == outcome.destination
      outcome.recipientStream.peerId == outcome.session.sessionId
      outcome.initiatorStream.direction == StreamDirection.Outbound
      outcome.recipientStream.direction == StreamDirection.Inbound
      outcome.initiatorStream.state == StreamState.Established
      outcome.recipientStream.state == StreamState.Established
      outcome.initialRecipientReplySurbs == DefaultRecipientSurbCapacity
      outcome.rejectionError == "requested protocol is not supported"
      outcome.initiatorStreamCount == 0
      outcome.recipientStreamCount == 0
      outcome.recipientReplySurbs <= DefaultRecipientSurbCapacity
      outcome.handlerPeerId == outcome.session.sessionId
      outcome.handlerCodec == TestCodec
      outcome.handlerReceivedStream
      outcome.receivedRequest == TestRequest.toBytes()
      outcome.receivedResponse == TestResponse.toBytes()
      outcome.initiatorSessionEvents.len == 2
      outcome.initiatorSessionEvents[0].kind == SessionEventKind.Established
      outcome.initiatorSessionEvents[0].peerId == outcome.destination
      outcome.initiatorSessionEvents[0].sessionId == outcome.session.sessionId
      outcome.initiatorSessionEvents[0].role == SessionRole.Initiator
      outcome.initiatorSessionEvents[1].kind == SessionEventKind.Closed
      outcome.initiatorSessionEvents[1].peerId == outcome.destination
      outcome.initiatorSessionEvents[1].sessionId == outcome.session.sessionId
      outcome.initiatorSessionEvents[1].role == SessionRole.Initiator
      outcome.recipientSessionEvents.len == 2
      outcome.recipientSessionEvents[0].kind == SessionEventKind.Established
      outcome.recipientSessionEvents[0].peerId == outcome.session.sessionId
      outcome.recipientSessionEvents[0].sessionId == outcome.session.sessionId
      outcome.recipientSessionEvents[0].role == SessionRole.Recipient
      outcome.recipientSessionEvents[1].kind == SessionEventKind.Closed
      outcome.recipientSessionEvents[1].peerId == outcome.session.sessionId
      outcome.recipientSessionEvents[1].sessionId == outcome.session.sessionId
      outcome.recipientSessionEvents[1].role == SessionRole.Recipient
      outcome.replyDispositions ==
        @[
          RawSurbReplyDisposition.Handled, RawSurbReplyDisposition.Handled,
          RawSurbReplyDisposition.Handled, RawSurbReplyDisposition.Handled,
          RawSurbReplyDisposition.Handled, RawSurbReplyDisposition.Handled,
        ]

  test "numbered supply retains each valid SURB independently":
    let
      mix = createMixNodes(1)[0]
      transport = newMixTransport(mix)
      session = transport.sessions
        .addRecipientSession(
          PeerId.random(mix.rng).expect("could not generate session identifier")
        )
        .expect("could not add recipient session")

    session.initializeSurbSupply().expect("could not initialize SURB supply")
    transport.sessions.establish(session).expect("could not establish recipient session")

    (waitFor transport.start()).expect("could not start transport")
    defer:
      waitFor transport.stop()

    let frame = MixTransportFrame(
      version: MixTransportVersion,
      sessionId: session.sessionId,
      kind: FrameKind.SurbSupply,
      firstSurbSequence: Opt.some(SurbSupplySequence(0)),
      surbs: @[
        testSurb(1).serializeSurb().expect("valid test SURB"),
        @[0'u8],
        testSurb(2).serializeSurb().expect("valid test SURB"),
      ],
    )

    # Invoke the same delivery callback that Mix uses for proactive supply.
    # Each valid SURB is retained under its wire sequence while the malformed
    # SURB leaves a gap that can be repaired by retransmission.
    check frame.encode().isErr
    waitFor mix.deliveryHandlers[MixTransportCodec](
      MixDelivery(
        service: MixTransportCodec,
        # Bypass the strict local encoder to model malformed bytes received
        # from a remote endpoint. The inbound decoder performs structural
        # validation and leaves each SURB for independent decoding.
        payload: Protobuf.encode(frame),
      )
    )

    check:
      session.receivedSurbCount == 2
      session.surbSupplySnapshot().receiveBase == 1

  test "data packets are not rejected if ACK arrives too fast":
    try:
      discard waitFor establishSessionAndStream(Opt.some(2.seconds))
    except LPError as err:
      raiseAssert "Unexpected error: " & err.msg

type
  AttemptKey = tuple[dest: Destination, candidate: string]

  Synchronizer = ref object
    connectAttempts: ConnectAttemptCoordinator[AttemptKey, Destination, Session]
    sessions: Table[Destination, Session]
    gate: AsyncEvent
    operationCancelled: AsyncEvent

  Caller = int
  ConnAttempt = int
  Destination = string
  Session = tuple[attempt: ConnAttempt, caller: Caller]

proc state*(self: Session): SessionState =
  SessionState.Established

proc newSynchronizer(maxAttemptsPerGroup = 0): Synchronizer =
  Synchronizer(
    connectAttempts: newConnectAttemptCoordinator[AttemptKey, Destination, Session](
      maxAttemptsPerGroup
    ),
    gate: newAsyncEvent(),
    operationCancelled: newAsyncEvent(),
  )

proc getExisting*(self: Synchronizer, dest: Destination): Opt[Session] {.raises: [].} =
  if self.sessions.hasKey(dest):
    try:
      return Opt.some(self.sessions[dest])
    except KeyError:
      doAssert false
  else:
    return Opt.none(Session)

proc connInternal(
    self: Synchronizer,
    caller: Caller,
    error: Opt[string] = Opt.none(string),
    gate: AsyncEvent = nil,
    cancelled: AsyncEvent = nil,
): ConnectOperation[AttemptKey, Session] =
  let
    waitGate = if gate.isNil: self.gate else: gate
    cancelledEvent = if cancelled.isNil: self.operationCancelled else: cancelled
  proc wrapped(
      key: AttemptKey
  ): Future[Result[Session, string]] {.async: (raises: [CancelledError]).} =
    # makes sure the connection attempt doesn't end before we can
    # fire the next caller - this is how we ensure that calls get
    # placed into the same attempt.
    try:
      await waitGate.wait()
    except CancelledError as exc:
      cancelledEvent.fire()
      raise exc

    if error.isSome:
      return err(error.get())

    let attempt =
      try:
        self.sessions[key.dest].attempt
      except KeyError:
        0

    let session = (attempt + 1, caller)
    self.sessions[key.dest] = session
    return ok(session)

  wrapped

proc existingConnectionLookup(
    self: Synchronizer
): ExistingConnectionLookup[Destination, Session] =
  proc wrapped(dest: Destination): Opt[Session] {.gcsafe, raises: [].} =
    self.getExisting(dest)

  wrapped

suite "connect behavior under multiple callers":
  test "should create connection when there is only one caller":
    proc asyncTest(): Future[void] {.async: (handleException: true).} =
      let transport = newSynchronizer()
      transport.gate.fire()

      let (session, existing) = (
        await transport.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          transport.connInternal(5),
          transport.existingConnectionLookup(),
        )
      ).get

      check:
        session == (attempt: 1, caller: 5)
        existing == false
        transport.connectAttempts.activeAttemptCount == 0

    waitFor asyncTest()

  test "should return existing connection if there is one":
    proc asyncTest(): Future[void] {.async: (handleException: true).} =
      let transport = newSynchronizer()
      transport.sessions["destination1"] = (10, 1)
      transport.gate.fire()

      let (session, existing) = (
        await transport.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          transport.connInternal(5),
          transport.existingConnectionLookup(),
        )
      ).get

      check:
        session == (attempt: 10, caller: 1)
        existing == true

    waitFor asyncTest()

  test "should await the owner's attempt when there is more than one caller":
    proc asyncTest(): Future[void] {.async: (handleException: true).} =
      let transport = newSynchronizer()

      let
        first = transport.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          transport.connInternal(1),
          transport.existingConnectionLookup(),
        )
        second = transport.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          transport.connInternal(2),
          transport.existingConnectionLookup(),
        )

      transport.gate.fire()

      let
        (firstSession, _) = (await first).get
        (secondSession, _) = (await second).get

      check:
        firstSession == (attempt: 1, caller: 1)
        secondSession == (attempt: 1, caller: 1)
        transport.connectAttempts.activeAttemptCount == 0

    waitFor asyncTest()

  test "cancelling one caller does not cancel an attempt used by another caller":
    proc asyncTest(): Future[void] {.async: (handleException: true).} =
      let transport = newSynchronizer()
      let
        first = transport.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          transport.connInternal(1),
          transport.existingConnectionLookup(),
        )
        second = transport.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          transport.connInternal(2),
          transport.existingConnectionLookup(),
        )

      await first.cancelAndWait()
      check:
        first.cancelled
        transport.connectAttempts.activeAttemptCount == 1

      transport.gate.fire()
      check:
        (await second).get().connection == (attempt: 1, caller: 1)
        transport.connectAttempts.activeAttemptCount == 0

    waitFor asyncTest()

  test "cancelling the only caller cancels the transport-owned attempt":
    proc asyncTest(): Future[void] {.async: (handleException: true).} =
      let transport = newSynchronizer()
      let caller = transport.connectAttempts.connect(
        ("destination1", "addr1"),
        "destination1",
        transport.connInternal(1),
        transport.existingConnectionLookup(),
      )

      await caller.cancelAndWait()
      check:
        caller.cancelled
        await transport.operationCancelled.wait().withTimeout(1.seconds)
        transport.connectAttempts.activeAttemptCount == 0

    waitFor asyncTest()

  test "stopping owned attempts wakes every caller with the stop reason":
    proc asyncTest(): Future[void] {.async: (handleException: true).} =
      let transport = newSynchronizer()
      let
        first = transport.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          transport.connInternal(1),
          transport.existingConnectionLookup(),
        )
        second = transport.connectAttempts.connect(
          ("destination1", "addr2"),
          "destination1",
          transport.connInternal(2),
          transport.existingConnectionLookup(),
        )

      await transport.connectAttempts.cancelAll("transport stopped")
      check:
        (await first).error == "transport stopped"
        (await second).error == "transport stopped"
        transport.connectAttempts.activeAttemptCount == 0

    waitFor asyncTest()

  test "should allow another attempt if the previous one failed":
    proc asyncTest(): Future[void] {.async: (handleException: true).} =
      let transport = newSynchronizer()

      let
        first = transport.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          transport.connInternal(1, Opt.some("ooops, this is an error")),
          transport.existingConnectionLookup(),
        )
        second = transport.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          transport.connInternal(2, Opt.some("this is also an error")),
          transport.existingConnectionLookup(),
        )

      transport.gate.fire()
      # Despite the error, the first two calls should end in the same
      # outcome as they are logically the same attempt.
      check:
        (await first).error() == "ooops, this is an error"
        (await second).error() == "ooops, this is an error"
        transport.connectAttempts.activeAttemptCount == 0

      # A third call that happens after the first two complete,
      # however, should be able to go through as it represents
      # a separate attempt.
      transport.gate.clear()
      let third = transport.connectAttempts.connect(
        ("destination1", "addr1"),
        "destination1",
        transport.connInternal(3),
        transport.existingConnectionLookup(),
      )
      transport.gate.fire()
      check:
        (await third).get().connection == (attempt: 1, caller: 3)
        transport.connectAttempts.activeAttemptCount == 0

    waitFor asyncTest()

  test "distinct attempts in the same group run concurrently and winner supersedes siblings":
    proc asyncTest(): Future[void] {.async: (handleException: true).} =
      let
        transport = newSynchronizer()
        gate1 = newAsyncEvent()
        gate2 = newAsyncEvent()
        op1Cancelled = newAsyncEvent()
        first = transport.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          transport.connInternal(1, gate = gate1, cancelled = op1Cancelled),
          transport.existingConnectionLookup(),
        )
        firstJoined = transport.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          transport.connInternal(11, gate = gate1, cancelled = op1Cancelled),
          transport.existingConnectionLookup(),
        )
        second = transport.connectAttempts.connect(
          ("destination1", "addr2"),
          "destination1",
          transport.connInternal(2, gate = gate2),
          transport.existingConnectionLookup(),
        )

      check:
        transport.connectAttempts.activeAttemptCount == 2
        transport.connectAttempts.activeAttemptCount("destination1") == 2

      gate2.fire()

      let
        secondResult = (await second.wait(1.seconds)).expect("second attempt should win")
        firstResult =
          (await first.wait(1.seconds)).expect("first attempt should receive winner")
        joinedResult =
          (await firstJoined.wait(1.seconds)).expect("joined caller should receive winner")

      check:
        await op1Cancelled.wait().withTimeout(1.seconds)
        secondResult.connection == (attempt: 1, caller: 2)
        secondResult.existing == false
        firstResult.connection == (attempt: 1, caller: 2)
        firstResult.existing == true
        joinedResult.connection == (attempt: 1, caller: 2)
        joinedResult.existing == true
        transport.connectAttempts.activeAttemptCount == 0
        transport.connectAttempts.activeAttemptCount("destination1") == 0

    waitFor asyncTest()

  test "failure of one attempt does not cancel a sibling attempt in the same group":
    proc asyncTest(): Future[void] {.async: (handleException: true).} =
      let
        transport = newSynchronizer()
        gate1 = newAsyncEvent()
        gate2 = newAsyncEvent()
        first = transport.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          transport.connInternal(1, Opt.some("bad address"), gate = gate1),
          transport.existingConnectionLookup(),
        )
        second = transport.connectAttempts.connect(
          ("destination1", "addr2"),
          "destination1",
          transport.connInternal(2, gate = gate2),
          transport.existingConnectionLookup(),
        )

      gate1.fire()
      check:
        (await first.wait(1.seconds)).error == "bad address"
        transport.connectAttempts.activeAttemptCount("destination1") == 1

      gate2.fire()
      check:
        (await second.wait(1.seconds)).expect("second attempt should succeed").connection ==
          (attempt: 1, caller: 2)
        transport.connectAttempts.activeAttemptCount == 0

    waitFor asyncTest()

  test "per-group cap bounds distinct attempts while permitting coalescing and other groups":
    proc asyncTest(): Future[void] {.async: (handleException: true).} =
      let
        transport = newSynchronizer(maxAttemptsPerGroup = 2)
        gate1 = newAsyncEvent()
        gate2 = newAsyncEvent()
        gate3 = newAsyncEvent()
        first = transport.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          transport.connInternal(1, gate = gate1),
          transport.existingConnectionLookup(),
        )
        second = transport.connectAttempts.connect(
          ("destination1", "addr2"),
          "destination1",
          transport.connInternal(2, gate = gate2),
          transport.existingConnectionLookup(),
        )
        coalesced = transport.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          transport.connInternal(99, gate = gate1),
          transport.existingConnectionLookup(),
        )
        otherGroup = transport.connectAttempts.connect(
          ("destination2", "addr1"),
          "destination2",
          transport.connInternal(4, gate = gate3),
          transport.existingConnectionLookup(),
        )

      let rejected = await transport.connectAttempts.connect(
        ("destination1", "addr3"),
        "destination1",
        transport.connInternal(3, gate = gate3),
        transport.existingConnectionLookup(),
      )
      check:
        rejected.isErr
        rejected.error == "too many concurrent connection attempts for destination"
        transport.connectAttempts.activeAttemptCount("destination1") == 2
        transport.connectAttempts.activeAttemptCount("destination2") == 1

      await second.cancelAndWait()
      let secondRemovedDeadline = Moment.now() + 2.seconds
      while transport.connectAttempts.activeAttemptCount("destination1") == 2 and
          Moment.now() < secondRemovedDeadline:
        await sleepAsync(5.milliseconds)
      require transport.connectAttempts.activeAttemptCount("destination1") == 1

      let third = transport.connectAttempts.connect(
        ("destination1", "addr3"),
        "destination1",
        transport.connInternal(3, gate = gate3),
        transport.existingConnectionLookup(),
      )
      gate3.fire()
      check:
        (await third.wait(1.seconds)).expect("third should win").connection ==
          (attempt: 1, caller: 3)
        (await first.wait(1.seconds)).expect("first superseded").connection ==
          (attempt: 1, caller: 3)
        (await coalesced.wait(1.seconds)).expect("coalesced superseded").connection ==
          (attempt: 1, caller: 3)
        (await otherGroup.wait(1.seconds)).expect("other group independent").connection ==
          (attempt: 1, caller: 4)
        transport.connectAttempts.activeAttemptCount == 0

    waitFor asyncTest()

  test "cancelAll takes precedence over superseding in both orders":
    proc asyncTest(): Future[void] {.async: (handleException: true).} =
      # Order 1: supersede begins, loser cleanup is gated, cancelAll arrives before unwind finishes.
      let
        transport1 = newSynchronizer()
        loserCleanupGate = newAsyncEvent()
        loserCancelled = newAsyncEvent()
        winnerGate = newAsyncEvent()
        loserOp: ConnectOperation[(string, string), tuple[attempt, caller: int]] = proc(
            key: (string, string)
        ): Future[Result[tuple[attempt, caller: int], string]] {.
            async: (raises: [CancelledError])
        .} =
          try:
            await newAsyncEvent().wait()
            return ok((attempt: 1, caller: 1))
          except CancelledError as exc:
            loserCancelled.fire()
            await noCancel loserCleanupGate.wait()
            raise exc
        loserCall = transport1.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          loserOp,
          transport1.existingConnectionLookup(),
        )
        winnerCall = transport1.connectAttempts.connect(
          ("destination1", "addr2"),
          "destination1",
          transport1.connInternal(2, gate = winnerGate),
          transport1.existingConnectionLookup(),
        )

      winnerGate.fire()
      check (await winnerCall.wait(1.seconds)).expect("winner succeeds").connection ==
        (attempt: 1, caller: 2)
      check await loserCancelled.wait().withTimeout(1.seconds)
      check not loserCall.finished

      let stopTask = transport1.connectAttempts.cancelAll("transport stopped")
      await sleepAsync(10.milliseconds)
      loserCleanupGate.fire()
      check await stopTask.withTimeout(1.seconds)

      let loserResult = await loserCall.wait(1.seconds)
      check:
        loserResult.isErr
        loserResult.error == "transport stopped"
        transport1.connectAttempts.activeAttemptCount == 0

      # Order 2: cancelAll begins while winner cleanup is gated, then supersedeGroup arrives.
      let
        transport2 = newSynchronizer()
        siblingCleanupGate = newAsyncEvent()
        siblingCancelled = newAsyncEvent()
        siblingOp: ConnectOperation[(string, string), tuple[attempt, caller: int]] = proc(
            key: (string, string)
        ): Future[Result[tuple[attempt, caller: int], string]] {.
            async: (raises: [CancelledError])
        .} =
          try:
            await newAsyncEvent().wait()
            return ok((attempt: 1, caller: 1))
          except CancelledError as exc:
            siblingCancelled.fire()
            await noCancel siblingCleanupGate.wait()
            raise exc
        siblingCall = transport2.connectAttempts.connect(
          ("destination1", "addr1"),
          "destination1",
          siblingOp,
          transport2.existingConnectionLookup(),
        )

      let stopTask2 = transport2.connectAttempts.cancelAll("transport stopped")
      check await siblingCancelled.wait().withTimeout(1.seconds)
      await transport2.connectAttempts.supersedeGroup(
        "destination1",
        Result[tuple[attempt, caller: int], string].ok((attempt: 1, caller: 9)),
      )
      siblingCleanupGate.fire()
      check await stopTask2.withTimeout(1.seconds)

      let siblingResult = await siblingCall.wait(1.seconds)
      check:
        siblingResult.isErr
        siblingResult.error == "transport stopped"
        transport2.connectAttempts.activeAttemptCount == 0

    waitFor asyncTest()

  test "retrying waiter does not start a fresh attempt after cancelAll returns":
    proc asyncTest(): Future[void] {.async: (handleException: true).} =
      let
        transport = newSynchronizer()
        cleanupGate = newAsyncEvent()
        workerCancelled = newAsyncEvent()
      var opCalls = 0

      let op: ConnectOperation[(string, string), tuple[attempt, caller: int]] = proc(
          key: (string, string)
      ): Future[Result[tuple[attempt, caller: int], string]] {.
          async: (raises: [CancelledError])
      .} =
        inc opCalls
        if opCalls == 1:
          try:
            await newAsyncEvent().wait()
            return ok((attempt: 1, caller: 1))
          except CancelledError as exc:
            workerCancelled.fire()
            await noCancel cleanupGate.wait()
            raise exc
        return ok((attempt: 2, caller: 2))

      let firstCall = transport.connectAttempts.connect(
        ("destination1", "addr1"),
        "destination1",
        op,
        transport.existingConnectionLookup(),
      )
      await sleepAsync(10.milliseconds)
      check:
        opCalls == 1
        transport.connectAttempts.activeAttemptCount == 1

      # Cancel the sole caller so the worker starts unwinding with
      # retryAfterCancellation = true.
      firstCall.cancelSoon()
      require await workerCancelled.wait().withTimeout(1.seconds)

      # A second same-key caller now waits on the cancelling worker's outcome.
      let retryingCall = transport.connectAttempts.connect(
        ("destination1", "addr1"),
        "destination1",
        op,
        transport.existingConnectionLookup(),
      )
      await sleepAsync(10.milliseconds)
      check not retryingCall.finished

      # Release cleanup and wait until finishAttempt removes the worker while
      # retryingCall is still pending, so cancelAll observes zero active
      # attempts before retryingCall loops back under the lock.
      cleanupGate.fire()
      let deadline = Moment.now() + 1.seconds
      while transport.connectAttempts.activeAttemptCount > 0 and Moment.now() < deadline:
        await sleepAsync(0.milliseconds)
      require transport.connectAttempts.activeAttemptCount == 0
      require not retryingCall.finished
      await transport.connectAttempts.cancelAll("transport stopped")

      let retryResult = await retryingCall.wait(1.seconds)
      check:
        retryResult.isErr
        retryResult.error == "transport stopped"
        opCalls == 1
        transport.connectAttempts.activeAttemptCount == 0

    waitFor asyncTest()

  test "ResetSession closes every stream as a remote reset":
    let
      mix = createMixNodes(1)[0]
      transport = newMixTransport(mix)
      session = transport.sessions
        .addRecipientSession(
          PeerId.random(mix.rng).expect("could not generate session identifier")
        )
        .expect("could not add recipient session")
    transport.sessions.establish(session).expect("could not establish recipient session")
    let stream =
      session.addInboundStream(1, TestCodec).expect("could not add inbound stream")
    stream.establish()

    (waitFor transport.start()).expect("could not start transport")
    defer:
      waitFor transport.stop()

    var value: byte
    let pendingRead = stream.readOnce(addr value, 1)
    check not pendingRead.finished

    let frame = MixTransportFrame(
      version: MixTransportVersion,
      sessionId: session.sessionId,
      kind: FrameKind.ResetSession,
    )
    waitFor mix.deliveryHandlers[MixTransportCodec](
      MixDelivery(
        service: MixTransportCodec,
        payload: frame.encode().expect("could not encode ResetSession"),
      )
    )

    check:
      session.state == SessionState.Closed
      session.streamCount == 0
      transport.sessions.get(session.sessionId).isNone
      stream.closed
    expect LPStreamResetError:
      discard waitFor pendingRead

suite "MixTransport stream closure":
  proc recipientEndpoint(): Future[(MixTransport, TransportSession)] {.async.} =
    let
      mix = createMixNodes(1)[0]
      transport = newMixTransport(
        mix, streamOpenTimeout = 200.milliseconds, streamCloseTimeout = 25.milliseconds
      )
      session = transport.sessions
        .addRecipientSession(
          PeerId.random(mix.rng).expect("could not generate session identifier")
        )
        .expect("could not add recipient session")
    transport.sessions.establish(session).expect("could not establish recipient session")
    session.initializeSurbSupply().expect("could not initialize SURB supply")
    session.addReceivedSurbs(newSeq[SURB](16)).expect("could not supply reply blocks")
    transport.surbSender = proc(
        surb: sink SURB, payload: sink seq[byte]
    ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
      ok()
    (await transport.start()).expect("could not start transport")
    (transport, session)

  proc deliver(
      transport: MixTransport,
      session: TransportSession,
      kind: FrameKind,
      finalSequence: SequenceNumber = 0,
  ) {.async.} =
    var frame = MixTransportFrame(
      version: MixTransportVersion,
      sessionId: session.sessionId,
      kind: kind,
      streamId: Opt.some(StreamId(2)),
    )
    if kind == FrameKind.CloseStream:
      frame.finalSequence = Opt.some(finalSequence)
    await transport.handleReplyFrame(frame)

  for ackFirst in [false, true]:
    test "dial returns an empty accepted stream, ack first = " & $ackFirst:
      let (transport, session) = waitFor recipientEndpoint()
      defer:
        waitFor transport.stop()
      let opening = transport.dial(session.sessionId, TestCodec)
      if ackFirst:
        waitFor transport.deliver(session, FrameKind.StreamAck)
        waitFor transport.deliver(session, FrameKind.CloseStream)
      else:
        waitFor transport.deliver(session, FrameKind.CloseStream)
        check not opening.finished
        waitFor transport.deliver(session, FrameKind.StreamAck)
      let stream = (waitFor opening.wait(1.seconds)).expect("opening should succeed")
      var value: byte
      check (waitFor stream.readOnce(addr value, 1).wait(1.seconds)) == 0
      check session.streamCount == 0

  test "a graceful close alone cannot resolve the pending open":
    let (transport, session) = waitFor recipientEndpoint()
    defer:
      waitFor transport.stop()
    let opening = transport.dial(session.sessionId, TestCodec)
    waitFor transport.deliver(session, FrameKind.CloseStream)
    check (waitFor opening.wait(1.seconds)).error ==
      "MixTransport stream opening timed out"
    check session.streamCount == 0

  for refusal in [FrameKind.ResetStream, FrameKind.StreamReject]:
    test "a pending close still permits opening failure via " & $refusal:
      let (transport, session) = waitFor recipientEndpoint()
      defer:
        waitFor transport.stop()
      let opening = transport.dial(session.sessionId, TestCodec)
      waitFor transport.deliver(session, FrameKind.CloseStream)
      waitFor transport.deliver(session, refusal)
      let failure = waitFor opening.wait(1.seconds)
      if refusal == FrameKind.ResetStream:
        check failure.error == "MixTransport stream closed while opening"
      else:
        check failure.error == UnknownStreamRejectionReason
      check session.streamCount == 0

  test "Data arriving before acceptance leaves a gap through a pending close":
    let (transport, session) = waitFor recipientEndpoint()
    defer:
      waitFor transport.stop()
    let opening = transport.dial(session.sessionId, TestCodec)
    waitFor transport.deliver(session, FrameKind.CloseStream, 1)
    transport.handleData(
      MixTransportFrame(
        version: MixTransportVersion,
        sessionId: session.sessionId,
        kind: FrameKind.Data,
        streamId: Opt.some(StreamId(2)),
        sequence: Opt.some(SequenceNumber(1)),
        payload: Opt.some(@[1'u8]),
      )
    )
    waitFor sleepAsync(50.milliseconds)
    check not opening.finished
    waitFor transport.deliver(session, FrameKind.StreamAck)
    let stream = (waitFor opening).expect("opening should succeed")
    var value: byte
    expect LPStreamIncompleteError:
      discard waitFor stream.readOnce(addr value, 1).wait(1.seconds)

  test "a persistent close gap wakes a blocked reader with an incomplete-stream error":
    let (transport, session) = waitFor recipientEndpoint()
    defer:
      waitFor transport.stop()
    let opening = transport.dial(session.sessionId, TestCodec)
    waitFor transport.deliver(session, FrameKind.StreamAck)
    let stream = (waitFor opening).expect("opening should succeed")
    var value: byte
    let reading = stream.readOnce(addr value, 1)
    waitFor transport.deliver(session, FrameKind.CloseStream, 1)
    expect LPStreamIncompleteError:
      discard waitFor reading.wait(1.seconds)
    expect LPStreamIncompleteError:
      discard waitFor stream.readOnce(addr value, 1)
    check session.streamCount == 0

  test "a resolved close gap preserves all final bytes for a slow reader":
    let (transport, session) = waitFor recipientEndpoint()
    defer:
      waitFor transport.stop()
    let opening = transport.dial(session.sessionId, TestCodec)
    waitFor transport.deliver(session, FrameKind.CloseStream, 2)
    waitFor transport.deliver(session, FrameKind.StreamAck)
    let stream = (waitFor opening).expect("opening should succeed")
    check stream.receiveData(2, @[3'u8, 4]) == InboundDataDisposition.Accepted
    check stream.receiveData(1, @[1'u8, 2]) == InboundDataDisposition.Accepted
    waitFor sleepAsync(50.milliseconds)
    var value: byte
    for expected in 1'u8 .. 4:
      check (waitFor stream.readOnce(addr value, 1).wait(1.seconds)) == 1
      check value == expected
    check (waitFor stream.readOnce(addr value, 1).wait(1.seconds)) == 0
    waitFor stream.join().wait(1.seconds)
    check session.streamCount == 0

  test "graceful close releases the stream before the last buffered bytes are read":
    let (transport, session) = waitFor recipientEndpoint()
    defer:
      waitFor transport.stop()
    let opening = transport.dial(session.sessionId, TestCodec)
    waitFor transport.deliver(session, FrameKind.StreamAck)
    let stream = (waitFor opening).expect("opening should succeed")
    check stream.receiveData(1, @[1'u8, 2]) == InboundDataDisposition.Accepted
    waitFor transport.deliver(session, FrameKind.CloseStream, 1)
    waitFor stream.join().wait(1.seconds)
    check session.streamCount == 0
    var value: byte
    for expected in 1'u8 .. 2:
      check (waitFor stream.readOnce(addr value, 1).wait(1.seconds)) == 1
      check value == expected
    check (waitFor stream.readOnce(addr value, 1).wait(1.seconds)) == 0

  test "a close gap still expires while earlier chunks fill the application buffer":
    let (transport, session) = waitFor recipientEndpoint()
    defer:
      waitFor transport.stop()
    let opening = transport.dial(session.sessionId, TestCodec)
    waitFor transport.deliver(session, FrameKind.StreamAck)
    let stream = (waitFor opening).expect("opening should succeed")
    check stream.receiveData(1, @[1'u8]) == InboundDataDisposition.Accepted
    check stream.receiveData(2, @[2'u8]) == InboundDataDisposition.Accepted
    waitFor transport.deliver(session, FrameKind.CloseStream, 3)
    waitFor stream.join().wait(1.seconds)
    var value: byte
    expect LPStreamIncompleteError:
      discard waitFor stream.readOnce(addr value, 1)
    check session.streamCount == 0

  test "a failed Data submission resets the stream and prevents an ordinary close":
    let (transport, session) = waitFor recipientEndpoint()
    defer:
      waitFor transport.stop()
    var submitted: set[FrameKind]
    transport.surbSender = proc(
        surb: sink SURB, payload: sink seq[byte]
    ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
      let frame = MixTransportFrame.decode(payload).expect("could not decode frame")
      submitted.incl(frame.kind)
      if frame.kind == FrameKind.Data:
        return err("test submission failure")
      ok()
    let opening = transport.dial(session.sessionId, TestCodec)
    waitFor transport.deliver(session, FrameKind.StreamAck)
    let stream = (waitFor opening).expect("opening should succeed")
    expect LPStreamError:
      waitFor stream.write(@[1'u8]).wait(1.seconds)
    waitFor stream.close()
    check:
      stream.closed
      stream.finalOutboundSequence == 1
      stream.pendingOutboundCount == 0
      session.streamCount == 0
      FrameKind.Data in submitted
      FrameKind.ResetStream in submitted
      FrameKind.CloseStream notin submitted

  test "closing a stream cancels an unresolved first submission and sends a reset":
    proc run() {.async: (handleException: true).} =
      let (transport, session) = await recipientEndpoint()
      defer:
        await transport.stop()
      let blocked = newAsyncEvent()
      var resets = 0
      transport.surbSender = proc(
          surb: sink SURB, payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("could not decode frame")
        case frame.kind
        of FrameKind.Data:
          await blocked.wait()
        of FrameKind.ResetStream:
          inc resets
        else:
          discard
        ok()
      let opening = transport.dial(session.sessionId, TestCodec)
      await transport.deliver(session, FrameKind.StreamAck)
      let stream = (await opening).expect("opening should succeed")
      let writing = stream.write(@[1'u8])
      check not writing.finished
      await stream.close().wait(1.seconds)
      expect LPStreamClosedError:
        await writing.wait(1.seconds)
      check resets == DefaultReplySurbRedundancy

    waitFor run()

  proc startInboundHandler(
      transport: MixTransport, session: TransportSession, consume: LPProtoHandler
  ): tuple[stream: TransportStream, task: Future[void].Raising([CancelledError])] =
    let
      stream = session.addInboundStream(1, TestCodec).expect("could not add stream")
      protocol = LPProtocol.new(@[TestCodec], consume)
    doAssert protocol.reserveIncoming(session.peerId)
    stream.establish()
    transport.configureStream(session, stream)
    let task = transport.runProtocolHandler(session, stream, protocol)
    stream.setHandlerTask(task)
    (stream, task)

  proc receiveTeardown(
      transport: MixTransport, session: TransportSession, kind: FrameKind
  ) {.async: (raises: [CancelledError]).} =
    var frame = MixTransportFrame(
      version: MixTransportVersion, sessionId: session.sessionId, kind: kind
    )
    if kind == FrameKind.CloseStream:
      frame.streamId = Opt.some(StreamId(1))
      frame.finalSequence = Opt.some(SequenceNumber(1))
    await transport.handleTeardownFrame(frame)

  proc readFinalChunk(conn: Stream) {.async: (raises: [CancelledError]).} =
    var value: byte
    try:
      doAssert (await conn.readOnce(addr value, 1)) == 1 and value == 7
      doAssert (await conn.readOnce(addr value, 1)) == 0
    except LPStreamError as exc:
      raiseAssert exc.msg

  for disconnectFirst in [false, true]:
    test "handler drains after remote Disconnect, disconnect first = " & $disconnectFirst:
      proc run(disconnectFirst: bool) {.async: (handleException: true).} =
        let (transport, session) = await recipientEndpoint()
        defer:
          await transport.stop()
        let startReading = newAsyncEvent()
        let drained = newAsyncEvent()
        let keepRunning = newAsyncEvent()
        let consume: LPProtoHandler = proc(
            conn: Stream, codec: string
        ) {.async: (raises: [CancelledError]).} =
          await startReading.wait()
          await readFinalChunk(conn)
          drained.fire()
          if disconnectFirst:
            await keepRunning.wait()
        let (stream, handler) = transport.startInboundHandler(session, consume)
        check stream.receiveData(1, @[7'u8]) == InboundDataDisposition.Accepted
        if disconnectFirst:
          await transport.receiveTeardown(session, FrameKind.Disconnect)
        await transport.receiveTeardown(session, FrameKind.CloseStream)
        await stream.join().wait(1.seconds)
        if not disconnectFirst:
          await transport.receiveTeardown(session, FrameKind.Disconnect)
        await session.waitUntilClosed().wait(1.seconds)
        check transport.sessions.get(session.sessionId).isNone
        check transport.closingHandlers.len == 1
        startReading.fire()
        await drained.wait().wait(1.seconds)
        if disconnectFirst:
          await transport.stop().wait(1.seconds)
        await allFutures(handler).wait(1.seconds)
        check handler.cancelled == disconnectFirst
        check transport.closingHandlers.len == 0

      waitFor run(disconnectFirst)

  type HandlerTeardown = enum
    DisconnectSession
    ResetSession
    StopTransport

  for operation in HandlerTeardown:
    test "a handler can tear down its own session after EOF via " & $operation:
      proc run(operation: HandlerTeardown) {.async: (handleException: true).} =
        let (transport, session) = await recipientEndpoint()
        defer:
          await transport.stop()
        let returned = newAsyncEvent()
        let consume: LPProtoHandler = proc(
            conn: Stream, codec: string
        ) {.async: (raises: [CancelledError]).} =
          await readFinalChunk(conn)
          case operation
          of DisconnectSession:
            (await noCancel transport.disconnect(session)).expect(
              "could not disconnect"
            )
          of ResetSession:
            await noCancel transport.resetSession(session)
          of StopTransport:
            await noCancel transport.stop()
          returned.fire()
        let (stream, handler) = transport.startInboundHandler(session, consume)
        check stream.receiveData(1, @[7'u8]) == InboundDataDisposition.Accepted
        await transport.receiveTeardown(session, FrameKind.CloseStream)
        await returned.wait().wait(1.seconds)
        await allFutures(handler).wait(1.seconds)
        check session.state == SessionState.Closed
        check transport.closingHandlers.len == 0

      waitFor run(operation)

  for operation in [ResetSession, StopTransport]:
    test "an active handler can abort its own session via " & $operation:
      proc run(operation: HandlerTeardown) {.async: (handleException: true).} =
        let (transport, session) = await recipientEndpoint()
        defer:
          await transport.stop()
        let start = newAsyncEvent()
        let returned = newAsyncEvent()
        let consume: LPProtoHandler = proc(
            conn: Stream, codec: string
        ) {.async: (raises: [CancelledError]).} =
          await start.wait()
          if operation == ResetSession:
            await noCancel transport.resetSession(session)
          else:
            await noCancel transport.stop()
          returned.fire()
        let (stream, handler) = transport.startInboundHandler(session, consume)
        start.fire()
        await returned.wait().wait(1.seconds)
        await allFutures(handler).wait(1.seconds)
        check stream.closed
        check session.state == SessionState.Closed

      waitFor run(operation)

  test "remote ResetSession aborts an active application handler":
    proc run() {.async: (handleException: true).} =
      let (transport, session) = await recipientEndpoint()
      defer:
        await transport.stop()
      let gate = newAsyncEvent()
      let consume: LPProtoHandler = proc(
          conn: Stream, codec: string
      ) {.async: (raises: [CancelledError]).} =
        await gate.wait()
      let (stream, handler) = transport.startInboundHandler(session, consume)
      await transport.receiveTeardown(session, FrameKind.ResetSession).wait(1.seconds)
      check handler.cancelled
      check stream.closed
      check session.state == SessionState.Closed

    waitFor run()

suite "MixTransport concurrent address connect":
  proc createNodesWithDualAddressRecipient(count: int): seq[MixProtocol] =
    let
      rng = newRng()
      nodeInfos = MixNodeInfo.generateRandomMany(count, rng)

    for i, nodeInfo in nodeInfos:
      let privateKey = PrivateKey(scheme: Secp256k1, skkey: nodeInfo.libp2pPrivKey)
      var builder = SwitchBuilder
        .new()
        .withRng(rng)
        .withPrivateKey(privateKey)
        .withTcpTransport()
        .withMplex()
        .withNoise()
      if i == count - 1:
        builder = builder.withAddresses(
          @[
            MultiAddress.init("/ip4/127.0.0.1/tcp/0").expect("first loopback addr"),
            MultiAddress.init("/ip4/127.0.0.1/tcp/0").expect("second loopback addr"),
          ]
        )
      else:
        builder = builder.withAddress(nodeInfo.multiAddr)
      let
        switch = builder.build()
        mix = MixProtocol.new(
          nodeInfo,
          switch,
          delayStrategy = Opt.some(DelayStrategy(NoSamplingDelayStrategy.new(rng))),
        )

      mix.nodePool.add(nodeInfos.includeAllExcept(nodeInfo))
      switch.mount(mix)
      result.add(mix)

  test "good address connect succeeds promptly while bad address connect is pending":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(
          initiatorMix,
          connectTimeout = 15.seconds,
          streamOpenTimeout = TestOperationTimeout,
        )
        recipient = newMixTransport(
          recipientMix,
          connectTimeout = TestOperationTimeout,
          streamOpenTimeout = TestOperationTimeout,
        )
        initiatorEvents = newAsyncQueue[SessionEvent]()
        invocations = newAsyncQueue[ProtocolInvocation]()
        requests = newAsyncQueue[seq[byte]]()
        keepRunning = newAsyncEvent()

      initiator.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          await initiatorEvents.put(event)
      )
      recipientMix.switch.mount(
        newTestProtocol(TestCodec, invocations, requests, keepRunning)
      )

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let destination = recipientMix.switch.peerInfo.peerId
      discard initiatorMix.nodePool.remove(destination)

      let
        goodInfo = recipientMix.mixNodeInfo.toMixPubInfo()
        goodAddr = goodInfo.toMixAddress().expect("good mix address")
      var badInfo = goodInfo
      # Use a mismatched Mix key at the destination's endpoint so the Sphinx
      # packet is dropped at the recipient (InvalidMAC) and the bad attempt
      # would otherwise hang for the full 15s connectTimeout, without triggering
      # nim-libp2p-mix's shared per-PeerId hop dial failure on a small 3-relay pool.
      badInfo.mixPubKey = MixNodeInfo.generateRandom(4299, newRng()).mixPubKey
      let badAddr = badInfo.toMixAddress().expect("bad mix address")

      let badCall = initiator.connect(destination, @[badAddr])
      let badStartedDeadline = Moment.now() + 2.seconds
      while initiator.connectAttempts.activeAttemptCount(destination) == 0 and
          Moment.now() < badStartedDeadline:
        await sleepAsync(5.milliseconds)
      require initiator.connectAttempts.activeAttemptCount(destination) == 1

      let goodCall = initiator.connect(destination, @[goodAddr])
      let
        goodSession =
          (await goodCall.wait(5.seconds)).expect("good address connect should succeed")
        badSession =
          (await badCall.wait(5.seconds)).expect("bad address caller should receive winner")

      check:
        goodSession == badSession
        goodSession.state == SessionState.Established
        initiator.sessions.len == 1
        initiator.sessions.getByDestination(destination).get() == goodSession
        initiator.addressDestinations.len == 1
        initiator.connectAttempts.activeAttemptCount == 0
      require initiatorEvents.len == 1

      let firstEvent = await initiatorEvents.get().wait(TestOperationTimeout)
      check:
        firstEvent.kind == SessionEventKind.Established
        firstEvent.peerId == destination
        firstEvent.sessionId == goodSession.sessionId
        firstEvent.role == SessionRole.Initiator

      let stream = (await initiator.dial(destination, TestCodec)).expect("dial on winner")
      await stream.writeLp(TestRequest)
      check (await requests.get().wait(TestOperationTimeout)) == TestRequest.toBytes()
      check (await stream.readLp(1024).wait(TestOperationTimeout)) ==
        TestResponse.toBytes()
      await stream.close()

    waitFor run()

  test "concurrent distinct good addresses keep one established session and tear down loser":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createNodesWithDualAddressRecipient(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(
          initiatorMix,
          connectTimeout = TestOperationTimeout,
          streamOpenTimeout = TestOperationTimeout,
        )
        recipient = newMixTransport(
          recipientMix,
          connectTimeout = TestOperationTimeout,
          streamOpenTimeout = TestOperationTimeout,
        )
        initiatorEvents = newAsyncQueue[SessionEvent]()
        invocations = newAsyncQueue[ProtocolInvocation]()
        requests = newAsyncQueue[seq[byte]]()
        keepRunning = newAsyncEvent()

      initiator.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          await initiatorEvents.put(event)
      )
      recipientMix.switch.mount(
        newTestProtocol(TestCodec, invocations, requests, keepRunning)
      )

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let destination = recipientMix.switch.peerInfo.peerId
      discard initiatorMix.nodePool.remove(destination)

      doAssert recipientMix.switch.peerInfo.addrs.len >= 2
      let
        firstListenAddr = recipientMix.switch.peerInfo.addrs[0]
        secondListenAddr = recipientMix.switch.peerInfo.addrs[1]
      doAssert firstListenAddr != secondListenAddr

      var
        firstInfo = recipientMix.mixNodeInfo.toMixPubInfo()
        secondInfo = firstInfo
      firstInfo.multiAddr = firstListenAddr
      secondInfo.multiAddr = secondListenAddr
      let
        goodAddr1 = firstInfo.toMixAddress().expect("first mix address")
        goodAddr2 = secondInfo.toMixAddress().expect("second mix address")

      # Hold ConnectAck transmission at the recipient until both distinct
      # Connect handshakes have been accepted so both sessions genuinely exist
      # on the recipient and race back to the initiator.
      let
        bothAccepted = newAsyncEvent()
        originalSurbSender = recipient.surbSender
      recipient.surbSender = proc(
          surb: sink SURB, payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("decode reply")
        if frame.kind == FrameKind.ConnectAck:
          if recipient.sessions.len >= 2:
            bothAccepted.fire()
          else:
            await bothAccepted.wait()
        await originalSurbSender(move(surb), move(payload))

      let
        firstCall = initiator.connect(destination, @[goodAddr1])
        secondCall = initiator.connect(destination, @[goodAddr2])

      check await bothAccepted.wait().withTimeout(TestOperationTimeout)

      let
        firstSession =
          (await firstCall.wait(TestOperationTimeout)).expect("first call should resolve")
        secondSession = (await secondCall.wait(TestOperationTimeout)).expect(
            "second call should resolve"
          )

      check:
        firstSession == secondSession
        firstSession.state == SessionState.Established
        initiator.sessions.len == 1
        initiator.sessions.getByDestination(destination).get() == firstSession
        initiator.addressDestinations.len == 1
        initiator.connectAttempts.activeAttemptCount == 0
      require initiatorEvents.len == 1

      let establishedEvent = await initiatorEvents.get().wait(TestOperationTimeout)
      check:
        establishedEvent.kind == SessionEventKind.Established
        establishedEvent.peerId == destination
        establishedEvent.sessionId == firstSession.sessionId

      # Recipient should drop the redundant losing session via ResetSession.
      let deadline = Moment.now() + TestOperationTimeout
      while recipient.sessions.len > 1 and Moment.now() < deadline:
        await sleepAsync(20.milliseconds)

      check:
        recipient.sessions.len == 1
        recipient.sessions.get(firstSession.sessionId).isSome
        initiatorEvents.len == 0

      let stream = (await initiator.dial(destination, TestCodec)).expect("dial on winner")
      await stream.writeLp(TestRequest)
      check (await requests.get().wait(TestOperationTimeout)) == TestRequest.toBytes()
      check (await stream.readLp(1024).wait(TestOperationTimeout)) ==
        TestResponse.toBytes()
      await stream.close()

    waitFor run()

  test "losing ConnectAck cleans up locally without emitting Established or Closed":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(initiatorMix)
        recipient = newMixTransport(recipientMix)
        initiatorEvents = newAsyncQueue[SessionEvent]()

      initiator.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          await initiatorEvents.put(event)
      )

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let
        destination = recipientMix.switch.peerInfo.peerId
        destInfo = recipientMix.mixNodeInfo.toMixPubInfo()
        winnerId = PeerId.random(initiatorMix.switch.rng).expect("winner id")
        loserId = PeerId.random(initiatorMix.switch.rng).expect("loser id")
        winner = initiator.sessions
          .addInitiatorSession(destination, winnerId)
          .expect("add winner")
        loser = initiator.sessions
          .addInitiatorSession(destination, loserId)
          .expect("add loser")

      initiator.addressDestinations[winnerId] = destInfo
      initiator.addressDestinations[loserId] = destInfo
      let preparedLoser = initiator
        .createReplySurbs(destination, loserId, DefaultReplySurbRedundancy)
        .expect("create loser reply credentials")
      for identifier in preparedLoser.identifiers:
        check initiator.replyCredentials.get(identifier).isSome

      # Register the losing session on the recipient so we can verify ResetSession reaches it.
      let recipientLoser =
        recipient.sessions.addRecipientSession(loserId).expect("recipient loser")
      recipient.sessions.establish(recipientLoser).expect("establish recipient loser")

      let
        winnerAck = MixTransportFrame(
          version: MixTransportVersion,
          sessionId: winnerId,
          kind: FrameKind.ConnectAck,
          surbSupplyReceiveBase: Opt.some(SurbSupplySequence(0)),
          surbSupplyAcknowledgementBitmap:
            Opt.some(newSeq[byte](SurbSupplyAckBitmapBytes)),
          surbSupplyLimit: Opt.some(SurbSupplySequence(DefaultRecipientSurbCapacity)),
        )
        loserAck = MixTransportFrame(
          version: MixTransportVersion,
          sessionId: loserId,
          kind: FrameKind.ConnectAck,
          surbSupplyReceiveBase: Opt.some(SurbSupplySequence(0)),
          surbSupplyAcknowledgementBitmap:
            Opt.some(newSeq[byte](SurbSupplyAckBitmapBytes)),
          surbSupplyLimit: Opt.some(SurbSupplySequence(DefaultRecipientSurbCapacity)),
        )

      await initiator.handleReplyFrame(winnerAck)
      await initiator.handleReplyFrame(loserAck)

      check:
        winner.state == SessionState.Established
        loser.state == SessionState.Closed
        initiator.sessions.get(loserId).isNone
        initiator.sessions.getByDestination(destination).get() == winner
        loserId notin initiator.addressDestinations
        winnerId in initiator.addressDestinations
      require initiatorEvents.len == 1
      for identifier in preparedLoser.identifiers:
        check:
          initiator.replyCredentials.get(identifier).isNone
          initiator.replyCredentials.isRetiredIdentifier(identifier)

      let onlyEvent = await initiatorEvents.get().wait(TestOperationTimeout)
      check:
        onlyEvent.kind == SessionEventKind.Established
        onlyEvent.peerId == destination
        onlyEvent.sessionId == winnerId

      check await recipientLoser.waitUntilClosed().withTimeout(TestOperationTimeout)
      check recipient.sessions.get(loserId).isNone

    waitFor run()

  test "identical address calls and equivalent pool connects coalesce into one handshake":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(
          initiatorMix,
          connectTimeout = TestOperationTimeout,
          streamOpenTimeout = TestOperationTimeout,
        )
        recipient = newMixTransport(
          recipientMix,
          connectTimeout = TestOperationTimeout,
          streamOpenTimeout = TestOperationTimeout,
        )

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let
        destination = recipientMix.switch.peerInfo.peerId
        poolInfo = initiatorMix.nodePool.get(destination).expect("destination in pool")
        poolAddr = poolInfo.toMixAddress().expect("pool mix address")
        suffixedAddr =
          MultiAddress.init($poolAddr & "/tls").expect("suffixed mix address")
        nonMixAddr = MultiAddress.init("/ip4/127.0.0.1/tcp/1").expect("non-mix addr")

      var connectFramesReceived = 0
      let originalDeliveryHandler = recipientMix.deliveryHandlers[MixTransportCodec]
      recipientMix.deliveryHandlers[MixTransportCodec] = proc(
          delivery: MixDelivery
      ): Future[void] {.async: (raises: [CancelledError]).} =
        let decoded = MixTransportFrame.decode(delivery.payload)
        if decoded.isOk and decoded.get().kind == FrameKind.Connect:
          inc connectFramesReceived
        await originalDeliveryHandler(delivery)

      # Case 1: connect(P) coalesces with connect(P, @[poolAddr]) and duplicate/suffixed forms.
      let
        poolCall = initiator.connect(destination)
        addrCall = initiator.connect(destination, @[poolAddr])
        dupAddrCall = initiator.connect(destination, @[nonMixAddr, suffixedAddr, poolAddr])

      check initiator.connectAttempts.activeAttemptCount == 1

      let
        s1 = (await poolCall.wait(TestOperationTimeout)).expect("pool connect")
        s2 = (await addrCall.wait(TestOperationTimeout)).expect("addr connect")
        s3 = (await dupAddrCall.wait(TestOperationTimeout)).expect("dup addr connect")

      check:
        s1 == s2
        s2 == s3
        connectFramesReceived == 1
        initiator.connectAttempts.activeAttemptCount == 0

      (await initiator.disconnect(s1)).expect("disconnect first session")
      let recipientSession = recipient.sessions.get(s1.sessionId)
      if recipientSession.isSome:
        check await recipientSession.get().waitUntilClosed().withTimeout(TestOperationTimeout)

      # Case 2: identical explicit address calls coalesce when destination is absent from pool.
      discard initiatorMix.nodePool.remove(destination)
      connectFramesReceived = 0
      let
        explicit1 = initiator.connect(destination, @[poolAddr])
        explicit2 = initiator.connect(destination, @[nonMixAddr, suffixedAddr])

      check initiator.connectAttempts.activeAttemptCount == 1

      let
        e1 = (await explicit1.wait(TestOperationTimeout)).expect("explicit connect 1")
        e2 = (await explicit2.wait(TestOperationTimeout)).expect("explicit connect 2")

      check:
        e1 == e2
        connectFramesReceived == 1
        initiator.connectAttempts.activeAttemptCount == 0

    waitFor run()

  test "caller cancellation and transport stop cleanly cancel pending multi-address attempts":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(
          initiatorMix,
          connectTimeout = 15.seconds,
          streamOpenTimeout = TestOperationTimeout,
        )

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        await initiator.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")

      let destination = recipientMix.switch.peerInfo.peerId
      discard initiatorMix.nodePool.remove(destination)

      var
        badInfo1 = recipientMix.mixNodeInfo.toMixPubInfo()
        badInfo2 = badInfo1
      badInfo1.multiAddr = MultiAddress.init("/ip4/127.0.0.1/tcp/1").expect("bad addr 1")
      badInfo2.multiAddr = MultiAddress.init("/ip4/127.0.0.1/tcp/2").expect("bad addr 2")
      let
        badAddr1 = badInfo1.toMixAddress().expect("bad mix addr 1")
        badAddr2 = badInfo2.toMixAddress().expect("bad mix addr 2")

      let
        call1 = initiator.connect(destination, @[badAddr1])
        call2 = initiator.connect(destination, @[badAddr2])

      let bothActiveDeadline = Moment.now() + 2.seconds
      while (
        initiator.connectAttempts.activeAttemptCount(destination) < 2 or
        initiator.sessions.len < 2
      ) and Moment.now() < bothActiveDeadline:
        await sleepAsync(5.milliseconds)
      require initiator.connectAttempts.activeAttemptCount(destination) == 2
      require initiator.sessions.len == 2

      await call1.cancelAndWait()
      let oneActiveDeadline = Moment.now() + 2.seconds
      while (
        initiator.connectAttempts.activeAttemptCount(destination) > 1 or
        initiator.sessions.len > 1
      ) and Moment.now() < oneActiveDeadline:
        await sleepAsync(5.milliseconds)
      require initiator.connectAttempts.activeAttemptCount(destination) == 1
      require initiator.sessions.len == 1

      check:
        call1.cancelled
        not call2.finished
        initiator.connectAttempts.activeAttemptCount == 1
        initiator.sessions.len == 1
        initiator.addressDestinations.len == 1

      await initiator.stop()
      let stopped = await call2.wait(1.seconds)
      check:
        stopped.isErr
        stopped.error == "MixTransport stopped during connection attempt"
        initiator.connectAttempts.activeAttemptCount == 0
        initiator.sessions.len == 0
        initiator.addressDestinations.len == 0
        initiator.replyCredentials.len == 0

    waitFor run()

  test "connect timeout during suspending Established handler preserves and returns winner":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(
          initiatorMix,
          connectTimeout = 2.seconds,
          streamOpenTimeout = TestOperationTimeout,
        )
        recipient = newMixTransport(
          recipientMix,
          connectTimeout = TestOperationTimeout,
          streamOpenTimeout = TestOperationTimeout,
        )
        handlerEntered = newAsyncEvent()
        releaseHandler = newAsyncEvent()
        events = newAsyncQueue[SessionEvent]()
        invocations = newAsyncQueue[ProtocolInvocation]()
        requests = newAsyncQueue[seq[byte]]()
        keepRunning = newAsyncEvent()

      initiator.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          await events.put(event)
          if event.kind == SessionEventKind.Established:
            handlerEntered.fire()
            await releaseHandler.wait()
      )
      recipientMix.switch.mount(
        newTestProtocol(TestCodec, invocations, requests, keepRunning)
      )

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        releaseHandler.fire()
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let
        destination = recipientMix.switch.peerInfo.peerId
        destAddr = recipientMix.mixNodeInfo.toMixPubInfo().toMixAddress().expect("dest addr")
      discard initiatorMix.nodePool.remove(destination)

      let connectFut = initiator.connect(destination, @[destAddr])
      require await handlerEntered.wait().withTimeout(TestOperationTimeout)

      # Verify getExisting fast path returns immediately (matching base so
      # re-entrant Established handlers do not deadlock), while the originating
      # connect still waits for the suspending Established handler across timeout.
      let fastPathFut = initiator.connect(destination, @[destAddr])
      let fastSession = (await fastPathFut.wait(TestOperationTimeout)).expect(
          "fast path connect should return established winner immediately"
        )
      await sleepAsync(2200.milliseconds)
      check not connectFut.finished

      releaseHandler.fire()
      let session = (await connectFut.wait(TestOperationTimeout)).expect(
          "connect should return established winner after handler finishes"
        )

      check:
        session == fastSession
        session.state == SessionState.Established
        initiator.sessions.len == 1
        initiator.sessions.get(session.sessionId).get(nil) == session
        initiator.sessions.getByDestination(destination).get(nil) == session
      require events.len == 1
      let onlyEvent = await events.get().wait(TestOperationTimeout)
      check:
        onlyEvent.kind == SessionEventKind.Established
        onlyEvent.sessionId == session.sessionId

      let stream = (await initiator.dial(destination, TestCodec)).expect(
          "dial on preserved winner"
        )
      await stream.writeLp(TestRequest)
      check (await requests.get().wait(TestOperationTimeout)) == TestRequest.toBytes()
      check (await stream.readLp(1024).wait(TestOperationTimeout)) ==
        TestResponse.toBytes()
      await stream.close()

    waitFor run()

  test "cancelling winning caller during Established handler still supersedes sibling":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(
          initiatorMix,
          connectTimeout = 15.seconds,
          streamOpenTimeout = TestOperationTimeout,
        )
        recipient = newMixTransport(
          recipientMix,
          connectTimeout = TestOperationTimeout,
          streamOpenTimeout = TestOperationTimeout,
        )
        handlerEntered = newAsyncEvent()
        releaseHandler = newAsyncEvent()

      initiator.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          if event.kind == SessionEventKind.Established:
            handlerEntered.fire()
            await releaseHandler.wait()
      )

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        releaseHandler.fire()
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let destination = recipientMix.switch.peerInfo.peerId
      discard initiatorMix.nodePool.remove(destination)

      let
        goodInfo = recipientMix.mixNodeInfo.toMixPubInfo()
        goodAddr = goodInfo.toMixAddress().expect("good addr")
      var badInfo = goodInfo
      badInfo.mixPubKey = MixNodeInfo.generateRandom(4298, newRng()).mixPubKey
      let badAddr = badInfo.toMixAddress().expect("bad addr")

      let badCall = initiator.connect(destination, @[badAddr])
      let badDeadline = Moment.now() + 2.seconds
      while initiator.connectAttempts.activeAttemptCount(destination) == 0 and
          Moment.now() < badDeadline:
        await sleepAsync(5.milliseconds)
      require initiator.connectAttempts.activeAttemptCount(destination) == 1

      let goodCall = initiator.connect(destination, @[goodAddr])
      require await handlerEntered.wait().withTimeout(TestOperationTimeout)

      # Cancel the winning caller while its Established handler is still suspended.
      await goodCall.cancelAndWait()
      check goodCall.cancelled

      releaseHandler.fire()
      let siblingSession = (await badCall.wait(5.seconds)).expect(
          "sibling caller should promptly receive winner after handler finishes"
        )
      check:
        siblingSession.state == SessionState.Established
        initiator.sessions.getByDestination(destination).get(nil) == siblingSession
        initiator.connectAttempts.activeAttemptCount == 0

    waitFor run()

  test "recipient suppresses Established when ResetSession arrives during ConnectAck send":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(initiatorMix)
        recipient = newMixTransport(recipientMix)
        recipientEvents = newAsyncQueue[SessionEvent]()
        secondAckEntered = newAsyncEvent()
        releaseSecondAck = newAsyncEvent()
        originalSurbSender = recipient.surbSender
      var ackSendCount = 0

      recipient.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          await recipientEvents.put(event)
      )
      recipient.surbSender = proc(
          surb: sink SURB, payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("decode ack")
        if frame.kind == FrameKind.ConnectAck:
          inc ackSendCount
          if ackSendCount == 2:
            secondAckEntered.fire()
            await releaseSecondAck.wait()
        await originalSurbSender(move(surb), move(payload))

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        releaseSecondAck.fire()
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let
        destination = recipientMix.switch.peerInfo.peerId
        sessionId = PeerId.random(initiatorMix.switch.rng).expect("session id")
        pendingSession = initiator.sessions
          .addInitiatorSession(destination, sessionId)
          .expect("add pending session")
        connectFrame =
          initiator.createConnectFrame(destination, pendingSession).expect("connect frame")
        resetFrame = MixTransportFrame(
          version: MixTransportVersion,
          sessionId: sessionId,
          kind: FrameKind.ResetSession,
        )

      let handleConnectTask = recipient.handleConnect(connectFrame)
      require await secondAckEntered.wait().withTimeout(TestOperationTimeout)

      await recipient.handleTeardownFrame(resetFrame)
      releaseSecondAck.fire()
      require await handleConnectTask.withTimeout(TestOperationTimeout)

      check:
        recipient.sessions.len == 0
        recipient.sessions.get(sessionId).isNone
        recipientEvents.len == 0

    waitFor run()

  test "gated best-effort reset does not delay superseded caller and stop cancels it":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(
          initiatorMix,
          connectTimeout = 15.seconds,
          streamOpenTimeout = TestOperationTimeout,
        )
        recipient = newMixTransport(
          recipientMix,
          connectTimeout = TestOperationTimeout,
          streamOpenTimeout = TestOperationTimeout,
        )
        resetStarted = newAsyncEvent()
        releaseReset = newAsyncEvent()
        originalDestSender = initiator.destinationSender
      var
        resetSessionIds: seq[PeerId]
        resetCancelled = false

      initiator.destinationSender = proc(
          destination: PeerId, info: Opt[MixPubInfo], payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("decode outbound frame")
        if frame.kind == FrameKind.ResetSession and resetSessionIds.len == 0:
          resetSessionIds.add(frame.sessionId)
          resetStarted.fire()
          try:
            await releaseReset.wait()
          except CancelledError as exc:
            resetCancelled = true
            raise exc
        await originalDestSender(destination, info, move(payload))

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        releaseReset.fire()
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let destination = recipientMix.switch.peerInfo.peerId
      discard initiatorMix.nodePool.remove(destination)

      let
        goodInfo = recipientMix.mixNodeInfo.toMixPubInfo()
        goodAddr = goodInfo.toMixAddress().expect("good addr")
      var badInfo = goodInfo
      badInfo.mixPubKey = MixNodeInfo.generateRandom(4297, newRng()).mixPubKey
      let badAddr = badInfo.toMixAddress().expect("bad addr")

      let badCall = initiator.connect(destination, @[badAddr])
      let badDeadline = Moment.now() + 2.seconds
      while initiator.connectAttempts.activeAttemptCount(destination) == 0 and
          Moment.now() < badDeadline:
        await sleepAsync(5.milliseconds)
      require initiator.connectAttempts.activeAttemptCount(destination) == 1

      let goodCall = initiator.connect(destination, @[goodAddr])
      let
        goodSession = (await goodCall.wait(5.seconds)).expect("good connect")
        badSession = (await badCall.wait(5.seconds)).expect(
            "superseded caller must receive winner while reset send is still gated"
          )

      check:
        goodSession == badSession
        goodSession.state == SessionState.Established
        not releaseReset.isSet()
      require await resetStarted.wait().withTimeout(2.seconds)
      check:
        resetSessionIds.len == 1
        resetSessionIds[0] != goodSession.sessionId
        initiator.pendingResetTasks.len == 1

      # stop() must cancel and join the tracked in-flight reset task cleanly.
      await initiator.stop()
      check:
        resetCancelled
        initiator.pendingResetTasks.len == 0

    waitFor run()

  test "early ResetSession before late Connect prevents orphan recipient session and bounds cache":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(initiatorMix)
        recipient = newMixTransport(recipientMix)
        recipientEvents = newAsyncQueue[SessionEvent]()
      var ackCount = 0
      let originalSurbSender = recipient.surbSender

      recipient.maxEarlyResetSessions = 2
      recipient.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          await recipientEvents.put(event)
      )
      recipient.surbSender = proc(
          surb: sink SURB, payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        inc ackCount
        await originalSurbSender(move(surb), move(payload))

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let
        destination = recipientMix.switch.peerInfo.peerId
        sessionId = PeerId.random(initiatorMix.switch.rng).expect("session id")
        pending = initiator.sessions
          .addInitiatorSession(destination, sessionId)
          .expect("pending session")
        connectFrame =
          initiator.createConnectFrame(destination, pending).expect("connect frame")
        earlyReset = MixTransportFrame(
          version: MixTransportVersion,
          sessionId: sessionId,
          kind: FrameKind.ResetSession,
        )

      # Deliver ResetSession before Connect arrives.
      await recipient.handleTeardownFrame(earlyReset)
      check recipient.earlyResetSessions.len == 1
      await recipient.handleConnect(connectFrame)

      check:
        recipient.sessions.len == 0
        recipient.sessions.get(sessionId).isNone
        recipient.earlyResetSessions.len == 0
        recipientEvents.len == 0
        ackCount == 0

      # Verify bounded eviction caps the early-reset cache at maxEarlyResetSessions.
      let
        id1 = PeerId.random(initiatorMix.switch.rng).expect("id1")
        id2 = PeerId.random(initiatorMix.switch.rng).expect("id2")
        id3 = PeerId.random(initiatorMix.switch.rng).expect("id3")
      for id in [id1, id2, id3]:
        await recipient.handleTeardownFrame(
          MixTransportFrame(
            version: MixTransportVersion,
            sessionId: id,
            kind: FrameKind.ResetSession,
          )
        )
      check:
        recipient.earlyResetSessions.len == 2
        id1 notin recipient.earlyResetSessions
        id2 in recipient.earlyResetSessions
        id3 in recipient.earlyResetSessions

    waitFor run()

  test "pool-first coalescing retains resolved route for explicit caller after pool removal":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(
          initiatorMix,
          connectTimeout = TestOperationTimeout,
          streamOpenTimeout = TestOperationTimeout,
        )
        recipient = newMixTransport(
          recipientMix,
          connectTimeout = TestOperationTimeout,
          streamOpenTimeout = TestOperationTimeout,
        )
        connectSubmitted = newAsyncEvent()
        releaseAck = newAsyncEvent()
        invocations = newAsyncQueue[ProtocolInvocation]()
        requests = newAsyncQueue[seq[byte]]()
        keepRunning = newAsyncEvent()
        originalDestSender = initiator.destinationSender
        originalSurbSender = recipient.surbSender

      initiator.destinationSender = proc(
          destination: PeerId, info: Opt[MixPubInfo], payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("decode outbound")
        result = await originalDestSender(destination, info, move(payload))
        if frame.kind == FrameKind.Connect:
          connectSubmitted.fire()

      recipient.surbSender = proc(
          surb: sink SURB, payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("decode reply")
        if frame.kind == FrameKind.ConnectAck:
          await releaseAck.wait()
        await originalSurbSender(move(surb), move(payload))

      recipientMix.switch.mount(
        newTestProtocol(TestCodec, invocations, requests, keepRunning)
      )

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        releaseAck.fire()
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let
        destination = recipientMix.switch.peerInfo.peerId
        poolInfo = initiatorMix.nodePool.get(destination).expect("destination in pool")
        poolAddr = poolInfo.toMixAddress().expect("pool addr")

      # Start PeerId-only connect first, then coalesce an explicit-address caller.
      let
        poolCall = initiator.connect(destination)
        explicitCall = initiator.connect(destination, @[poolAddr])
      check initiator.connectAttempts.activeAttemptCount == 1

      require await connectSubmitted.wait().withTimeout(TestOperationTimeout)
      # Remove destination from nodePool before ConnectAck arrives.
      discard initiatorMix.nodePool.remove(destination)
      releaseAck.fire()

      let
        s1 = (await poolCall.wait(TestOperationTimeout)).expect("pool call")
        s2 = (await explicitCall.wait(TestOperationTimeout)).expect("explicit call")
      check:
        s1 == s2
        s1.sessionId in initiator.addressDestinations

      # Opening a stream must still succeed via the retained resolved route.
      let stream = (await initiator.dial(destination, TestCodec)).expect(
          "dial after nodePool removal"
        )
      await stream.writeLp(TestRequest)
      check (await requests.get().wait(TestOperationTimeout)) == TestRequest.toBytes()
      check (await stream.readLp(1024).wait(TestOperationTimeout)) ==
        TestResponse.toBytes()
      await stream.close()

    waitFor run()

  test "Established handlers can await same-peer connect and dial on initiator and recipient":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(
          initiatorMix,
          connectTimeout = 3.seconds,
          streamOpenTimeout = TestOperationTimeout,
        )
        recipient = newMixTransport(
          recipientMix,
          connectTimeout = 3.seconds,
          streamOpenTimeout = TestOperationTimeout,
        )
        initiatorInvocations = newAsyncQueue[ProtocolInvocation]()
        initiatorRequests = newAsyncQueue[seq[byte]]()
        recipientInvocations = newAsyncQueue[ProtocolInvocation]()
        recipientRequests = newAsyncQueue[seq[byte]]()
        keepRunning = newAsyncEvent()
        initiatorEstablished = newAsyncEvent()
        recipientHandlerDone = newAsyncEvent()
      var
        initiatorEstablishedCount = 0
        recipientEstablishedCount = 0
        initiatorReentrantOk = false
        recipientReentrantOk = false
        initiatorHandlerError = ""
        recipientHandlerError = ""

      initiatorMix.switch.mount(
        newTestProtocol(TestCodec, initiatorInvocations, initiatorRequests, keepRunning)
      )
      recipientMix.switch.mount(
        newTestProtocol(TestCodec, recipientInvocations, recipientRequests, keepRunning)
      )

      initiator.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          if event.kind == SessionEventKind.Established:
            inc initiatorEstablishedCount
            initiatorEstablished.fire()
            let reusedRes = await initiator.connect(event.peerId)
            if reusedRes.isErr:
              initiatorHandlerError = "re-entrant initiator connect: " & reusedRes.error
              return
            if reusedRes.get().sessionId != event.sessionId:
              initiatorHandlerError = "re-entrant initiator sessionId mismatch"
              return
            let streamRes = await initiator.dial(event.peerId, TestCodec)
            if streamRes.isErr:
              initiatorHandlerError = "re-entrant initiator dial: " & streamRes.error
              return
            let stream = streamRes.get()
            try:
              await stream.writeLp(TestRequest)
              let reply = await stream.readLp(1024).wait(TestOperationTimeout)
              if reply != TestResponse.toBytes():
                initiatorHandlerError = "unexpected initiator reply payload"
                return
              await stream.close()
              initiatorReentrantOk = true
            except CancelledError as exc:
              raise exc
            except CatchableError as exc:
              initiatorHandlerError = exc.msg
      )

      recipient.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          if event.kind == SessionEventKind.Established:
            inc recipientEstablishedCount
            try:
              # Exercise immediate re-entrant connect before waiting for the
              # initiator to process ConnectAck; waiting before dial prevents
              # an early recipient OpenStream from overtaking ConnectAck over Mix.
              let reusedRes = await recipient.connect(event.peerId)
              if reusedRes.isErr:
                recipientHandlerError =
                  "re-entrant recipient connect: " & reusedRes.error
                return
              if reusedRes.get().sessionId != event.sessionId:
                recipientHandlerError = "re-entrant recipient sessionId mismatch"
                return
              if not (await initiatorEstablished.wait().withTimeout(TestOperationTimeout)):
                recipientHandlerError = "timed out waiting for initiator Established"
                return
              let streamRes = await recipient.dial(event.peerId, TestCodec)
              if streamRes.isErr:
                recipientHandlerError = "re-entrant recipient dial: " & streamRes.error
                return
              let stream = streamRes.get()
              try:
                await stream.writeLp(TestRequest)
                let reply = await stream.readLp(1024).wait(TestOperationTimeout)
                if reply != TestResponse.toBytes():
                  recipientHandlerError = "unexpected recipient reply payload"
                  return
                await stream.close()
                recipientReentrantOk = true
              except CancelledError as exc:
                raise exc
              except CatchableError as exc:
                recipientHandlerError = exc.msg
            finally:
              recipientHandlerDone.fire()
      )

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let
        destination = recipientMix.switch.peerInfo.peerId
        destAddr = recipientMix.mixNodeInfo.toMixPubInfo().toMixAddress().expect("dest addr")
      discard initiatorMix.nodePool.remove(destination)

      let session = (
        await initiator.connect(destination, @[destAddr]).wait(TestOperationTimeout)
      ).expect("outer initiator connect should complete without deadlock")
      require await recipientHandlerDone.wait().withTimeout(TestOperationTimeout)

      check:
        session.state == SessionState.Established
        initiatorEstablishedCount == 1
        recipientEstablishedCount == 1
        initiatorHandlerError == ""
        recipientHandlerError == ""
        initiatorReentrantOk
        recipientReentrantOk
      check (await recipientRequests.get().wait(TestOperationTimeout)) ==
        TestRequest.toBytes()
      check (await initiatorRequests.get().wait(TestOperationTimeout)) ==
        TestRequest.toBytes()

    waitFor run()

  test "waiting recipient connect does not publish or return session removed by stop":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(initiatorMix)
        recipient = newMixTransport(recipientMix)
        recipientEvents = newAsyncQueue[SessionEvent]()
        secondAckEntered = newAsyncEvent()
        releaseSecondAck = newAsyncEvent()
        stopResetEntered = newAsyncEvent()
        releaseStopReset = newAsyncEvent()
        originalSurbSender = recipient.surbSender
      var ackSendCount = 0

      recipient.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          await recipientEvents.put(event)
      )
      recipient.surbSender = proc(
          surb: sink SURB, payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("decode outbound surb frame")
        if frame.kind == FrameKind.ConnectAck:
          inc ackSendCount
          if ackSendCount == 2:
            secondAckEntered.fire()
            await releaseSecondAck.wait()
        elif frame.kind == FrameKind.ResetSession:
          stopResetEntered.fire()
          await releaseStopReset.wait()
        await originalSurbSender(move(surb), move(payload))

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        releaseSecondAck.fire()
        releaseStopReset.fire()
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let
        destination = recipientMix.switch.peerInfo.peerId
        sessionId = PeerId.random(initiatorMix.switch.rng).expect("session id")
        pendingSession = initiator.sessions
          .addInitiatorSession(destination, sessionId)
          .expect("add pending session")
        connectFrame =
          initiator.createConnectFrame(destination, pendingSession).expect("connect frame")

      let handleConnectTask = recipient.handleConnect(connectFrame)
      require await secondAckEntered.wait().withTimeout(TestOperationTimeout)

      let waitingConnect = recipient.connect(sessionId)
      await sleepAsync(20.milliseconds)
      check not waitingConnect.finished

      # stop() takes the session store and suspends while sending teardown before
      # session.shutdown() marks the session closed.
      let stopTask = recipient.stop()
      require await stopResetEntered.wait().withTimeout(TestOperationTimeout)

      # Completing the ACK batch now wakes waitingConnect while stop() is still
      # in teardown; waitingConnect must fail without publishing Established.
      releaseSecondAck.fire()
      require await handleConnectTask.withTimeout(TestOperationTimeout)
      let connectRes = await waitingConnect.wait(TestOperationTimeout)
      check:
        connectRes.isErr
        recipientEvents.len == 0
        recipient.sessions.len == 0

      releaseStopReset.fire()
      require await stopTask.withTimeout(TestOperationTimeout)

    waitFor run()

  test "incoming Connect during stop cannot survive restart and publish in new run":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(initiatorMix)
        recipient = newMixTransport(recipientMix)
        recipientEvents = newAsyncQueue[SessionEvent]()
        stopResetEntered = newAsyncEvent()
        releaseStopReset = newAsyncEvent()
        originalSurbSender = recipient.surbSender
      var lateAckCount = 0

      recipient.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          await recipientEvents.put(event)
      )

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        releaseStopReset.fire()
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let destination = recipientMix.switch.peerInfo.peerId
      # Establish an initial session so recipient.stop() has a teardown frame to gate on.
      let initialSession = (await initiator.connect(destination)).expect("initial connect")
      let initialEvent = await recipientEvents.get().wait(TestOperationTimeout)
      check:
        initialEvent.kind == SessionEventKind.Established
        initialEvent.sessionId == initialSession.sessionId

      let
        lateSessionId = PeerId.random(initiatorMix.switch.rng).expect("late session id")
        # Create a second initiator transport to build a valid Connect frame for lateSessionId.
        secondInitiator = newMixTransport(initiatorMix)
        pendingLate = secondInitiator.sessions
          .addInitiatorSession(destination, lateSessionId)
          .expect("pending late session")
        lateConnectFrame = secondInitiator
          .createConnectFrame(destination, pendingLate)
          .expect("late connect frame")

      recipient.surbSender = proc(
          surb: sink SURB, payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("decode outbound surb frame")
        if frame.kind == FrameKind.ResetSession:
          stopResetEntered.fire()
          await releaseStopReset.wait()
        elif frame.kind == FrameKind.ConnectAck and frame.sessionId == lateSessionId:
          inc lateAckCount
        await originalSurbSender(move(surb), move(payload))

      let stopTask = recipient.stop()
      require await stopResetEntered.wait().withTimeout(TestOperationTimeout)

      # Deliver an incoming Connect while stop() has already taken sessions and is
      # suspended in teardown; it must be rejected before registration.
      await recipient.handleConnect(lateConnectFrame)
      check:
        recipient.sessions.get(lateSessionId).isNone
        lateAckCount == 0

      releaseStopReset.fire()
      require await stopTask.withTimeout(TestOperationTimeout)
      (await recipient.start()).expect("restart recipient")

      check:
        recipient.sessions.len == 0
        lateAckCount == 0
      while recipientEvents.len > 0:
        let ev = await recipientEvents.get().wait(TestOperationTimeout)
        check ev.sessionId != lateSessionId

    waitFor run()

  test "overlapping stop calls share teardown and block restart until completion":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(
          initiatorMix,
          connectTimeout = 15.seconds,
          streamOpenTimeout = TestOperationTimeout,
        )
        recipient = newMixTransport(
          recipientMix,
          connectTimeout = TestOperationTimeout,
          streamOpenTimeout = TestOperationTimeout,
        )
        resetStarted = newAsyncEvent()
        releaseReset = newAsyncEvent()
        originalDestSender = initiator.destinationSender
      var gateFirstReset = true

      initiator.destinationSender = proc(
          destination: PeerId, info: Opt[MixPubInfo], payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("decode outbound frame")
        if frame.kind == FrameKind.ResetSession and gateFirstReset:
          gateFirstReset = false
          resetStarted.fire()
          # Swallow cancellation once? No — stay parked in noCancel until released so
          # stop()'s reset-task join suspends cleanly until the test releases it.
          await noCancel releaseReset.wait()
          return ok()
        await originalDestSender(destination, info, move(payload))

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        releaseReset.fire()
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let destination = recipientMix.switch.peerInfo.peerId
      discard initiatorMix.nodePool.remove(destination)

      let
        goodInfo = recipientMix.mixNodeInfo.toMixPubInfo()
        goodAddr = goodInfo.toMixAddress().expect("good addr")
      var badInfo = goodInfo
      badInfo.mixPubKey = MixNodeInfo.generateRandom(4295, newRng()).mixPubKey
      let badAddr = badInfo.toMixAddress().expect("bad addr")

      let badCall = initiator.connect(destination, @[badAddr])
      let badDeadline = Moment.now() + 2.seconds
      while initiator.connectAttempts.activeAttemptCount(destination) == 0 and
          Moment.now() < badDeadline:
        await sleepAsync(5.milliseconds)
      require initiator.connectAttempts.activeAttemptCount(destination) == 1

      let goodCall = initiator.connect(destination, @[goodAddr])
      discard (await goodCall.wait(5.seconds)).expect("good connect")
      discard (await badCall.wait(5.seconds)).expect("bad connect superseded")
      require await resetStarted.wait().withTimeout(2.seconds)

      # First stop() suspends joining the pending reset task.
      let
        stop1 = initiator.stop()
        stop2 = initiator.stop()
        restartFut = initiator.start()
      await sleepAsync(30.milliseconds)
      check:
        not stop1.finished
        not stop2.finished
        not restartFut.finished

      releaseReset.fire()
      require await stop1.withTimeout(TestOperationTimeout)
      require await stop2.withTimeout(TestOperationTimeout)
      (await restartFut.wait(TestOperationTimeout)).expect("restart after shared stop")
      check initiator.started

      # Verify restarted transport handlers are intact and a new session works.
      let restartedSession = (
        await initiator.connect(destination, @[goodAddr]).wait(TestOperationTimeout)
      ).expect("connect after restart")
      check restartedSession.state == SessionState.Established

    waitFor run()

  test "earlyResetSessions entry expires after TTL and allows subsequent Connect":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(initiatorMix)
        recipient = newMixTransport(recipientMix)
        recipientEvents = newAsyncQueue[SessionEvent]()

      recipient.earlyResetSessionTtl = 40.milliseconds
      recipient.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          await recipientEvents.put(event)
      )

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let
        destination = recipientMix.switch.peerInfo.peerId
        sessionId = PeerId.random(initiatorMix.switch.rng).expect("session id")
        pending = initiator.sessions
          .addInitiatorSession(destination, sessionId)
          .expect("pending session")
        connectFrame =
          initiator.createConnectFrame(destination, pending).expect("connect frame")
        earlyReset = MixTransportFrame(
          version: MixTransportVersion,
          sessionId: sessionId,
          kind: FrameKind.ResetSession,
        )

      await recipient.handleTeardownFrame(earlyReset)
      check recipient.earlyResetSessions.len == 1

      await sleepAsync(80.milliseconds)
      await recipient.handleConnect(connectFrame)

      check:
        recipient.earlyResetSessions.len == 0
        recipient.sessions.get(sessionId).isSome
      let ev = await recipientEvents.get().wait(TestOperationTimeout)
      check:
        ev.kind == SessionEventKind.Established
        ev.sessionId == sessionId

    waitFor run()

  test "superseded cancellation during Connect send cleans up and schedules ResetSession":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(
          initiatorMix,
          connectTimeout = 15.seconds,
          streamOpenTimeout = TestOperationTimeout,
        )
        recipient = newMixTransport(
          recipientMix,
          connectTimeout = TestOperationTimeout,
          streamOpenTimeout = TestOperationTimeout,
        )
        badSendEntered = newAsyncEvent()
        releaseBadSend = newAsyncEvent()
        resetScheduled = newAsyncEvent()
        originalDestSender = initiator.destinationSender
      var
        badSessionId = Opt.none(PeerId)
        badSendCancelled = false
        resetSessionIds: seq[PeerId]

      initiator.destinationSender = proc(
          destination: PeerId, info: Opt[MixPubInfo], payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("decode outbound frame")
        if frame.kind == FrameKind.Connect and badSessionId.isNone:
          badSessionId = Opt.some(frame.sessionId)
          badSendEntered.fire()
          try:
            await releaseBadSend.wait()
          except CancelledError as exc:
            badSendCancelled = true
            raise exc
        elif frame.kind == FrameKind.ResetSession:
          resetSessionIds.add(frame.sessionId)
          resetScheduled.fire()
        await originalDestSender(destination, info, move(payload))

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        releaseBadSend.fire()
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let destination = recipientMix.switch.peerInfo.peerId
      discard initiatorMix.nodePool.remove(destination)

      let
        goodInfo = recipientMix.mixNodeInfo.toMixPubInfo()
        goodAddr = goodInfo.toMixAddress().expect("good addr")
      var badInfo = goodInfo
      badInfo.mixPubKey = MixNodeInfo.generateRandom(4294, newRng()).mixPubKey
      let badAddr = badInfo.toMixAddress().expect("bad addr")

      let badCall = initiator.connect(destination, @[badAddr])
      require await badSendEntered.wait().withTimeout(TestOperationTimeout)

      let goodCall = initiator.connect(destination, @[goodAddr])
      let
        goodSession = (await goodCall.wait(5.seconds)).expect("good connect")
        badSession = (await badCall.wait(5.seconds)).expect(
            "bad connect cancelled mid-send should receive winning session"
          )

      require await resetScheduled.wait().withTimeout(TestOperationTimeout)
      check:
        badSendCancelled
        badSession == goodSession
        badSessionId.isSome
        badSessionId.get() != goodSession.sessionId
        badSessionId.get() in resetSessionIds
        initiator.sessions.get(badSessionId.get()).isNone
        initiator.sessions.len == 1

    waitFor run()

  test "Closed handler awaiting stop does not deadlock direct or reset-triggered teardown":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix1 = nodes[3]
        recipientMix2 = nodes[4]
        initiator = newMixTransport(initiatorMix)
        recipient1 = newMixTransport(recipientMix1)
        recipient2 = newMixTransport(recipientMix2)
      var
        closedSessions: seq[PeerId]
        reentrantStopsCompleted = 0

      initiator.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          if event.kind == SessionEventKind.Closed:
            closedSessions.add(event.sessionId)
            await initiator.stop()
            inc reentrantStopsCompleted
      )

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        await initiator.stop()
        await recipient1.stop()
        await recipient2.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient1.start()).expect("start recipient1")
      (await recipient2.start()).expect("start recipient2")

      # Case 1: direct stop() with a live session whose Closed handler awaits stop().
      let firstSession = (
        await initiator.connect(recipientMix1.switch.peerInfo.peerId).wait(
          TestOperationTimeout
        )
      ).expect("first connect")
      require await initiator.stop().withTimeout(TestOperationTimeout)
      check:
        not initiator.started
        firstSession.sessionId in closedSessions
        reentrantStopsCompleted == 1

      # Case 2: two live sessions; a remote ResetSession on session A runs the
      # Closed handler which calls stop(), closing session B whose Closed handler
      # also awaits stop().
      closedSessions.setLen(0)
      reentrantStopsCompleted = 0
      (await initiator.start()).expect("restart initiator")
      let
        sessionA = (
          await initiator.connect(recipientMix1.switch.peerInfo.peerId).wait(
            TestOperationTimeout
          )
        ).expect("connect A")
        sessionB = (
          await initiator.connect(recipientMix2.switch.peerInfo.peerId).wait(
            TestOperationTimeout
          )
        ).expect("connect B")

      await initiator.handleTeardownFrame(
        MixTransportFrame(
          version: MixTransportVersion,
          sessionId: sessionA.sessionId,
          kind: FrameKind.ResetSession,
        )
      ).wait(TestOperationTimeout)

      check:
        not initiator.started
        initiator.sessions.len == 0
        sessionA.sessionId in closedSessions
        sessionB.sessionId in closedSessions
        reentrantStopsCompleted == 2

    waitFor run()

  test "Closed handler awaiting start restarts transport without deadlock":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(initiatorMix)
        recipient = newMixTransport(recipientMix)
      var
        restartedFromClosed = false
        restartOnce = true

      initiator.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          if event.kind == SessionEventKind.Closed and restartOnce:
            restartOnce = false
            (await initiator.start()).expect("restart inside Closed handler")
            restartedFromClosed = true
      )

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let destination = recipientMix.switch.peerInfo.peerId
      discard (await initiator.connect(destination).wait(TestOperationTimeout)).expect(
        "initial connect"
      )

      require await initiator.stop().withTimeout(TestOperationTimeout)
      check:
        restartedFromClosed
        initiator.started

      let reopened = (
        await initiator.connect(destination).wait(TestOperationTimeout)
      ).expect("connect after Closed-handler restart")
      check reopened.state == SessionState.Established

    waitFor run()

  test "recipient session acknowledged while stop waits before session snapshot still receives ResetSession":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(initiatorMix)
        recipient = newMixTransport(recipientMix)
        recipientEvents = newAsyncQueue[SessionEvent]()
        secondAckEntered = newAsyncEvent()
        releaseSecondAck = newAsyncEvent()
        resetSent = newAsyncEvent()
        pendingSendEntered = newAsyncEvent()
        releasePendingCleanup = newAsyncEvent()
        originalSurbSender = recipient.surbSender
        originalDestSender = recipient.destinationSender
      var
        ackSendCount = 0
        resetSessionIds: seq[PeerId]

      recipient.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          await recipientEvents.put(event)
      )
      recipient.surbSender = proc(
          surb: sink SURB, payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("decode outbound surb frame")
        if frame.kind == FrameKind.ConnectAck:
          inc ackSendCount
          if ackSendCount == 2:
            secondAckEntered.fire()
            await releaseSecondAck.wait()
        elif frame.kind == FrameKind.ResetSession:
          resetSessionIds.add(frame.sessionId)
          resetSent.fire()
        await originalSurbSender(move(surb), move(payload))

      # Gate an outbound connect attempt on recipient so recipient.stop() suspends
      # inside connectAttempts.cancelAll() BEFORE takeSessions().
      recipient.destinationSender = proc(
          destination: PeerId, info: Opt[MixPubInfo], payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("decode outbound frame")
        if frame.kind == FrameKind.Connect:
          pendingSendEntered.fire()
          try:
            await newAsyncEvent().wait()
          except CancelledError as exc:
            await noCancel releasePendingCleanup.wait()
            raise exc
        await originalDestSender(destination, info, move(payload))

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        releaseSecondAck.fire()
        releasePendingCleanup.fire()
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      let
        destination = recipientMix.switch.peerInfo.peerId
        otherDest = initiatorMix.switch.peerInfo.peerId
        sessionId = PeerId.random(initiatorMix.switch.rng).expect("session id")
        pendingSession = initiator.sessions
          .addInitiatorSession(destination, sessionId)
          .expect("add pending session")
        connectFrame =
          initiator.createConnectFrame(destination, pendingSession).expect("connect frame")

      let outboundConnect = recipient.connect(otherDest)
      require await pendingSendEntered.wait().withTimeout(TestOperationTimeout)

      let handleConnectTask = recipient.handleConnect(connectFrame)
      require await secondAckEntered.wait().withTimeout(TestOperationTimeout)

      # Start recipient.stop(); it now suspends inside connectAttempts.cancelAll(),
      # BEFORE self.sessions.takeSessions().
      let stopTask = recipient.stop()
      await sleepAsync(20.milliseconds)
      check not stopTask.finished

      # Release the second ConnectAck while stop() is still ahead of takeSessions().
      # handleConnect must suppress Established but leave sessionId registered so
      # runStop transmits ResetSession for it.
      releaseSecondAck.fire()
      require await handleConnectTask.withTimeout(TestOperationTimeout)
      check:
        recipientEvents.len == 0
        recipient.sessions.get(sessionId).isSome

      releasePendingCleanup.fire()
      require await stopTask.withTimeout(TestOperationTimeout)
      let outboundRes = await outboundConnect.wait(TestOperationTimeout)
      require await resetSent.wait().withTimeout(TestOperationTimeout)
      check:
        outboundRes.isErr
        sessionId in resetSessionIds
        recipientEvents.len == 0
        recipient.sessions.len == 0

    waitFor run()

  test "overlapping stop waits for Closed handlers while re-entrant stop returns":
    proc run() {.async: (handleException: true).} =
      let
        nodes = createMixNodes(5)
        initiatorMix = nodes[0]
        recipientMix = nodes[^1]
        initiator = newMixTransport(initiatorMix)
        recipient = newMixTransport(recipientMix)
        teardownEntered = newAsyncEvent()
        releaseTeardown = newAsyncEvent()
        closedHandlerEntered = newAsyncEvent()
        releaseClosedHandler = newAsyncEvent()
        originalDestSender = initiator.destinationSender
      var
        reentrantStopReturned = false
        closedHandlerFinished = false

      initiator.destinationSender = proc(
          destination: PeerId, info: Opt[MixPubInfo], payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("decode outbound frame")
        if frame.kind == FrameKind.ResetSession:
          teardownEntered.fire()
          await noCancel releaseTeardown.wait()
        await originalDestSender(destination, info, move(payload))

      initiator.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          if event.kind == SessionEventKind.Closed:
            closedHandlerEntered.fire()
            await initiator.stop()
            reentrantStopReturned = true
            await releaseClosedHandler.wait()
            closedHandlerFinished = true
      )

      for node in nodes:
        await node.switch.start()
        await node.start()
      defer:
        releaseTeardown.fire()
        releaseClosedHandler.fire()
        await initiator.stop()
        await recipient.stop()
        for node in nodes:
          await node.stop()
          await node.switch.stop()

      (await initiator.start()).expect("start initiator")
      (await recipient.start()).expect("start recipient")

      discard (
        await initiator.connect(recipientMix.switch.peerInfo.peerId).wait(
          TestOperationTimeout
        )
      ).expect("connect before overlapping stop")

      # Start first stop() and wait until it is paused inside teardown before
      # Closed handlers run, then join with a second overlapping stop().
      let stop1 = initiator.stop()
      require await teardownEntered.wait().withTimeout(TestOperationTimeout)

      let stop2 = initiator.stop()
      await sleepAsync(20.milliseconds)
      check:
        not stop1.finished
        not stop2.finished

      # Release teardown so Closed handlers begin; re-entrant stop() inside the
      # handler must return promptly while both outer stop() callers wait for
      # the Closed handler to finish.
      releaseTeardown.fire()
      require await closedHandlerEntered.wait().withTimeout(TestOperationTimeout)
      await sleepAsync(20.milliseconds)
      check:
        reentrantStopReturned
        not closedHandlerFinished
        not stop1.finished
        not stop2.finished

      releaseClosedHandler.fire()
      require await stop1.withTimeout(TestOperationTimeout)
      require await stop2.withTimeout(TestOperationTimeout)
      check:
        closedHandlerFinished
        not initiator.started

    waitFor run()
