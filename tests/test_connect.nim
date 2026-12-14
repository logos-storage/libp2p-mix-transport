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
    count: int, initiatorRing = Opt.none(MixKeyRing), dualRecipient = false
): seq[MixProtocol] =
  # Every node is a normal Mix relay. The first and last nodes will also run
  # MixTransport, while the middle nodes provide independent forward and
  # return paths for the actual handshake.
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
    if dualRecipient and i == count - 1:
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
    transport.sessions.establish(session).expect(
      "could not establish recipient session"
    )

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

proc connectAttempt(
    self: Synchronizer,
    dest: Destination,
    candidate: string,
    op: ConnectOperation[AttemptKey, Session],
): Future[Result[tuple[connection: Session, existing: bool], string]] =
  self.connectAttempts.connect(
    (dest, candidate), dest, op, self.existingConnectionLookup()
  )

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
        sync = newSynchronizer()
        gate1 = newAsyncEvent()
        gate2 = newAsyncEvent()
        op1Cancelled = newAsyncEvent()
        first = sync.connectAttempt(
          "d1", "a1", sync.connInternal(1, gate = gate1, cancelled = op1Cancelled)
        )
        firstJoined = sync.connectAttempt(
          "d1", "a1", sync.connInternal(11, gate = gate1, cancelled = op1Cancelled)
        )
        second = sync.connectAttempt("d1", "a2", sync.connInternal(2, gate = gate2))

      check:
        sync.connectAttempts.activeAttemptCount == 2
        sync.connectAttempts.activeAttemptCount("d1") == 2

      gate2.fire()
      let
        secondRes = (await second.wait(1.seconds)).expect("second attempt should win")
        firstRes =
          (await first.wait(1.seconds)).expect("first attempt should receive winner")
        joinedRes = (await firstJoined.wait(1.seconds)).expect(
          "joined caller should receive winner"
        )

      check:
        await op1Cancelled.wait().withTimeout(1.seconds)
        secondRes == (connection: (attempt: 1, caller: 2), existing: false)
        firstRes == (connection: (attempt: 1, caller: 2), existing: true)
        joinedRes == (connection: (attempt: 1, caller: 2), existing: true)
        sync.connectAttempts.activeAttemptCount == 0
        sync.connectAttempts.activeAttemptCount("d1") == 0

    waitFor asyncTest()

  test "failure of one attempt does not cancel a sibling attempt in the same group":
    proc asyncTest(): Future[void] {.async: (handleException: true).} =
      let
        sync = newSynchronizer()
        gate1 = newAsyncEvent()
        gate2 = newAsyncEvent()
        first = sync.connectAttempt(
          "d1", "a1", sync.connInternal(1, Opt.some("bad address"), gate = gate1)
        )
        second = sync.connectAttempt("d1", "a2", sync.connInternal(2, gate = gate2))

      gate1.fire()
      check:
        (await first.wait(1.seconds)).error == "bad address"
        sync.connectAttempts.activeAttemptCount("d1") == 1

      gate2.fire()
      check:
        (await second.wait(1.seconds)).expect("second attempt should succeed").connection ==
          (1, 2)
        sync.connectAttempts.activeAttemptCount == 0

    waitFor asyncTest()

  test "per-group cap bounds distinct attempts while permitting coalescing and other groups":
    proc asyncTest(): Future[void] {.async: (handleException: true).} =
      let
        sync = newSynchronizer(maxAttemptsPerGroup = 2)
        gate1 = newAsyncEvent()
        gate2 = newAsyncEvent()
        gate3 = newAsyncEvent()
        first = sync.connectAttempt("d1", "a1", sync.connInternal(1, gate = gate1))
        second = sync.connectAttempt("d1", "a2", sync.connInternal(2, gate = gate2))
        coalesced = sync.connectAttempt("d1", "a1", sync.connInternal(99, gate = gate1))
        otherGroup = sync.connectAttempt("d2", "a1", sync.connInternal(4, gate = gate3))

      let rejected =
        await sync.connectAttempt("d1", "a3", sync.connInternal(3, gate = gate3))
      check:
        rejected.isErr
        rejected.error == "too many concurrent connection attempts for destination"
        sync.connectAttempts.activeAttemptCount("d1") == 2
        sync.connectAttempts.activeAttemptCount("d2") == 1

      await second.cancelAndWait()
      let deadline = Moment.now() + 2.seconds
      while sync.connectAttempts.activeAttemptCount("d1") == 2 and
          Moment.now() < deadline:
        await sleepAsync(5.milliseconds)
      require sync.connectAttempts.activeAttemptCount("d1") == 1

      let third = sync.connectAttempt("d1", "a3", sync.connInternal(3, gate = gate3))
      gate3.fire()
      check:
        (await third.wait(1.seconds)).expect("third should win").connection == (1, 3)
        (await first.wait(1.seconds)).expect("first superseded").connection == (1, 3)
        (await coalesced.wait(1.seconds)).expect("coalesced superseded").connection ==
          (1, 3)
        (await otherGroup.wait(1.seconds)).expect("other group independent").connection ==
          (1, 4)
        sync.connectAttempts.activeAttemptCount == 0

    waitFor asyncTest()

  test "cancelAll takes precedence over superseding":
    proc asyncTest(): Future[void] {.async: (handleException: true).} =
      let
        sync = newSynchronizer()
        loserCleanupGate = newAsyncEvent()
        loserCancelled = newAsyncEvent()
        winnerGate = newAsyncEvent()
        loserOp: ConnectOperation[AttemptKey, Session] = proc(
            key: AttemptKey
        ): Future[Result[Session, string]] {.async: (raises: [CancelledError]).} =
          try:
            await newAsyncEvent().wait()
            return ok((attempt: 1, caller: 1))
          except CancelledError as exc:
            loserCancelled.fire()
            await noCancel loserCleanupGate.wait()
            raise exc
        loserCall = sync.connectAttempt("d1", "a1", loserOp)
        winnerCall =
          sync.connectAttempt("d1", "a2", sync.connInternal(2, gate = winnerGate))

      winnerGate.fire()
      check (await winnerCall.wait(1.seconds)).expect("winner succeeds").connection ==
        (1, 2)
      check await loserCancelled.wait().withTimeout(1.seconds)
      check not loserCall.finished

      let stopTask = sync.connectAttempts.cancelAll("transport stopped")
      await sleepAsync(10.milliseconds)
      loserCleanupGate.fire()
      check await stopTask.withTimeout(1.seconds)

      let loserResult = await loserCall.wait(1.seconds)
      check:
        loserResult.isErr
        loserResult.error == "transport stopped"
        sync.connectAttempts.activeAttemptCount == 0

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
    transport.sessions.establish(session).expect(
      "could not establish recipient session"
    )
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
    transport.sessions.establish(session).expect(
      "could not establish recipient session"
    )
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
  type ConcurrentMixFixture = ref object
    nodes: seq[MixProtocol]
    initiatorMix, recipientMix: MixProtocol
    initiator, recipient: MixTransport
    destination: PeerId
    initiatorEvents: AsyncQueue[SessionEvent]
    requests: AsyncQueue[seq[byte]]

  proc startConcurrentFixture(
      dualRecipient = false,
      initiatorConnectTimeout = TestOperationTimeout,
      startRecipient = true,
      removeDestinationFromPool = true,
      mountTestProtocol = false,
      recordInitiatorEvents = false,
      onInitiatorEvent: SessionEventHandler = nil,
  ): Future[ConcurrentMixFixture] {.async: (raises: [CancelledError, LPError]).} =
    let
      nodes = createMixNodes(5, dualRecipient = dualRecipient)
      f = ConcurrentMixFixture(
        nodes: nodes,
        initiatorMix: nodes[0],
        recipientMix: nodes[^1],
        initiator: newMixTransport(
          nodes[0],
          connectTimeout = initiatorConnectTimeout,
          streamOpenTimeout = TestOperationTimeout,
        ),
        recipient:
          if startRecipient:
            newMixTransport(
              nodes[^1],
              connectTimeout = TestOperationTimeout,
              streamOpenTimeout = TestOperationTimeout,
            )
          else:
            nil,
        destination: nodes[^1].switch.peerInfo.peerId,
        initiatorEvents: newAsyncQueue[SessionEvent](),
        requests: newAsyncQueue[seq[byte]](),
      )
    if recordInitiatorEvents:
      f.initiator.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          await f.initiatorEvents.put(event)
      )
    if not onInitiatorEvent.isNil:
      f.initiator.addSessionEventHandler(onInitiatorEvent)
    if mountTestProtocol:
      f.recipientMix.switch.mount(
        newTestProtocol(
          TestCodec, newAsyncQueue[ProtocolInvocation](), f.requests, newAsyncEvent()
        )
      )
    for node in nodes:
      await node.switch.start()
      await node.start()
    (await f.initiator.start()).expect("start initiator")
    if not f.recipient.isNil:
      (await f.recipient.start()).expect("start recipient")
    if removeDestinationFromPool:
      discard f.initiatorMix.nodePool.remove(f.destination)
    f

  proc stop(f: ConcurrentMixFixture) {.async.} =
    await f.initiator.stop()
    if not f.recipient.isNil:
      await f.recipient.stop()
    for node in f.nodes:
      await node.stop()
      await node.switch.stop()

  proc goodMixAddress(recipientMix: MixProtocol): MultiAddress =
    recipientMix.mixNodeInfo.toMixPubInfo().toMixAddress().expect("good mix address")

  proc makeBadMixAddress(recipientMix: MixProtocol, port = 0): MultiAddress =
    var badInfo = recipientMix.mixNodeInfo.toMixPubInfo()
    if port > 0:
      badInfo.multiAddr =
        MultiAddress.init("/ip4/127.0.0.1/tcp/" & $port).expect("bad port addr")
    else:
      # Mismatched Mix key causes InvalidMAC drop at recipient so the attempt
      # hangs for connectTimeout without hitting nim-libp2p-mix's shared hop-dial lock.
      badInfo.mixPubKey = MixNodeInfo.generateRandom(4299, newRng()).mixPubKey
    badInfo.toMixAddress().expect("bad mix address")

  proc waitUntil(
      cond: proc(): bool {.gcsafe, raises: [].}, timeout = 2.seconds
  ): Future[bool] {.async: (raises: [CancelledError]).} =
    let deadline = Moment.now() + timeout
    while not cond() and Moment.now() < deadline:
      await sleepAsync(5.milliseconds)
    cond()

  proc verifyRoundTrip(f: ConcurrentMixFixture, label: string) {.async.} =
    let stream = (await f.initiator.dial(f.destination, TestCodec)).expect(label)
    await stream.writeLp(TestRequest)
    doAssert (await f.requests.get().wait(TestOperationTimeout)) == TestRequest.toBytes()
    doAssert (await stream.readLp(1024).wait(TestOperationTimeout)) ==
      TestResponse.toBytes()
    await stream.close()

  test "good address connect succeeds promptly while bad address connect is pending":
    proc run() {.async: (handleException: true).} =
      let f = await startConcurrentFixture(
        initiatorConnectTimeout = 15.seconds,
        mountTestProtocol = true,
        recordInitiatorEvents = true,
      )
      defer:
        await f.stop()

      let
        goodAddr = goodMixAddress(f.recipientMix)
        badAddr = makeBadMixAddress(f.recipientMix)
        badCall = f.initiator.connect(f.destination, @[badAddr])

      require await waitUntil(
        proc(): bool =
          f.initiator.connectAttempts.activeAttemptCount(f.destination) == 1
      )

      let
        goodCall = f.initiator.connect(f.destination, @[goodAddr])
        goodSession =
          (await goodCall.wait(5.seconds)).expect("good address connect should succeed")
        badSession = (await badCall.wait(5.seconds)).expect(
          "bad address caller should receive winner"
        )

      check:
        goodSession == badSession
        goodSession.state == SessionState.Established
        f.initiator.sessions.len == 1
        f.initiator.sessions.getByDestination(f.destination).get() == goodSession
        f.initiator.addressDestinations.len == 1
        f.initiator.connectAttempts.activeAttemptCount == 0
      require f.initiatorEvents.len == 1

      let firstEvent = await f.initiatorEvents.get().wait(TestOperationTimeout)
      check:
        firstEvent.kind == SessionEventKind.Established
        firstEvent.peerId == f.destination
        firstEvent.sessionId == goodSession.sessionId
        firstEvent.role == SessionRole.Initiator

      await f.verifyRoundTrip("dial on winner")

    waitFor run()

  test "concurrent distinct good addresses keep one established session and tear down loser":
    proc run() {.async: (handleException: true).} =
      let f = await startConcurrentFixture(
        dualRecipient = true, mountTestProtocol = true, recordInitiatorEvents = true
      )
      defer:
        await f.stop()

      doAssert f.recipientMix.switch.peerInfo.addrs.len >= 2
      let
        firstListenAddr = f.recipientMix.switch.peerInfo.addrs[0]
        secondListenAddr = f.recipientMix.switch.peerInfo.addrs[1]
      doAssert firstListenAddr != secondListenAddr

      var
        firstInfo = f.recipientMix.mixNodeInfo.toMixPubInfo()
        secondInfo = firstInfo
      firstInfo.multiAddr = firstListenAddr
      secondInfo.multiAddr = secondListenAddr
      let
        goodAddr1 = firstInfo.toMixAddress().expect("first mix address")
        goodAddr2 = secondInfo.toMixAddress().expect("second mix address")

      # Hold ConnectAck until both handshakes are accepted so both race back.
      let
        bothAccepted = newAsyncEvent()
        originalSurbSender = f.recipient.surbSender
      f.recipient.surbSender = proc(
          surb: sink SURB, payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("decode reply")
        if frame.kind == FrameKind.ConnectAck:
          if f.recipient.sessions.len >= 2:
            bothAccepted.fire()
          else:
            await bothAccepted.wait()
        await originalSurbSender(move(surb), move(payload))

      let
        firstCall = f.initiator.connect(f.destination, @[goodAddr1])
        secondCall = f.initiator.connect(f.destination, @[goodAddr2])
      check await bothAccepted.wait().withTimeout(TestOperationTimeout)

      let
        firstSession = (await firstCall.wait(TestOperationTimeout)).expect(
          "first call should resolve"
        )
        secondSession = (await secondCall.wait(TestOperationTimeout)).expect(
          "second call should resolve"
        )

      check:
        firstSession == secondSession
        firstSession.state == SessionState.Established
        f.initiator.sessions.len == 1
        f.initiator.sessions.getByDestination(f.destination).get() == firstSession
        f.initiator.addressDestinations.len == 1
        f.initiator.connectAttempts.activeAttemptCount == 0
      require f.initiatorEvents.len == 1

      let establishedEvent = await f.initiatorEvents.get().wait(TestOperationTimeout)
      check:
        establishedEvent.kind == SessionEventKind.Established
        establishedEvent.peerId == f.destination
        establishedEvent.sessionId == firstSession.sessionId

      check await waitUntil(
        proc(): bool =
          f.recipient.sessions.len == 1,
        TestOperationTimeout,
      )
      check:
        f.recipient.sessions.get(firstSession.sessionId).isSome
        f.initiatorEvents.len == 0

      await f.verifyRoundTrip("dial on winner")

    waitFor run()

  test "losing ConnectAck cleans up locally without emitting Established or Closed":
    proc run() {.async: (handleException: true).} =
      let f = await startConcurrentFixture(
        removeDestinationFromPool = false, recordInitiatorEvents = true
      )
      defer:
        await f.stop()

      let
        destInfo = f.recipientMix.mixNodeInfo.toMixPubInfo()
        winnerId = PeerId.random(f.initiatorMix.switch.rng).expect("winner id")
        loserId = PeerId.random(f.initiatorMix.switch.rng).expect("loser id")
        winner = f.initiator.sessions
          .addInitiatorSession(f.destination, winnerId)
          .expect("add winner")
        loser = f.initiator.sessions.addInitiatorSession(f.destination, loserId).expect(
            "add loser"
          )
      f.initiator.addressDestinations[winnerId] = destInfo
      f.initiator.addressDestinations[loserId] = destInfo

      let preparedLoser = f.initiator
        .createReplySurbs(f.destination, loserId, DefaultReplySurbRedundancy)
        .expect("create loser reply credentials")
      for identifier in preparedLoser.identifiers:
        check f.initiator.replyCredentials.get(identifier).isSome

      let recipientLoser =
        f.recipient.sessions.addRecipientSession(loserId).expect("recipient loser")
      f.recipient.sessions.establish(recipientLoser).expect("establish recipient loser")

      proc makeConnectAck(id: PeerId): MixTransportFrame =
        MixTransportFrame(
          version: MixTransportVersion,
          sessionId: id,
          kind: FrameKind.ConnectAck,
          surbSupplyReceiveBase: Opt.some(SurbSupplySequence(0)),
          surbSupplyAcknowledgementBitmap:
            Opt.some(newSeq[byte](SurbSupplyAckBitmapBytes)),
          surbSupplyLimit: Opt.some(SurbSupplySequence(DefaultRecipientSurbCapacity)),
        )

      await f.initiator.handleReplyFrame(makeConnectAck(winnerId))
      await f.initiator.handleReplyFrame(makeConnectAck(loserId))

      check:
        winner.state == SessionState.Established
        loser.state == SessionState.Closed
        f.initiator.sessions.get(loserId).isNone
        f.initiator.sessions.getByDestination(f.destination).get() == winner
        loserId notin f.initiator.addressDestinations
        winnerId in f.initiator.addressDestinations
      require f.initiatorEvents.len == 1
      for identifier in preparedLoser.identifiers:
        check:
          f.initiator.replyCredentials.get(identifier).isNone
          f.initiator.replyCredentials.isRetiredIdentifier(identifier)

      let onlyEvent = await f.initiatorEvents.get().wait(TestOperationTimeout)
      check:
        onlyEvent.kind == SessionEventKind.Established
        onlyEvent.peerId == f.destination
        onlyEvent.sessionId == winnerId
      check await recipientLoser.waitUntilClosed().withTimeout(TestOperationTimeout)
      check f.recipient.sessions.get(loserId).isNone

    waitFor run()

  test "identical address calls and equivalent pool connects coalesce into one handshake":
    proc run() {.async: (handleException: true).} =
      let f = await startConcurrentFixture(
        removeDestinationFromPool = false, mountTestProtocol = true
      )
      defer:
        await f.stop()

      let
        poolInfo =
          f.initiatorMix.nodePool.get(f.destination).expect("destination in pool")
        poolAddr = poolInfo.toMixAddress().expect("pool mix address")
        suffixedAddr =
          MultiAddress.init($poolAddr & "/tls").expect("suffixed mix address")
        nonMixAddr = MultiAddress.init("/ip4/127.0.0.1/tcp/1").expect("non-mix addr")

      var connectFramesReceived = 0
      let originalDeliveryHandler = f.recipientMix.deliveryHandlers[MixTransportCodec]
      f.recipientMix.deliveryHandlers[MixTransportCodec] = proc(
          delivery: MixDelivery
      ): Future[void] {.async: (raises: [CancelledError]).} =
        let decoded = MixTransportFrame.decode(delivery.payload)
        if decoded.isOk and decoded.get().kind == FrameKind.Connect:
          inc connectFramesReceived
        await originalDeliveryHandler(delivery)

      # Case 1: connect(P) coalesces with connect(P, @[poolAddr]) and suffixed/duplicate forms,
      # while keeping dynamic MixDestination.exitNode(P) routing instead of pinning the route.
      let
        poolCall = f.initiator.connect(f.destination)
        addrCall = f.initiator.connect(f.destination, @[poolAddr])
        dupAddrCall =
          f.initiator.connect(f.destination, @[nonMixAddr, suffixedAddr, poolAddr])
      check f.initiator.connectAttempts.activeAttemptCount == 1

      let
        s1 = (await poolCall.wait(TestOperationTimeout)).expect("pool connect")
        s2 = (await addrCall.wait(TestOperationTimeout)).expect("addr connect")
        s3 = (await dupAddrCall.wait(TestOperationTimeout)).expect("dup addr connect")
      check:
        s1 == s2
        s2 == s3
        s1.sessionId notin f.initiator.addressDestinations
        connectFramesReceived == 1
        f.initiator.connectAttempts.activeAttemptCount == 0

      (await f.initiator.disconnect(s1)).expect("disconnect first session")
      let recipientSession = f.recipient.sessions.get(s1.sessionId)
      if recipientSession.isSome:
        check await recipientSession.get().waitUntilClosed().withTimeout(
          TestOperationTimeout
        )

      # Case 2: identical explicit address calls coalesce when destination is absent from pool,
      # pin the explicit address destination, and support normal stream traffic.
      discard f.initiatorMix.nodePool.remove(f.destination)
      connectFramesReceived = 0
      let
        explicit1 = f.initiator.connect(f.destination, @[poolAddr])
        explicit2 = f.initiator.connect(f.destination, @[nonMixAddr, suffixedAddr])
      check f.initiator.connectAttempts.activeAttemptCount == 1

      let
        e1 = (await explicit1.wait(TestOperationTimeout)).expect("explicit connect 1")
        e2 = (await explicit2.wait(TestOperationTimeout)).expect("explicit connect 2")
      check:
        e1 == e2
        e1.sessionId in f.initiator.addressDestinations
        connectFramesReceived == 1
        f.initiator.connectAttempts.activeAttemptCount == 0
      await f.verifyRoundTrip("dial on explicit-address session")

    waitFor run()

  test "caller cancellation and transport stop cleanly cancel pending multi-address attempts":
    proc run() {.async: (handleException: true).} =
      let f = await startConcurrentFixture(
        initiatorConnectTimeout = 15.seconds, startRecipient = false
      )
      defer:
        await f.stop()

      let
        call1 =
          f.initiator.connect(f.destination, @[makeBadMixAddress(f.recipientMix, 1)])
        call2 =
          f.initiator.connect(f.destination, @[makeBadMixAddress(f.recipientMix, 2)])

      require await waitUntil(
        proc(): bool =
          f.initiator.connectAttempts.activeAttemptCount(f.destination) == 2 and
            f.initiator.sessions.len == 2
      )

      await call1.cancelAndWait()
      require await waitUntil(
        proc(): bool =
          f.initiator.connectAttempts.activeAttemptCount(f.destination) == 1 and
            f.initiator.sessions.len == 1
      )

      check:
        call1.cancelled
        not call2.finished
        f.initiator.connectAttempts.activeAttemptCount == 1
        f.initiator.addressDestinations.len == 1

      await f.initiator.stop()
      let stopped = await call2.wait(1.seconds)
      check:
        stopped.isErr
        stopped.error == "MixTransport stopped during connection attempt"
        f.initiator.connectAttempts.activeAttemptCount == 0
        f.initiator.sessions.len == 0
        f.initiator.addressDestinations.len == 0
        f.initiator.replyCredentials.len == 0

    waitFor run()

  test "pre-winner cancellation of concurrent attempt resets recipient session":
    proc run() {.async: (handleException: true).} =
      let
        bothAccepted = newAsyncEvent()
        releaseAcks = newAsyncEvent()
        f = await startConcurrentFixture(dualRecipient = true)
      defer:
        releaseAcks.fire()
        await f.stop()

      var
        firstInfo = f.recipientMix.mixNodeInfo.toMixPubInfo()
        secondInfo = firstInfo
      firstInfo.multiAddr = f.recipientMix.switch.peerInfo.addrs[0]
      secondInfo.multiAddr = f.recipientMix.switch.peerInfo.addrs[1]
      let
        goodAddr1 = firstInfo.toMixAddress().expect("first mix address")
        goodAddr2 = secondInfo.toMixAddress().expect("second mix address")
        originalSurbSender = f.recipient.surbSender

      # Hold both ConnectAck replies until both Connects reach recipient and call1 cancels.
      f.recipient.surbSender = proc(
          surb: sink SURB, payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("decode reply")
        if frame.kind == FrameKind.ConnectAck:
          if f.recipient.sessions.len >= 2:
            bothAccepted.fire()
          await releaseAcks.wait()
        await originalSurbSender(move(surb), move(payload))

      let
        call1 = f.initiator.connect(f.destination, @[goodAddr1])
        call2 = f.initiator.connect(f.destination, @[goodAddr2])
      require await bothAccepted.wait().withTimeout(TestOperationTimeout)

      # Cancel call1 before either ConnectAck is released (winner.isNone).
      await call1.cancelAndWait()
      require await waitUntil(
        proc(): bool =
          f.initiator.sessions.len == 1 and f.recipient.sessions.len == 1,
        TestOperationTimeout,
      )

      releaseAcks.fire()
      let winner = (await call2.wait(TestOperationTimeout)).expect(
        "remaining concurrent connect should succeed"
      )
      check:
        call1.cancelled
        winner.state == SessionState.Established
        f.initiator.sessions.len == 1
        f.initiator.connectAttempts.activeAttemptCount == 0
        f.recipient.sessions.len == 1
        f.recipient.sessions.get(winner.sessionId).isSome

    waitFor run()

  test "connect timeout during suspending Established handler preserves and returns winner":
    proc run() {.async: (handleException: true).} =
      let
        handlerEntered = newAsyncEvent()
        releaseHandler = newAsyncEvent()
        onEvent: SessionEventHandler = proc(
            event: SessionEvent
        ): Future[void] {.async: (raises: [CancelledError]).} =
          if event.kind == SessionEventKind.Established:
            handlerEntered.fire()
            await releaseHandler.wait()
        f = await startConcurrentFixture(
          initiatorConnectTimeout = 2.seconds,
          mountTestProtocol = true,
          recordInitiatorEvents = true,
          onInitiatorEvent = onEvent,
        )
      defer:
        releaseHandler.fire()
        await f.stop()

      let
        destAddr = goodMixAddress(f.recipientMix)
        connectFut = f.initiator.connect(f.destination, @[destAddr])
      require await handlerEntered.wait().withTimeout(TestOperationTimeout)

      let
        fastFut = f.initiator.connect(f.destination, @[destAddr])
        fastSession = (await fastFut.wait(TestOperationTimeout)).expect(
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
        f.initiator.sessions.len == 1
        f.initiator.sessions.getByDestination(f.destination).get(nil) == session
      require f.initiatorEvents.len == 1

      await f.verifyRoundTrip("dial on preserved winner")

    waitFor run()

  test "gated best-effort reset does not delay superseded caller and stop cancels it":
    proc run() {.async: (handleException: true).} =
      let
        f = await startConcurrentFixture(initiatorConnectTimeout = 15.seconds)
        resetStarted = newAsyncEvent()
        releaseReset = newAsyncEvent()
        originalDestSender = f.initiator.destinationSender
      var
        resetSessionIds: seq[PeerId]
        resetCancelled = false
      defer:
        releaseReset.fire()
        await f.stop()

      f.initiator.destinationSender = proc(
          destination: PeerId, destInfo: Opt[MixPubInfo], payload: sink seq[byte]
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
        await originalDestSender(destination, destInfo, move(payload))

      let
        goodAddr = goodMixAddress(f.recipientMix)
        badCall =
          f.initiator.connect(f.destination, @[makeBadMixAddress(f.recipientMix)])
      require await waitUntil(
        proc(): bool =
          f.initiator.connectAttempts.activeAttemptCount(f.destination) == 1
      )

      let
        goodCall = f.initiator.connect(f.destination, @[goodAddr])
        goodSession = (await goodCall.wait(5.seconds)).expect("good connect")
        badSession = (await badCall.wait(5.seconds)).expect(
          "superseded caller must receive winner while reset send is gated"
        )

      check:
        goodSession == badSession
        goodSession.state == SessionState.Established
        not releaseReset.isSet()
      require await resetStarted.wait().withTimeout(2.seconds)
      check:
        resetSessionIds.len == 1
        resetSessionIds[0] != goodSession.sessionId
        f.initiator.pendingResetTasks.len == 1

      await f.initiator.stop()
      check:
        resetCancelled
        f.initiator.pendingResetTasks.len == 0

    waitFor run()

  test "early ResetSession prevents orphan recipient session, bounds cache, and expires after TTL":
    proc run() {.async: (handleException: true).} =
      let
        mix = createMixNodes(1)[0]
        recipient = newMixTransport(mix)
        recipientEvents = newAsyncQueue[SessionEvent]()
      var ackCount = 0

      recipient.maxEarlyResetSessions = 2
      recipient.earlyResetSessionTtl = 40.milliseconds
      recipient.addSessionEventHandler(
        proc(event: SessionEvent): Future[void] {.async: (raises: [CancelledError]).} =
          await recipientEvents.put(event)
      )
      recipient.surbSender = proc(
          surb: sink SURB, payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        inc ackCount
        ok()
      (await recipient.start()).expect("start recipient")
      defer:
        await recipient.stop()

      proc makeConnect(id: PeerId): MixTransportFrame =
        var surbs = newSeqOfCap[seq[byte]](DefaultReplySurbRedundancy)
        for i in 0 ..< DefaultReplySurbRedundancy:
          surbs.add(testSurb(byte(i + 1)).serializeSurb().expect("valid test SURB"))
        MixTransportFrame(
          version: MixTransportVersion,
          sessionId: id,
          kind: FrameKind.Connect,
          surbs: move(surbs),
        )

      proc makeReset(id: PeerId): MixTransportFrame =
        MixTransportFrame(
          version: MixTransportVersion, sessionId: id, kind: FrameKind.ResetSession
        )

      # 1. Early ResetSession suppresses late Connect without emitting Established or ACK.
      let suppressedId = PeerId.random(mix.rng).expect("suppressed id")
      await recipient.handleTeardownFrame(makeReset(suppressedId))
      check recipient.earlyResetSessions.len == 1
      await recipient.handleConnect(makeConnect(suppressedId))
      check:
        recipient.sessions.len == 0
        recipient.earlyResetSessions.len == 0
        recipientEvents.len == 0
        ackCount == 0

      # 2. Bounded eviction caps cache at maxEarlyResetSessions.
      let
        id1 = PeerId.random(mix.rng).expect("id1")
        id2 = PeerId.random(mix.rng).expect("id2")
        id3 = PeerId.random(mix.rng).expect("id3")
      for id in [id1, id2, id3]:
        await recipient.handleTeardownFrame(makeReset(id))
      check:
        recipient.earlyResetSessions.len == 2
        id1 notin recipient.earlyResetSessions
        id2 in recipient.earlyResetSessions
        id3 in recipient.earlyResetSessions

      # 3. Entry expires after TTL and allows a subsequent Connect.
      await sleepAsync(80.milliseconds)
      await recipient.handleConnect(makeConnect(id3))
      check:
        recipient.earlyResetSessions.len == 0
        recipient.sessions.get(id3).isSome
        ackCount == DefaultReplySurbRedundancy
      let ev = await recipientEvents.get().wait(TestOperationTimeout)
      check ev.kind == SessionEventKind.Established and ev.sessionId == id3

    waitFor run()

  test "failing sendToDestination while winning sibling is in Established handler returns live winner":
    proc run() {.async: (handleException: true).} =
      let
        handlerEntered = newAsyncEvent()
        releaseHandler = newAsyncEvent()
        badSendEntered = newAsyncEvent()
        failBadSend = newAsyncEvent()
        onEvent: SessionEventHandler = proc(
            event: SessionEvent
        ): Future[void] {.async: (raises: [CancelledError]).} =
          if event.kind == SessionEventKind.Established:
            handlerEntered.fire()
            await releaseHandler.wait()
        f = await startConcurrentFixture(onInitiatorEvent = onEvent)
      defer:
        failBadSend.fire()
        releaseHandler.fire()
        await f.stop()

      let
        goodInfo = f.recipientMix.mixNodeInfo.toMixPubInfo()
        goodAddr = goodMixAddress(f.recipientMix)
        badAddr = makeBadMixAddress(f.recipientMix)
        originalDestSender = f.initiator.destinationSender

      var resetCount = 0
      f.initiator.destinationSender = proc(
          destination: PeerId, destInfo: Opt[MixPubInfo], payload: sink seq[byte]
      ): Future[Result[void, string]] {.async: (raises: [CancelledError]).} =
        let frame = MixTransportFrame.decode(payload).expect("decode outbound")
        if frame.kind == FrameKind.ResetSession:
          inc resetCount
        if frame.kind == FrameKind.Connect and destInfo.isSome and
            destInfo.get().mixPubKey != goodInfo.mixPubKey:
          badSendEntered.fire()
          await failBadSend.wait()
          return err("injected send failure")
        await originalDestSender(destination, destInfo, move(payload))

      let badCall = f.initiator.connect(f.destination, @[badAddr])
      require await badSendEntered.wait().withTimeout(TestOperationTimeout)

      let goodCall = f.initiator.connect(f.destination, @[goodAddr])
      require await handlerEntered.wait().withTimeout(TestOperationTimeout)

      # Fail the sibling's last candidate while winner is still inside its Established handler.
      failBadSend.fire()
      await sleepAsync(20.milliseconds)
      check not badCall.finished

      releaseHandler.fire()
      let
        goodSession = (await goodCall.wait(5.seconds)).expect("good connect")
        badSession = (await badCall.wait(5.seconds)).expect(
          "failing sibling should return live established winner"
        )
      check:
        badSession == goodSession
        goodSession.state == SessionState.Established
        f.initiator.sessions.len == 1
        f.initiator.connectAttempts.activeAttemptCount == 0
        resetCount == 0

    waitFor run()
