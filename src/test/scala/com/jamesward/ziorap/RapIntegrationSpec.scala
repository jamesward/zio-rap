package com.jamesward.ziorap

import com.jamesward.ziorap.http.{DeliveryError, RetryPolicy}
import com.jamesward.ziorap.model.*
import com.jamesward.ziorap.runtime.*
import com.jamesward.ziorap.server.*
import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zio.schema.codec.json.schemaJson
import zio.schema.derived
import zio.test.*

/** A tool server and a runtime's callback endpoint on one real HTTP server, talking RAP to each other. */
final case class Fixture(
    base: URL,
    rap: RapClient,
    registry: ToolRegistry,
    server: RapServer[Any],
    inboxes: Ref.Synchronized[Map[GroupId, Queue[CallbackMessage]]],
):
  val callbackUrl: URL = base / "callback"

  def inbox(groupId: GroupId): UIO[Queue[CallbackMessage]] =
    inboxes.modifyZIO: queues =>
      queues.get(groupId) match
        case Some(queue) => ZIO.succeed(queue -> queues)
        case None        => Queue.unbounded[CallbackMessage].map(queue => queue -> queues.updated(groupId, queue))

  def next(groupId: GroupId): UIO[CallbackMessage] = inbox(groupId).flatMap(_.take)

  /** Polls the server's running calls until `done` holds; None after 5 seconds. */
  def callsUntil(done: Set[(GroupId, ToolCallId)] => Boolean): UIO[Option[Set[(GroupId, ToolCallId)]]] =
    server.runningCalls.delay(10.millis).repeatUntil(done).timeout(5.seconds)

  def invocation(tool: String, arguments: String, groupId: GroupId, id: String): ToolInvocation =
    ToolInvocation(
      operation = ToolName.unsafe(tool),
      arguments = arguments.fromJson[Json].fold(e => throw IllegalArgumentException(e), identity),
      id = ToolCallId(id),
      callId = Some(CallId(s"model-$id")),
      callbackUrl = callbackUrl,
      groupId = groupId,
    )

  def invoke(tool: String, arguments: String, groupId: GroupId, id: String): IO[DeliveryError | String, Unit] =
    registry.get(ToolName.unsafe(tool)) match
      case Some(registered) => rap.invoke(registered, invocation(tool, arguments, groupId, id))
      case None             => ZIO.fail(s"no tool $tool")

object Fixture:
  val layer: ZLayer[Server & Client, Throwable, Fixture] = ZLayer.scoped:
    for
      inboxes  <- Ref.Synchronized.make(Map.empty[GroupId, Queue[CallbackMessage]])
      receive   = (message: CallbackMessage) =>
                    inboxes.modifyZIO: queues =>
                      queues.get(message.groupId) match
                        case Some(queue) => queue.offer(message).as(() -> queues)
                        case None =>
                          Queue.unbounded[CallbackMessage].tap(_.offer(message)).map(q => () -> queues.updated(message.groupId, q))
      port     <- Server.install(CallbackRoutes(Method.POST / "callback", receive))
      base     <- ZIO.fromEither(URL.decode(s"http://localhost:$port"))
      config    = RapServerConfig(ToolsetName.unsafe("examples"), Some("Example tools"), base, RetryPolicy.none)
      server   <- RapServer.make(config, ExampleTools.all).mapError(d => IllegalStateException(d.toString))
      _        <- Server.install(server.routes ++ CallbackRoutes(Method.POST / "callback", receive))
      client   <- ZIO.service[Client]
      rap       = RapClient(client, RetryPolicy.none)
      registry <- rap.loadRegistry(Chunk(base))
    yield Fixture(base, rap, registry, server, inboxes)

/** The parts of a generated JSON Schema the tests check. */
final case class ObjectSchemaWire(`type`: String, properties: Map[String, Json], required: Option[List[String]])
    derives zio.schema.Schema
final case class ObjectSchema(kind: String, properties: Set[String], required: Option[List[String]]) derives CanEqual

object RapIntegrationSpec extends ZIOSpecDefault:

  private def objectSchema(json: Json): Either[String, ObjectSchema] =
    zio.schema.codec.JsonCodec
      .jsonDecoder(zio.schema.Schema[ObjectSchemaWire])
      .fromJsonAST(json)
      .map(w => ObjectSchema(w.`type`, w.properties.keySet, w.required))

  private given CanEqual[Json, Json]   = CanEqual.derived
  private given CanEqual[URL, URL]     = CanEqual.derived
  private given CanEqual[Status, Status] = CanEqual.derived

  private def text(message: CallbackMessage): Option[String] = message match
    case r: CallbackMessage.ToolResult        => r.text
    case e: CallbackMessage.SubscriptionEvent => Some(e.text)
    case _                                    => None

  private def group(name: String): GroupId = GroupId(s"$name-thread")

  def spec = suite("RAP server and runtime")(
    test("discovery serves a valid toolset with generated input schemas"):
      for fixture <- ZIO.service[Fixture]
      yield
        val add = fixture.registry.get(ToolName.unsafe("add"))
        assertTrue(
          fixture.registry.problems.isEmpty,
          fixture.registry.tools.keySet.map(_.value) == Set("echo", "add", "countdown", "ticker", "slow", "fail", "confirm", "progress"),
          add.map(_.toolset.endpoint) == Some(fixture.base / "invoke"),
          add.map(t => objectSchema(t.definition.inputSchema)) == Some(Right(ObjectSchema("object", Set("a", "b"), Some(List("a", "b"))))),
          add.exists(!_.toolset.needsMigration),
        )
    ,
    test("an invocation is acknowledged and its result delivered with the call's ids"):
      val g = group("echo")
      for
        fixture <- ZIO.service[Fixture]
        _       <- fixture.invoke("echo", """{"text":"hello"}""", g, "call-1")
        result  <- fixture.next(g)
      yield assertTrue(
        result match
          case r: CallbackMessage.ToolResult =>
            r.id == ToolCallId("call-1") && r.callId == Some(CallId("model-call-1")) && r.text == Some("hello") && !r.subscription
          case _ => false
      )
    ,
    test("bad arguments, unknown operations and tool errors become error results"):
      val g = group("errors")
      for
        fixture <- ZIO.service[Fixture]
        _       <- fixture.invoke("add", """{"a":"one"}""", g, "bad-args")
        badArgs <- fixture.next(g)
        unknown  = RegisteredTool(
                     ToolDefinition(ToolName.unsafe("nope"), "missing", Json.Obj()),
                     fixture.registry.get(ToolName.unsafe("echo")).get.toolset,
                     fixture.base,
                   )
        _       <- fixture.rap.invoke(unknown, fixture.invocation("nope", "{}", g, "unknown"))
        nope    <- fixture.next(g)
        _       <- fixture.invoke("fail", "{}", g, "fails")
        failed  <- fixture.next(g)
      yield assertTrue(
        text(badArgs).exists(_.startsWith("Error: invalid arguments for add")),
        text(nope) == Some("Error: unknown operation 'nope'"),
        text(failed) == Some("Error: the service is down"),
      )
    ,
    test("a subscription confirms, then delivers events until the final one"):
      val g = group("countdown")
      for
        fixture  <- ZIO.service[Fixture]
        _        <- fixture.invoke("countdown", """{"from":3,"intervalMillis":10}""", g, "sub-1")
        messages <- ZIO.collectAll(List.fill(5)(fixture.next(g)))
        running  <- fixture.callsUntil(!_.exists(_._1 == g))
      yield assertTrue(
        messages.head match
          case r: CallbackMessage.ToolResult => r.subscription && r.text == Some("Subscription ID: sub-1")
          case _                             => false
        ,
        messages.tail.map(text) == List(Some("3"), Some("2"), Some("1"), Some("liftoff")),
        messages.last match
          case e: CallbackMessage.SubscriptionEvent => e.`final` && e.toolCallId == ToolCallId("sub-1")
          case _                                    => false
        ,
        running.isDefined,
      )
    ,
    test("a tool streams view updates to the callback before its result"):
      val g = group("progress")
      for
        fixture  <- ZIO.service[Fixture]
        _        <- fixture.invoke("progress", "{}", g, "p")
        messages <- ZIO.collectAll(List.fill(4)(fixture.next(g)))
      yield assertTrue(
        messages.init.collect { case v: CallbackMessage.ViewUpdate => v.content } ==
          List(25, 50, 100).map(p => Json.Obj("percent" -> Json.Num(p))),
        text(messages.last) == Some("finished"),
      )
    ,
    test("cancel_tool_call stops a subscription"):
      val g = group("ticker")
      for
        fixture <- ZIO.service[Fixture]
        _       <- fixture.invoke("ticker", "{}", g, "tick")
        _       <- fixture.next(g)
        _       <- fixture.next(g)
        _       <- fixture.rap.cancelToolCall(fixture.registry.baseUrls, g, ToolCallId("tick"))
        stopped <- fixture.callsUntil(!_.exists(_._1 == g))
        inbox   <- fixture.inbox(g)
        _       <- inbox.takeAll
        late    <- inbox.takeAll.delay(200.millis)
      yield assertTrue(stopped.isDefined, late.isEmpty)
    ,
    test("close_thread interrupts the thread's calls and leaves others running"):
      val closing = group("closing")
      val other   = group("other")
      for
        fixture <- ZIO.service[Fixture]
        _       <- fixture.invoke("slow", "{}", closing, "slow-1")
        _       <- fixture.invoke("slow", "{}", other, "slow-2")
        _       <- fixture.callsUntil(calls => Set(closing, other).subsetOf(calls.map(_._1)))
        _       <- fixture.rap.closeThread(fixture.registry.baseUrls, closing)
        left    <- fixture.callsUntil(!_.exists(_._1 == closing))
        _       <- fixture.rap.cancelToolCall(fixture.registry.baseUrls, other, ToolCallId("slow-2"))
      yield assertTrue(left.exists(_.contains(other -> ToolCallId("slow-2"))))
    ,
    test("a duplicate invocation of a running call is ignored"):
      val g = group("duplicate")
      for
        fixture <- ZIO.service[Fixture]
        _       <- fixture.invoke("slow", "{}", g, "dup")
        _       <- fixture.invoke("slow", "{}", g, "dup")
        calls   <- fixture.server.runningCalls
        _       <- fixture.rap.cancelToolCall(fixture.registry.baseUrls, g, ToolCallId("dup"))
      yield assertTrue(calls.count(_._1 == g) == 1)
    ,
    test("a user choice is answered at its response_url and the call completes"):
      val g = group("confirm")
      for
        fixture <- ZIO.service[Fixture]
        _       <- fixture.invoke("confirm", """{"action":"deploy"}""", g, "ask")
        choice  <- fixture.next(g).flatMap:
                     case c: CallbackMessage.UserChoice => ZIO.succeed(c)
                     case other                         => ZIO.fail(Exception(s"expected a user_choice, got $other"))
        _       <- fixture.rap.respondToUserChoice(choice, Some(0))
        result  <- fixture.next(g)
      yield assertTrue(
        choice.choices.toChunk == Chunk("Yes", "No"),
        choice.default == 1,
        choice.responseUrl == (fixture.base / "user_choice_response").addQueryParam("group_id", g.value),
        text(result) == Some("deploy: Yes"),
      )
    ,
    test("a dismissed user choice is answered with its default"):
      val g = group("dismiss")
      for
        fixture <- ZIO.service[Fixture]
        _       <- fixture.invoke("confirm", """{"action":"delete"}""", g, "ask-2")
        choice  <- fixture.next(g).flatMap:
                     case c: CallbackMessage.UserChoice => ZIO.succeed(c)
                     case other                         => ZIO.fail(Exception(s"expected a user_choice, got $other"))
        _       <- fixture.rap.respondToUserChoice(choice, None)
        result  <- fixture.next(g)
      yield assertTrue(text(result) == Some("delete: No"))
    ,
    test("an undecodable invocation is refused with a 4xx, which the runtime does not retry"):
      for
        fixture  <- ZIO.service[Fixture]
        response <- ZClient.batched(Request.post(fixture.base / "invoke", Body.fromString("""{"operation":"echo"}""")))
        broken    = RegisteredTool(
                      ToolDefinition(ToolName.unsafe("echo"), "", Json.Obj()),
                      fixture.registry.get(ToolName.unsafe("echo")).get.toolset.copy(endpoint = fixture.base / "nowhere"),
                      fixture.base,
                    )
        refused  <- fixture.rap.invoke(broken, fixture.invocation("echo", "{}", group("refused"), "x")).flip
      yield assertTrue(
        response.status == Status.BadRequest,
        refused match
          case DeliveryError.Rejected(_, status, _) => status == Status.NotFound
          case _                                    => false
      )
    ,
    test("close_thread and cancel_tool_call answer 200 even for unknown or unreadable requests"):
      for
        fixture <- ZIO.service[Fixture]
        close   <- ZClient.batched(Request.post(fixture.base / "close_thread", Body.fromString("""{"thread_id":"unknown"}""")))
        cancel  <- ZClient.batched(Request.post(fixture.base / "cancel_tool_call", Body.fromString("garbage")))
      yield assertTrue(close.status == Status.Ok, cancel.status == Status.Ok)
    ,
    test("the callback endpoint rejects messages that break the spec's rules"):
      for
        fixture  <- ZIO.service[Fixture]
        noBody   <- ZClient.batched(Request.post(fixture.callbackUrl, Body.fromString("""{"type":"tool_result","group_id":"g","id":"c"}""")))
        unknown  <- ZClient.batched(Request.post(fixture.callbackUrl, Body.fromString("""{"type":"bogus","group_id":"g"}""")))
      yield assertTrue(noBody.status == Status.BadRequest, unknown.status == Status.BadRequest)
    ,
  ).provideShared(
    Fixture.layer,
    Server.defaultWith(_.onAnyOpenPort),
    Client.default,
  ) @@ TestAspect.withLiveClock @@ TestAspect.timeout(60.seconds)
