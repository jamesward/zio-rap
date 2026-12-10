package com.jamesward.ziorap.runtime

import com.jamesward.ziorap.model.*
import zio.*
import zio.json.ast.Json
import zio.test.*

object ViewStoreSpec extends ZIOSpecDefault:

  private given CanEqual[Json, Json] = CanEqual.derived

  private val g     = GroupId("g")
  private val other = GroupId("other")

  private def view(groupId: GroupId, viewType: String, content: Json): CallbackMessage.ViewUpdate =
    CallbackMessage.ViewUpdate(groupId, viewType, content)

  def spec = suite("ViewStore")(
    test("a client's stream replays the active views, then follows the thread's updates"):
      for
        store   <- ViewStore.make()
        _       <- store.publish(view(g, "diff", Json.Str("v1")))
        _       <- store.publish(view(g, "diff", Json.Str("v2")))
        _       <- store.publish(view(g, "plan", Json.Str("p1")))
        _       <- store.publish(view(other, "diff", Json.Str("elsewhere")))
        seen    <- Queue.unbounded[CallbackMessage.ViewUpdate]
        client  <- store.stream(g).runForeach(seen.offer).fork
        replay  <- seen.takeN(2)
        _       <- store.publish(view(other, "diff", Json.Str("ignored")))
        _       <- store.publish(view(g, "diff", Json.Str("v3")))
        live    <- seen.take
        _       <- client.interrupt
      yield assertTrue(
        replay.map(u => u.viewType -> u.content).toSet == Set("diff" -> Json.Str("v2"), "plan" -> Json.Str("p1")),
        live.content == Json.Str("v3"),
      )
    ,
    test("empty content clears a view, and closing a thread forgets its views"):
      for
        store   <- ViewStore.make()
        _       <- store.publish(view(g, "diff", Json.Str("v1")))
        _       <- store.publish(view(g, "plan", Json.Str("p1")))
        _       <- store.publish(view(g, "diff", Json.Obj()))
        cleared <- store.views(g)
        _       <- store.closeThread(g)
        closed  <- store.views(g)
      yield assertTrue(cleared.keySet == Set("plan"), closed.isEmpty)
    ,
  )

object RuntimeInboxSpec extends ZIOSpecDefault:

  private val call = PendingCall(GroupId("a"), ToolCallId("c"), ToolName.unsafe("t"), Json.Obj())

  private def describe(input: ThreadInput): String = input match
    case ThreadInput.User(text)                          => s"user:$text"
    case ThreadInput.Tool(Disposition.Result(_, result)) => s"result:${result.text.getOrElse("")}"
    case ThreadInput.Tool(Disposition.View(update))      => s"view:${update.viewType}"
    case ThreadInput.Tool(Disposition.Discard(_))        => "discard"
    case ThreadInput.Tool(_)                             => "other"

  def spec = suite("RuntimeInbox")(
    test("each thread's inputs are processed in order, one at a time, while other threads run"):
      for
        tracker <- CallTracker.make
        views   <- ViewStore.make()
        log     <- Ref.make(Chunk.empty[(GroupId, String)])
        gate    <- Promise.make[Nothing, Unit]
        inbox   <- RuntimeInbox.make(tracker, views): (groupId, input) =>
                     // Thread "a"'s first input blocks until thread "b" has been processed.
                     gate.await.when(describe(input) == "user:first") *>
                       log.update(_ :+ (groupId -> describe(input))) *>
                       gate.succeed(()).when(groupId == GroupId("b")).unit
        _       <- tracker.register(call)
        _       <- inbox.userMessage(GroupId("a"), "first")
        _       <- inbox.callback(CallbackMessage.ToolResult(call.groupId, call.id, text = Some("done")))
        _       <- inbox.userMessage(GroupId("a"), "second")
        _       <- inbox.userMessage(GroupId("b"), "hello")
        entries <- log.get.repeatUntil(_.size == 4)
      yield assertTrue(
        entries.head == (GroupId("b") -> "user:hello"),
        entries.filter(_._1 == GroupId("a")).map(_._2) == Chunk("user:first", "result:done", "user:second"),
      )
    ,
    test("view updates are stored and broadcast before the thread sees them"):
      val g = GroupId("v")
      for
        tracker <- CallTracker.make
        views   <- ViewStore.make()
        seen    <- Queue.unbounded[Map[String, Json]]
        inbox   <- RuntimeInbox.make(tracker, views)((groupId, _) => views.views(groupId).flatMap(seen.offer).unit)
        _       <- tracker.registerThread(g)
        _       <- inbox.callback(CallbackMessage.ViewUpdate(g, "diff", Json.Str("patch")))
        stored  <- seen.take
      yield assertTrue(stored.keySet == Set("diff"))
    ,
    test("closing a thread processes what is queued, then forgets the thread"):
      val g = GroupId("closing")
      for
        tracker <- CallTracker.make
        views   <- ViewStore.make()
        log     <- Queue.unbounded[String]
        inbox   <- RuntimeInbox.make(tracker, views)((_, input) => log.offer(describe(input)).unit)
        _       <- tracker.register(call.copy(groupId = g))
        _       <- inbox.userMessage(g, "last words")
        _       <- inbox.closeThread(g)
        first   <- log.take
        _       <- tracker.pending(g).repeatUntil(_.isEmpty)
        _       <- inbox.callback(CallbackMessage.ToolResult(g, call.id, text = Some("late")))
        late    <- log.take
      yield assertTrue(first == "user:last words", late == "discard")
    ,
  ) @@ TestAspect.timeout(10.seconds)
