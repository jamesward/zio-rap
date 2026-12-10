package com.jamesward.ziorap.runtime

import com.jamesward.ziorap.model.*
import zio.*
import zio.http.URL
import zio.json.ast.Json
import zio.test.*

object CallTrackerSpec extends ZIOSpecDefault:

  private val g    = GroupId("g")
  private val call = PendingCall(g, ToolCallId("c"), ToolName.unsafe("watch"), Json.Obj())
  private val url  = URL.decode("https://example.com/x").toOption.get

  private def result(subscription: Boolean = false): CallbackMessage =
    CallbackMessage.ToolResult(g, call.id, text = Some("ok"), subscription = subscription)

  private def event(isFinal: Boolean = false): CallbackMessage =
    CallbackMessage.SubscriptionEvent(g, call.id, "e", `final` = isFinal)

  private def kind(d: Disposition): String = d match
    case _: Disposition.Result   => "result"
    case _: Disposition.Deferred => "deferred"
    case _: Disposition.Event    => "event"
    case _: Disposition.View     => "view"
    case _: Disposition.Discard  => "discard"

  def spec = suite("CallTracker")(
    test("a result is delivered once; duplicates and unknown calls are discarded"):
      for
        tracker   <- CallTracker.make
        unknown   <- tracker.accept(result())
        _         <- tracker.register(call)
        first     <- tracker.accept(result())
        duplicate <- tracker.accept(result())
      yield assertTrue(kind(unknown) == "discard", kind(first) == "result", kind(duplicate) == "discard")
    ,
    test("oauth and user_choice keep the call pending until its result"):
      for
        tracker <- CallTracker.make
        _       <- tracker.register(call)
        oauth   <- tracker.accept(CallbackMessage.OAuth(g, call.id, None, url))
        choice  <- tracker.accept(CallbackMessage.UserChoice(g, call.id, None, "p", NonEmptyChunk("a"), 0, url))
        pending <- tracker.pending(g)
        done    <- tracker.accept(result())
      yield assertTrue(kind(oauth) == "deferred", kind(choice) == "deferred", pending == Chunk(call), kind(done) == "result")
    ,
    test("events reach only active subscriptions, and a final event ends one"):
      for
        tracker <- CallTracker.make
        _       <- tracker.register(call)
        early   <- tracker.accept(event())
        _       <- tracker.accept(result(subscription = true))
        subs    <- tracker.subscriptions(g)
        e1      <- tracker.accept(event())
        last    <- tracker.accept(event(isFinal = true))
        late    <- tracker.accept(event())
      yield assertTrue(
        kind(early) == "discard",
        subs == Chunk(call),
        kind(e1) == "event",
        kind(last) == "event",
        kind(late) == "discard",
      )
    ,
    test("cancel_subscription only works for the thread's own subscriptions"):
      for
        tracker   <- CallTracker.make
        _         <- tracker.register(call)
        _         <- tracker.accept(result(subscription = true))
        otherThread <- tracker.cancelSubscription(GroupId("other"), call.id).either
        cancelled <- tracker.cancelSubscription(g, call.id)
        after     <- tracker.accept(event())
      yield assertTrue(otherThread.isLeft, cancelled == call, kind(after) == "discard")
    ,
    test("a cancelled call's late result is discarded"):
      for
        tracker   <- CallTracker.make
        _         <- tracker.register(call)
        cancelled <- tracker.cancel(g, call.id)
        late      <- tracker.accept(result())
      yield assertTrue(cancelled == Some(call), kind(late) == "discard")
    ,
    test("view updates need a known thread, and closing a thread forgets it"):
      val view = CallbackMessage.ViewUpdate(g, "diff", Json.Obj())
      for
        tracker <- CallTracker.make
        unknown <- tracker.accept(view)
        _       <- tracker.registerThread(g)
        known   <- tracker.accept(view)
        _       <- tracker.register(call)
        _       <- tracker.closeThread(g)
        gone    <- tracker.accept(view)
        orphan  <- tracker.accept(result())
      yield assertTrue(kind(unknown) == "discard", kind(known) == "view", kind(gone) == "discard", kind(orphan) == "discard")
    ,
  )

object ToolRegistrySpec extends ZIOSpecDefault:

  private def url(host: String) = URL.decode(s"https://$host/").toOption.get

  private def toolset(host: String, names: String*): (URL, Toolset) =
    url(host) -> Toolset(
      ToolsetName.unsafe(host),
      None,
      url(host) / "invoke",
      NonEmptyChunk.fromIterableOption(names.map(n => ToolDefinition(ToolName.unsafe(n), n, Json.Obj()))).get,
    )

  def spec = suite("ToolRegistry")(
    test("tool names in more than one toolset, or reserved by the runtime, are left out"):
      val registry = ToolRegistry.from(
        Chunk(url("a"), url("b"), url("down")),
        Chunk(toolset("a", "search", "shared"), toolset("b", "shared", "cancel_subscription")),
        Chunk.empty,
      )
      assertTrue(
        registry.tools.keySet.map(_.value) == Set("search"),
        registry.problems.size == 2,
        registry.baseUrls.size == 3,
      )
  )
