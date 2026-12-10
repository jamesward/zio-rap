package com.jamesward.ziorap

import com.jamesward.ziorap.model.*
import com.jamesward.ziorap.server.*
import zio.*
import zio.json.ast.Json
import zio.schema.{Schema, derived}
import zio.stream.ZStream

final case class EchoArgs(text: String) derives Schema
final case class AddArgs(a: Int, b: Int) derives Schema
final case class CountdownArgs(from: Int, intervalMillis: Int) derives Schema
final case class ConfirmArgs(action: String) derives Schema
final case class NoArgs() derives Schema

/** Tools for tests and the dev server. */
object ExampleTools:

  val echo: RapTool[Any] =
    RapTool.typed[Any, EchoArgs](ToolName.unsafe("echo"), "Replies with the given text"): (args, _) =>
      ZIO.succeed(ToolResponse.text(args.text))

  val add: RapTool[Any] =
    RapTool.typed[Any, AddArgs](ToolName.unsafe("add"), "Adds two integers"): (args, _) =>
      ZIO.succeed(ToolResponse.text((args.a + args.b).toString))

  val countdown: RapTool[Any] =
    RapTool.typed[Any, CountdownArgs](ToolName.unsafe("countdown"), "Subscribes to a countdown, one event per interval"):
      (args, ctx) =>
        val events = ZStream
          .iterate(args.from)(_ - 1)
          .takeWhile(_ >= 0)
          .schedule(Schedule.spaced(args.intervalMillis.millis))
          .map(n => Event(if n == 0 then "liftoff" else n.toString, isFinal = n == 0))
        ZIO.succeed(ToolResponse.Subscribe(ToolOutput.text(s"Subscription ID: ${ctx.toolCallId.value}"), events))

  val ticker: RapTool[Any] =
    RapTool.typed[Any, NoArgs](ToolName.unsafe("ticker"), "Subscribes to a tick every 50ms, until cancelled"): (_, _) =>
      val ticks = ZStream.iterate(1)(_ + 1).schedule(Schedule.spaced(50.millis)).map(n => Event(s"tick $n"))
      ZIO.succeed(ToolResponse.Subscribe(ToolOutput.text("ticking"), ticks))

  val slow: RapTool[Any] =
    RapTool.typed[Any, NoArgs](ToolName.unsafe("slow"), "Takes an hour"): (_, _) =>
      ZIO.succeed(ToolResponse.text("done")).delay(1.hour)

  val fail: RapTool[Any] =
    RapTool.typed[Any, NoArgs](ToolName.unsafe("fail"), "Always fails"): (_, _) =>
      ZIO.fail(ToolError("the service is down"))

  val confirm: RapTool[Any] =
    RapTool.typed[Any, ConfirmArgs](ToolName.unsafe("confirm"), "Asks the user to confirm an action"): (args, ctx) =>
      val choices = NonEmptyChunk("Yes", "No")
      ctx.askUser(s"Allow ${args.action}?", choices, default = 1).map(i => ToolResponse.text(s"${args.action}: ${choices(i)}"))

  val progress: RapTool[Any] =
    RapTool.typed[Any, NoArgs](ToolName.unsafe("progress"), "Streams its progress to a view, then finishes"): (_, ctx) =>
      val percents = ZStream(25, 50, 100).map(p => Json.Obj("percent" -> Json.Num(p)))
      ctx.updateViews("progress", percents).as(ToolResponse.text("finished"))

  val all: NonEmptyChunk[RapTool[Any]] = NonEmptyChunk(echo, add, countdown, ticker, slow, fail, confirm, progress)
