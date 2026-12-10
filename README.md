# zio-rap

[![javadocs.dev](https://www.javadocs.dev/com.jamesward/zio-rap_3/badge.svg)](https://www.javadocs.dev/com.jamesward/zio-rap_3/latest)

[Reactive Agent Protocol (RAP)](https://infinity.hydro.run/docs/rap/what-is-rap/) for Scala 3 and ZIO.

RAP is an asynchronous, HTTP-based contract between agent runtimes and tools. The runtime POSTs an invocation, the
tool acknowledges it with a `200` straight away, and the tool later POSTs the result (and, for subscriptions, events)
to the invocation's `callback_url`. This library implements both sides on [zio-http](https://github.com/zio/zio-http),
with typed models for every message, derived with [zio-schema](https://github.com/zio/zio-schema).

```scala
libraryDependencies += "com.jamesward" %% "zio-rap" % "<version>"
```

## Tool server

Define tools with typed arguments; each tool's `inputSchema` is generated from its argument type.

```scala
import com.jamesward.ziorap.model.*
import com.jamesward.ziorap.server.*
import zio.*
import zio.http.*
import zio.schema.{Schema, derived}
import zio.stream.ZStream

final case class AddArgs(a: Int, b: Int) derives Schema
final case class WatchArgs(intervalSeconds: Int) derives Schema
final case class DeployArgs(service: String) derives Schema

val add = RapTool.typed[Any, AddArgs](ToolName.unsafe("add"), "Adds two integers"): (args, _) =>
  ZIO.succeed(ToolResponse.text((args.a + args.b).toString))

// A subscription: the confirmation is the result, then each element of the stream is a subscription_event.
val watch = RapTool.typed[Any, WatchArgs](ToolName.unsafe("watch"), "Ticks until cancelled"): (args, ctx) =>
  val ticks = ZStream.iterate(1)(_ + 1).schedule(Schedule.spaced(args.intervalSeconds.seconds)).map(n => Event(s"tick $n"))
  ZIO.succeed(ToolResponse.Subscribe(ToolOutput.text(s"Subscription ID: ${ctx.toolCallId.value}"), ticks))

// Ask the user before acting: sends a user_choice and waits for the runtime's answer.
val deploy = RapTool.typed[Any, DeployArgs](ToolName.unsafe("deploy"), "Deploys a service"): (args, ctx) =>
  ctx.askUser(s"Deploy ${args.service}?", NonEmptyChunk("Yes", "No"), default = 1).flatMap:
    case 0 => ZIO.succeed(ToolResponse.text(s"Deployed ${args.service}"))
    case _ => ZIO.fail(ToolError("the user declined the deployment"))

object Tools extends ZIOAppDefault:
  def run =
    val config = RapServerConfig(ToolsetName.unsafe("my-tools"), Some("Example tools"), URL.decode("http://localhost:3001").toOption.get)
    ZIO
      .scoped(RapServer.make(config, NonEmptyChunk(add, watch, deploy)).flatMap(server => Server.serve(server.routes)))
      .provide(Server.defaultWithPort(3001), Client.default)
```

The server provides:

| Route | |
|---|---|
| `GET /.well-known/rap-toolset` | the toolset, with `endpoint` = `{baseUrl}/invoke` |
| `POST /invoke` | acknowledges with `200`, then runs the call in the background and POSTs its `tool_result` |
| `POST /cancel_tool_call` | interrupts the call (always `200`) |
| `POST /close_thread` | interrupts the thread's calls and runs `onThreadClosed` (always `200`) |
| `POST /user_choice_response` | answers a waiting `ctx.askUser` |
| `POST /migrate` | only when a `migration` is given; the toolset then says `needsMigration` |

Unknown operations, arguments that don't decode and `ToolError`s become results whose text starts with `Error: `.
Failed callbacks are retried with exponential backoff on 5xx and connection errors, never on 4xx (see `RetryPolicy`).
A handler can also send `oauth` (`ctx.requestAuthorization`) and `view_update` (`ctx.updateView`) messages.

Calls and subscriptions are kept in memory, so they don't survive a restart.

## Runtime

The runtime side covers the protocol, not the agent loop: you bring the model, the conversation store and the
per-thread serialization.

```scala
import com.jamesward.ziorap.runtime.*

for
  rap      <- ZIO.service[RapClient]                       // RapClient.layer
  tracker  <- ZIO.service[CallTracker]                     // CallTracker.layer
  registry <- rap.loadRegistry(Chunk(toolServerBaseUrl))   // fetches and validates every toolset
  tool      = registry.get(ToolName.unsafe("add")).get
  call      = ToolInvocation(tool.name, arguments, ToolCallId("call_1"), None, callbackUrl, threadId)
  _        <- tracker.register(PendingCall(threadId, call.id, tool.name, arguments))
  _        <- rap.invoke(tool, call)                       // a failure here means the tool never accepted the call
yield ()

// Mount the callback endpoint every callback_url points at, and route each message.
val callbacks = CallbackRoutes(Method.POST / "callback", message =>
  tracker.accept(message).flatMap:
    case Disposition.Result(call, result)   => ??? // give the result to the model
    case Disposition.Deferred(call, ask)    => ??? // show the oauth link or the choice to the user
    case Disposition.Event(sub, event)      => ??? // inject a receive_event__injected call (RuntimeTools.injectedEvent)
    case Disposition.View(update)           => ??? // store and broadcast the view
    case Disposition.Discard(reason)        => ZIO.logInfo(reason)
)
```

- `ToolRegistry` leaves out every tool of a toolset that fails to load or validate, and any tool name that is in
  more than one toolset or reserved by the runtime (`cancel_subscription`, `receive_event__injected`).
- `CallTracker` matches callbacks to pending calls by `group_id` and id, discards duplicates, late and unknown
  messages, and tracks subscriptions per thread; `cancelSubscription` backs the built-in `cancel_subscription` tool
  (`RuntimeTools.cancelSubscriptionDefinition`).
- `RapClient.closeThread` and `cancelToolCall` notify every configured server, concurrently and without retries;
  `respondToUserChoice` answers a `user_choice` (its default when dismissed); `migrate` calls `/migrate`.

## Development

See [AGENTS.md](AGENTS.md). Validate with:

```bash
./sbta "Test / compile; testFull"
```

`./sbta Test/run` starts a dev tool server with the example tools on port 3001.

## License

[Apache License 2.0](LICENSE)
