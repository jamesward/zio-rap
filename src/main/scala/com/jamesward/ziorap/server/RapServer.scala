package com.jamesward.ziorap.server

import com.jamesward.ziorap.http.{DeliveryError, JsonPost, RetryPolicy}
import com.jamesward.ziorap.model.*
import zio.*
import zio.http.*
import zio.schema.Schema
import zio.schema.codec.JsonCodec.schemaBasedBinaryCodec
import zio.stream.ZStream

/**
 * @param baseUrl the URL runtimes reach this server at; the toolset's `endpoint` and `response_url`s are built from it
 */
final case class RapServerConfig(
    name: ToolsetName,
    description: Option[String],
    baseUrl: URL,
    retry: RetryPolicy = RetryPolicy.default,
)

/** Tool names that occur more than once in a server's tools. */
final case class DuplicateToolNames(names: Set[ToolName])

private final case class CallKey(groupId: GroupId, toolCallId: ToolCallId) derives CanEqual

/**
 * A RAP tool server: serves the toolset, acknowledges invocations at once, runs them in the background and delivers
 * their results, subscription events and deferred messages to each invocation's `callback_url`.
 *
 * Calls run until they finish, the runtime cancels them, their thread is closed or the server's scope closes. Calls
 * and subscriptions live in memory only, so they don't survive a restart.
 */
final case class RapServer[R](
    config: RapServerConfig,
    tools: Map[ToolName, RapTool[R]],
    toolset: Toolset,
    client: Client,
    userChoices: UserChoices,
    running: Ref.Synchronized[Map[CallKey, Fiber.Runtime[Nothing, Unit]]],
    migration: Option[Migrate => ZIO[R, String, Unit]],
    onThreadClosed: GroupId => URIO[R, Unit],
):

  def routes: Routes[R, Nothing] =
    val core = Routes(
      Method.GET / ".well-known" / "rap-toolset" -> handler(json(toolset)),
      Method.POST / Paths.invoke                 -> handler((request: Request) => invoke(request)),
      Method.POST / Paths.closeThread            -> handler((request: Request) => closeThread(request)),
      Method.POST / Paths.cancelToolCall         -> handler((request: Request) => cancelToolCall(request)),
      Method.POST / Paths.userChoiceResponse     -> handler((request: Request) => userChoiceResponse(request)),
    )
    migration match
      case Some(migrate) => core :+ (Method.POST / Paths.migrate -> handler((request: Request) => runMigration(request, migrate)))
      case None          => core

  /** The calls currently running, as (thread, call) pairs. */
  def runningCalls: UIO[Set[(GroupId, ToolCallId)]] =
    running.get.map(_.keySet.map(key => (key.groupId, key.toolCallId)))

  private def json[A: Schema](a: A): Response =
    Response(body = Body.from(a)).addHeader(Header.ContentType(MediaType.application.json))

  private def invoke(request: Request): URIO[R, Response] =
    request.body
      .to[ToolInvocation]
      .foldZIO(
        e => ZIO.logWarning(s"rejected an invocation that could not be decoded: ${e.getMessage}")
          .as(Response.badRequest("not a valid RAP tool invocation")),
        invocation => start(invocation).as(Response.ok),
      )

  private def start(invocation: ToolInvocation): URIO[R, Unit] =
    val key = CallKey(invocation.groupId, invocation.id)
    running
      .modifyZIO: calls =>
        if calls.contains(key) then ZIO.succeed(false -> calls)
        else
          // The fiber's own removal waits for this modifyZIO to finish, so it can't run before the fiber is added.
          process(invocation)
            .ensuring(running.update(_ - key))
            .forkDaemon
            .map(fiber => true -> calls.updated(key, fiber))
      .flatMap: started =>
        ZIO.logInfo(s"ignored a duplicate invocation of ${invocation.id.value} in ${invocation.groupId.value}")
          .unless(started)
          .unit

  private def process(invocation: ToolInvocation): URIO[R, Unit] =
    val context = ToolContext(invocation, deliver(invocation.callbackUrl, _), userChoices)
    tools.get(invocation.operation) match
      case None =>
        ZIO.logWarning(s"invocation ${invocation.id.value} names unknown operation ${invocation.operation.value}") *>
          reply(invocation, ToolOutput.error(s"unknown operation '${invocation.operation.value}'"), subscription = false)
      case Some(tool) =>
        ZIO.logAnnotate("tool_call_id", invocation.id.value):
          tool
            .run(invocation.arguments, context)
            .foldCauseZIO(
              cause => failed(invocation, cause),
              {
                case ToolResponse.Reply(output) =>
                  reply(invocation, output, subscription = false)
                case ToolResponse.Subscribe(confirmation, events) =>
                  reply(invocation, confirmation, subscription = true) *> subscription(invocation, events)
              },
            )

  private def failed(invocation: ToolInvocation, cause: Cause[ToolError]): UIO[Unit] =
    if cause.isInterruptedOnly then ZIO.logInfo(s"call ${invocation.id.value} was cancelled")
    else
      cause.failureOrCause match
        case Left(ToolError(message)) =>
          ZIO.logWarning(s"call ${invocation.id.value} of ${invocation.operation.value} failed: $message") *>
            reply(invocation, ToolOutput.error(message), subscription = false)
        case Right(_) =>
          ZIO.logErrorCause(s"call ${invocation.id.value} of ${invocation.operation.value} failed unexpectedly", cause) *>
            reply(invocation, ToolOutput.error("the tool failed unexpectedly"), subscription = false)

  private def reply(invocation: ToolInvocation, output: ToolOutput, subscription: Boolean): UIO[Unit] =
    deliver(invocation.callbackUrl, output.toResult(invocation, subscription))
      .catchAll(e => ZIO.logError(s"could not deliver the result of call ${invocation.id.value}: ${e.message}"))

  private def subscription[R1 <: R](invocation: ToolInvocation, events: ZStream[R1, ToolError, Event]): URIO[R1, Unit] =
    def send(event: Event): IO[DeliveryError, Unit] =
      deliver(
        invocation.callbackUrl,
        CallbackMessage.SubscriptionEvent(invocation.groupId, invocation.id, event.text, event.associative, event.isFinal),
      )

    val finalNotice = Event("Subscription ended.", isFinal = true)

    events
      .takeUntil(_.isFinal)
      .mapZIO(event => send(event).as(event))
      .runFold(false)((_, event) => event.isFinal)
      .flatMap(endedWithFinal => send(finalNotice).unless(endedWithFinal).unit)
      .foldCauseZIO(
        cause =>
          if cause.isInterruptedOnly then ZIO.logInfo(s"subscription ${invocation.id.value} was cancelled")
          else
            cause.failureOrCause match
              case Left(e: DeliveryError) =>
                ZIO.logWarning(s"stopped subscription ${invocation.id.value}: ${e.message}")
              case Left(ToolError(message)) =>
                ZIO.logWarning(s"subscription ${invocation.id.value} failed: $message") *>
                  send(Event(s"Error: $message", isFinal = true))
                    .catchAll(e => ZIO.logWarning(s"could not end subscription ${invocation.id.value}: ${e.message}"))
              case Right(_) =>
                ZIO.logErrorCause(s"subscription ${invocation.id.value} failed unexpectedly", cause) *>
                  send(Event("Error: the subscription failed unexpectedly", isFinal = true))
                    .catchAll(e => ZIO.logWarning(s"could not end subscription ${invocation.id.value}: ${e.message}"))
        ,
        _ => ZIO.logInfo(s"subscription ${invocation.id.value} ended"),
      )

  private def deliver(url: URL, message: CallbackMessage): IO[DeliveryError, Unit] =
    JsonPost[CallbackMessage](client, url, message, config.retry)

  private def interrupt(select: CallKey => Boolean): UIO[Unit] =
    running.get.flatMap(calls => ZIO.foreachParDiscard(calls.collect { case (key, fiber) if select(key) => fiber })(_.interrupt))

  // close_thread and cancel_tool_call always answer 200, even for bodies they can't read, as the spec requires.
  private def closeThread(request: Request): URIO[R, Response] =
    request.body
      .to[CloseThread]
      .foldZIO(
        e => ZIO.logWarning(s"ignored an unreadable close_thread: ${e.getMessage}"),
        close =>
          ZIO.logInfo(s"closing thread ${close.threadId.value}") *>
            (interrupt(_.groupId == close.threadId) *> onThreadClosed(close.threadId)).forkDaemon.unit,
      )
      .as(Response.ok)

  private def cancelToolCall(request: Request): UIO[Response] =
    request.body
      .to[CancelToolCall]
      .foldZIO(
        e => ZIO.logWarning(s"ignored an unreadable cancel_tool_call: ${e.getMessage}"),
        cancel =>
          ZIO.logInfo(s"cancelling call ${cancel.toolCallId.value} in ${cancel.threadId.value}") *>
            interrupt(_ == CallKey(cancel.threadId, cancel.toolCallId)).forkDaemon.unit,
      )
      .as(Response.ok)

  private def userChoiceResponse(request: Request): UIO[Response] =
    request.queryParam(UserChoices.groupParam).map(GroupId(_)) match
      case None => ZIO.succeed(Response.badRequest(s"missing the ${UserChoices.groupParam} query parameter"))
      case Some(groupId) =>
        request.body
          .to[UserChoiceResponse]
          .foldZIO(
            e => ZIO.logWarning(s"rejected an unreadable user choice response: ${e.getMessage}")
              .as(Response.badRequest("not a valid user choice response")),
            response =>
              userChoices.answer(groupId, response).map: answered =>
                if answered then Response.ok
                else Response.notFound(s"no call ${response.id.value} in ${groupId.value} is waiting for a choice"),
          )

  private def runMigration(request: Request, migrate: Migrate => ZIO[R, String, Unit]): URIO[R, Response] =
    request.body
      .to[Migrate]
      .foldZIO(
        e => ZIO.logWarning(s"rejected an unreadable migrate: ${e.getMessage}").as(Response.badRequest("not a valid migrate request")),
        migration =>
          migrate(migration).foldZIO(
            message =>
              ZIO.logError(s"migration of session ${migration.sessionId.value} failed: $message")
                .as(Response.internalServerError(message)),
            _ => ZIO.logInfo(s"migrated session ${migration.sessionId.value}").as(Response.ok),
          ),
      )

object RapServer:

  /**
   * Builds a server for `tools`. When the scope closes, every running call is interrupted.
   *
   * @param migration when given, the toolset says `needsMigration` and `POST /migrate` runs it; it must only succeed
   *   once the destination has all of the session's state
   * @param onThreadClosed cleanup for a closed thread's resources, after its running calls are interrupted
   */
  def make[R](
      config: RapServerConfig,
      tools: NonEmptyChunk[RapTool[R]],
      migration: Option[Migrate => ZIO[R, String, Unit]] = None,
      onThreadClosed: GroupId => URIO[R, Unit] = (_: GroupId) => ZIO.unit,
  ): ZIO[Client & Scope, DuplicateToolNames, RapServer[R]] =
    val toolset = Toolset(
      name = config.name,
      description = config.description,
      endpoint = config.baseUrl / Paths.invoke,
      tools = tools.map(_.definition),
      needsMigration = migration.isDefined,
    )
    val duplicates = toolset.duplicateToolNames
    for
      _           <- ZIO.fail(DuplicateToolNames(duplicates)).when(duplicates.nonEmpty)
      client      <- ZIO.service[Client]
      userChoices <- UserChoices.make(config.baseUrl / Paths.userChoiceResponse)
      running     <- Ref.Synchronized.make(Map.empty[CallKey, Fiber.Runtime[Nothing, Unit]])
      _           <- ZIO.addFinalizer(running.get.flatMap(calls => ZIO.foreachParDiscard(calls.values)(_.interrupt)))
    yield RapServer(
      config,
      tools.map(tool => tool.name -> tool).toMap,
      toolset,
      client,
      userChoices,
      running,
      migration,
      onThreadClosed,
    )
