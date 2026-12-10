package com.jamesward.ziorap.runtime

import com.jamesward.ziorap.http.{DeliveryError, JsonPost, RetryPolicy}
import com.jamesward.ziorap.model.*
import zio.*
import zio.http.*
import zio.schema.codec.JsonCodec.schemaBasedBinaryCodec

/** Why a toolset could not be loaded. None of its tools are available then. */
enum ToolsetProblem:
  case Unreachable(baseUrl: URL, cause: Throwable)
  case BadStatus(baseUrl: URL, status: Status)
  case Invalid(baseUrl: URL, reason: String)

  /** The same tool name in more than one toolset, or a name the runtime reserves: no tool of that name is available. */
  case Collision(name: ToolName, baseUrls: Set[URL])

  def message: String = this match
    case Unreachable(url, cause) => s"toolset at $url is unreachable: ${cause.getMessage}"
    case BadStatus(url, status)  => s"toolset at $url answered ${status.code}"
    case Invalid(url, reason)    => s"toolset at $url is invalid: $reason"
    case Collision(name, urls)   => s"tool ${name.value} is offered by ${urls.mkString(", ")} or is reserved"

/** A tool the runtime can call, with the toolset that offers it. */
final case class RegisteredTool(definition: ToolDefinition, toolset: Toolset, baseUrl: URL):
  def name: ToolName = definition.name

/**
 * The tools of every configured toolset that loaded. `baseUrls` keeps all configured servers, loaded or not, because
 * thread closure and cancellation go to every one of them.
 */
final case class ToolRegistry(baseUrls: Chunk[URL], tools: Map[ToolName, RegisteredTool], problems: Chunk[ToolsetProblem]):
  def get(name: ToolName): Option[RegisteredTool] = tools.get(name)

  def definitions: Chunk[ToolDefinition] = Chunk.fromIterable(tools.values.map(_.definition))

  /** Servers that asked for `/migrate` before a session moves. */
  def migratingServers: Chunk[URL] =
    Chunk.fromIterable(tools.values.collect { case t if t.toolset.needsMigration => t.baseUrl }.toSet)

object ToolRegistry:

  /** Combines loaded toolsets; names in more than one toolset, or reserved by the runtime, are left out. */
  def from(baseUrls: Chunk[URL], loaded: Chunk[(URL, Toolset)], problems: Chunk[ToolsetProblem]): ToolRegistry =
    val all       = loaded.flatMap((url, toolset) => toolset.tools.toChunk.map(RegisteredTool(_, toolset, url)))
    val byName    = all.groupBy(_.name)
    val collisions = byName.collect:
      case (name, tools) if tools.size > 1 || RuntimeTools.reserved.contains(name) =>
        ToolsetProblem.Collision(name, tools.map(_.baseUrl).toSet)
    val available = byName.collect { case (name, Chunk(tool)) if !RuntimeTools.reserved.contains(name) => name -> tool }
    ToolRegistry(baseUrls, available, problems ++ Chunk.fromIterable(collisions))

/** The runtime's side of RAP: discovery, invocation and notifications to tool servers. */
final case class RapClient(client: Client, retry: RetryPolicy):

  def fetchToolset(baseUrl: URL): IO[ToolsetProblem, Toolset] =
    val request = Request.get(baseUrl / ".well-known" / "rap-toolset").addHeader(Header.Accept(MediaType.application.json))
    client
      .batched(request)
      .mapError(ToolsetProblem.Unreachable(baseUrl, _))
      .flatMap: response =>
        if response.status.code == 200 then
          response.body.to[Toolset].mapError(e => ToolsetProblem.Invalid(baseUrl, e.getMessage))
        else ZIO.fail(ToolsetProblem.BadStatus(baseUrl, response.status))
      .flatMap: toolset =>
        val duplicates = toolset.duplicateToolNames
        if duplicates.isEmpty then ZIO.succeed(toolset)
        else ZIO.fail(ToolsetProblem.Invalid(baseUrl, s"duplicate tool names ${duplicates.map(_.value).mkString(", ")}"))

  /** Fetches every toolset; each one that fails is reported in `problems` and contributes no tools. */
  def loadRegistry(baseUrls: Chunk[URL]): UIO[ToolRegistry] =
    ZIO
      .foreachPar(baseUrls)(url => fetchToolset(url).either.map(url -> _))
      .flatMap: results =>
        val loaded   = results.collect { case (url, Right(toolset)) => url -> toolset }
        val problems = results.collect { case (_, Left(problem)) => problem }
        val registry = ToolRegistry.from(baseUrls, loaded, problems)
        ZIO.foreachDiscard(registry.problems)(p => ZIO.logWarning(p.message)).as(registry)

  /**
   * Sends an invocation to the tool's endpoint, retrying 5xx and unreachable endpoints. A failure here means the tool
   * never accepted the call: record it as an error result.
   */
  def invoke(tool: RegisteredTool, invocation: ToolInvocation): IO[DeliveryError, Unit] =
    JsonPost(client, tool.toolset.endpoint, invocation, retry)

  /** Tells every server a thread closed. Best effort and never retried: fork it rather than wait. */
  def closeThread(baseUrls: Chunk[URL], groupId: GroupId): UIO[Unit] =
    notifyAll(baseUrls, Paths.closeThread, CloseThread(groupId))

  /** Tells every server a call was cancelled. Best effort and never retried: fork it rather than wait. */
  def cancelToolCall(baseUrls: Chunk[URL], groupId: GroupId, toolCallId: ToolCallId): UIO[Unit] =
    notifyAll(baseUrls, Paths.cancelToolCall, CancelToolCall(groupId, toolCallId))

  /** Answers a `user_choice`; `None` means the user dismissed it. */
  def respondToUserChoice(choice: CallbackMessage.UserChoice, selected: Option[Int]): IO[DeliveryError, Unit] =
    // The spec says a dismissed choice is answered with the tool's own default.
    val index = selected.getOrElse(choice.default)
    JsonPost(client, choice.responseUrl, UserChoiceResponse(choice.id, index), retry)

  /** Asks a `needsMigration` server to move a session's state; succeeds only once the destination has it. */
  def migrate(baseUrl: URL, sessionId: SessionId, destination: URL): IO[DeliveryError, Unit] =
    JsonPost(client, baseUrl / Paths.migrate, Migrate(sessionId, destination), RetryPolicy.none)

  private def notifyAll[A: zio.schema.Schema](baseUrls: Chunk[URL], path: String, body: A): UIO[Unit] =
    ZIO.foreachParDiscard(baseUrls): url =>
      JsonPost(client, url / path, body, RetryPolicy.none)
        .catchAll(e => ZIO.logWarning(s"$path notification failed: ${e.message}"))

object RapClient:
  val layer: URLayer[Client, RapClient] = ZLayer.fromFunction((client: Client) => RapClient(client, RetryPolicy.default))
