package com.jamesward.ziorap.server

import com.jamesward.ziorap.http.DeliveryError
import com.jamesward.ziorap.model.*
import zio.*
import zio.http.URL
import zio.http.endpoint.openapi.JsonSchema
import zio.json.*
import zio.json.ast.Json
import zio.schema.Schema
import zio.schema.codec.JsonCodec
import zio.stream.ZStream

/** A failure a tool reports to the model, delivered as a `tool_result` whose text starts with `Error: `. */
final case class ToolError(message: String)

/** One event of a subscription. */
final case class Event(text: String, associative: Boolean = false, isFinal: Boolean = false)

/** What a tool's handler produces for a call. */
enum ToolResponse[-R]:
  /** A terminal result. */
  case Reply(output: ToolOutput) extends ToolResponse[Any]

  /**
   * A subscription: `confirmation` is sent as the result (with `subscription: true`), then every element of `events`
   * as a `subscription_event`, until the stream ends, an event is final, or the runtime cancels the call.
   */
  case Subscribe[R](confirmation: ToolOutput, events: ZStream[R, ToolError, Event]) extends ToolResponse[R]

object ToolResponse:
  def text(text: String): ToolResponse[Any] = Reply(ToolOutput.text(text))

/** What a handler knows about the call it serves, and the deferred messages it can send for it. */
final case class ToolContext(
    invocation: ToolInvocation,
    send: CallbackMessage => IO[DeliveryError, Unit],
    userChoices: UserChoices,
):
  def groupId: GroupId           = invocation.groupId
  def toolCallId: ToolCallId     = invocation.id
  def userId: Option[UserId]     = invocation.userId

  /** Sends a `user_choice` and waits for the runtime's answer: the selected index into `choices`. */
  def askUser(prompt: String, choices: NonEmptyChunk[String], default: Int): IO[ToolError, Int] =
    userChoices.ask(invocation, prompt, choices, default, send)

  /**
   * Sends an `oauth` message. The tool's own OAuth callback must later finish the call; the call's handler should
   * return the result once it has the token (or an error when the user denies access).
   */
  def requestAuthorization(authUrl: URL): IO[ToolError, Unit] =
    send(CallbackMessage.OAuth(groupId, toolCallId, invocation.callId, authUrl))
      .mapError(e => ToolError(s"could not ask for authorization: ${e.message}"))

  /** Sends each element of `contents` as the latest content of a view of this thread, as it is produced. */
  def updateViews[R](viewType: String, contents: ZStream[R, ToolError, Json]): ZIO[R, ToolError, Unit] =
    contents.runForeach(updateView(viewType, _))

  /** Sends the latest content of a view of this thread. */
  def updateView(viewType: String, content: Json): IO[ToolError, Unit] =
    send(CallbackMessage.ViewUpdate(groupId, viewType, content))
      .mapError(e => ToolError(s"could not update the $viewType view: ${e.message}"))

/** A tool: its definition, as listed in the toolset, and its handler. */
final case class RapTool[-R](
    definition: ToolDefinition,
    run: (Json, ToolContext) => ZIO[R, ToolError, ToolResponse[R]],
):
  def name: ToolName = definition.name

object RapTool:

  /** A tool whose arguments decode to `A`; its `inputSchema` is generated from `A`'s schema. */
  def typed[R, A](name: ToolName, description: String)(
      handler: (A, ToolContext) => ZIO[R, ToolError, ToolResponse[R]]
  )(using schema: Schema[A]): RapTool[R] =
    val decoder = JsonCodec.jsonDecoder(schema)
    RapTool(
      ToolDefinition(name, description, inputSchemaOf(schema)),
      (arguments, ctx) =>
        ZIO
          .fromEither(decoder.fromJsonAST(arguments))
          .mapError(e => ToolError(s"invalid arguments for ${name.value}: $e"))
          .flatMap(handler(_, ctx)),
    )

  /** JSON Schema for `A`, as zio-http generates it for OpenAPI. */
  def inputSchemaOf[A](schema: Schema[A]): Json =
    JsonSchema.fromZSchema(schema, JsonSchema.SchemaRef(JsonSchema.SchemaSpec.JsonSchema, JsonSchema.SchemaStyle.Inline)).toJson.fromJson[Json] match
      case Right(json) => json
      // zio-http's own encoder produced it, so it is always valid JSON.
      case Left(error) => throw IllegalStateException(s"zio-http produced an invalid JSON Schema: $error")

/**
 * The `user_choice` requests waiting for an answer. Each call's `response_url` carries its thread as the `group_id`
 * query parameter, because the answer itself only names the call.
 */
final case class UserChoices(responseUrl: URL, pending: Ref[Map[(GroupId, ToolCallId), Promise[Nothing, Int]]]):

  def ask(
      invocation: ToolInvocation,
      prompt: String,
      choices: NonEmptyChunk[String],
      default: Int,
      send: CallbackMessage => IO[DeliveryError, Unit],
  ): IO[ToolError, Int] =
    val key = (invocation.groupId, invocation.id)
    val message = CallbackMessage.UserChoice(
      invocation.groupId,
      invocation.id,
      invocation.callId,
      prompt,
      choices,
      default,
      responseUrl.addQueryParam(UserChoices.groupParam, invocation.groupId.value),
    )
    val validDefault = ZIO.fail(ToolError(s"default choice $default is not an index of the choices"))
      .unless(choices.indices.contains(default))
    val answer = for
      promise  <- Promise.make[Nothing, Int]
      _        <- pending.update(_.updated(key, promise))
      _        <- send(message).mapError(e => ToolError(s"User choice flow failed: ${e.message}"))
      selected <- promise.await
    yield selected
    for
      _        <- validDefault
      selected <- answer.ensuring(pending.update(_ - key))
      _        <- ZIO.fail(ToolError(s"User choice flow failed: $selected is not a valid choice"))
                    .unless(choices.indices.contains(selected))
    yield selected

  /** Completes a waiting `ask`; false when no such call is waiting. */
  def answer(groupId: GroupId, response: UserChoiceResponse): UIO[Boolean] =
    pending.get.flatMap: waiting =>
      waiting.get((groupId, response.id)) match
        case Some(promise) => promise.succeed(response.selected)
        case None          => ZIO.succeed(false)

object UserChoices:
  val groupParam: String = "group_id"

  def make(responseUrl: URL): UIO[UserChoices] =
    Ref.make(Map.empty[(GroupId, ToolCallId), Promise[Nothing, Int]]).map(UserChoices(responseUrl, _))
