package com.jamesward.ziorap.model

import zio.{Chunk, NonEmptyChunk}
import zio.http.URL
import zio.json.ast.Json
import zio.schema.annotation.{caseName, discriminatorName, fieldName, optionalField}
import zio.schema.codec.json.schemaJson
import zio.schema.{Schema, derived}

import Urls.urlSchema

/** An item of a tool result's model-facing `content`. */
@discriminatorName("type")
enum ContentItem derives Schema:
  @caseName("text") case Text(text: String)
  @caseName("image") case Image(data: String, mediaType: String)

final case class DiffView(path: String, patch: String) derives Schema
final case class ImageView(data: String, mediaType: String) derives Schema

/** A display hint for frontends (`display_as`); the model always sees `text` / `content`. */
@discriminatorName("type")
enum DisplayHint derives Schema:
  @caseName("text") case Text(content: String)
  @caseName("diff") case Diff(content: DiffView)
  @caseName("image") case Image(content: ImageView)

/** Every message a tool POSTs to an invocation's `callback_url`, discriminated by `type`. */
@discriminatorName("type")
enum CallbackMessage derives Schema:

  /** The terminal result of a call. Exactly one of `text` or `content` is required: build it with [[ToolOutput]]. */
  @caseName("tool_result") case ToolResult(
      @fieldName("group_id") groupId: GroupId,
      id: ToolCallId,
      @fieldName("call_id") callId: Option[CallId] = None,
      text: Option[String] = None,
      content: Option[Chunk[ContentItem]] = None,
      @fieldName("display_as") displayAs: Option[Chunk[DisplayHint]] = None,
      @optionalField subscription: Boolean = false,
  )

  /** An event of an active subscription. Note the call is named `tool_call_id` here, not `id`. */
  @caseName("subscription_event") case SubscriptionEvent(
      @fieldName("group_id") groupId: GroupId,
      @fieldName("tool_call_id") toolCallId: ToolCallId,
      text: String,
      @optionalField associative: Boolean = false,
      @optionalField `final`: Boolean = false,
  )

  /** The user must authorize the tool at `auth_url`; the tool sends the `tool_result` afterwards. */
  @caseName("oauth") case OAuth(
      @fieldName("group_id") groupId: GroupId,
      id: ToolCallId,
      @fieldName("call_id") callId: Option[CallId] = None,
      @fieldName("auth_url") authUrl: URL,
  )

  /** The user must pick one of `choices`; the runtime POSTs a [[UserChoiceResponse]] to `response_url`. */
  @caseName("user_choice") case UserChoice(
      @fieldName("group_id") groupId: GroupId,
      id: ToolCallId,
      @fieldName("call_id") callId: Option[CallId] = None,
      prompt: String,
      choices: NonEmptyChunk[String],
      default: Int,
      @fieldName("response_url") responseUrl: URL,
  )

  /** The latest content of a view, kept per thread and `view_type` by the runtime and not interpreted. */
  @caseName("view_update") case ViewUpdate(
      @fieldName("group_id") groupId: GroupId,
      @fieldName("view_type") viewType: String,
      content: Json,
  )

  def groupId: GroupId

object CallbackMessage:

  /** Checks the rules the wire types can't express. */
  def validate(message: CallbackMessage): Either[String, CallbackMessage] =
    message match
      case r: ToolResult if r.text.isEmpty && r.content.forall(_.isEmpty) =>
        Left("tool_result needs text or non-empty content")
      case c: UserChoice if c.default < 0 || c.default >= c.choices.size =>
        Left(s"user_choice default ${c.default} is not an index of its ${c.choices.size} choices")
      case o: OAuth if !o.authUrl.scheme.flatMap(_.isSecure).contains(true) =>
        Left("oauth auth_url must use https")
      case other => Right(other)

/** The model-facing body of a result. */
enum ResultBody:
  case Text(text: String)

  /** `fallbackText` is sent as `text` too, for runtimes that don't read `content`. */
  case Content(items: NonEmptyChunk[ContentItem], fallbackText: Option[String])

/** What a tool returns for a call, independent of the call's ids. */
final case class ToolOutput(body: ResultBody, displayAs: Chunk[DisplayHint] = Chunk.empty):

  def toResult(invocation: ToolInvocation, subscription: Boolean): CallbackMessage.ToolResult =
    val (text, content) = body match
      case ResultBody.Text(t)              => (Some(t), None)
      case ResultBody.Content(items, text) => (text, Some(items.toChunk))
    CallbackMessage.ToolResult(
      groupId = invocation.groupId,
      id = invocation.id,
      callId = invocation.callId,
      text = text,
      content = content,
      displayAs = Option.when(displayAs.nonEmpty)(displayAs),
      subscription = subscription,
    )

object ToolOutput:
  def text(text: String): ToolOutput = ToolOutput(ResultBody.Text(text))

  /** Errors are ordinary results whose text starts with `Error: `. */
  def error(message: String): ToolOutput = text(s"Error: $message")
