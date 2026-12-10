package com.jamesward.ziorap.model

import zio.NonEmptyChunk
import zio.http.URL
import zio.json.ast.Json
import zio.schema.annotation.{fieldName, optionalField}
import zio.schema.codec.json.schemaJson
import zio.schema.{Schema, derived}

import Urls.urlSchema

/** One operation a toolset offers. `inputSchema` is a JSON Schema document. */
final case class ToolDefinition(
    name: ToolName,
    description: String,
    inputSchema: Json,
    annotations: Option[Json] = None,
    displayScript: Option[String] = None,
) derives Schema

/** The document served at `GET {base}/.well-known/rap-toolset`. */
final case class Toolset(
    name: ToolsetName,
    description: Option[String] = None,
    endpoint: URL,
    tools: NonEmptyChunk[ToolDefinition],
    @optionalField needsMigration: Boolean = false,
) derives Schema:

  /** Names that occur more than once in `tools`. A toolset with any is invalid as a whole. */
  def duplicateToolNames: Set[ToolName] =
    tools.toChunk.groupBy(_.name).collect { case (name, defs) if defs.size > 1 => name }.toSet

object Toolset:
  val wellKnownPath: String = ".well-known/rap-toolset"

/** A tool's request for confirmation, answered with this to its `response_url`. */
final case class UserChoiceResponse(
    id: ToolCallId,
    selected: Int,
) derives Schema

/** Body of `POST {base}/close_thread`. */
final case class CloseThread(
    @fieldName("thread_id") threadId: GroupId,
) derives Schema

/** Body of `POST {base}/cancel_tool_call`. */
final case class CancelToolCall(
    @fieldName("thread_id") threadId: GroupId,
    @fieldName("tool_call_id") toolCallId: ToolCallId,
) derives Schema

/** Body of `POST {base}/migrate`, sent only to toolsets with `needsMigration`. */
final case class Migrate(
    @fieldName("session_id") sessionId: SessionId,
    @fieldName("destination_url") destinationUrl: URL,
) derives Schema

/** Body of the runtime's `POST` to a toolset's `endpoint`. */
final case class ToolInvocation(
    operation: ToolName,
    arguments: Json,
    id: ToolCallId,
    @fieldName("call_id") callId: Option[CallId] = None,
    @fieldName("callback_url") callbackUrl: URL,
    @fieldName("group_id") groupId: GroupId,
    @fieldName("thread_ancestors") threadAncestors: Option[List[GroupId]] = None,
    @fieldName("user_id") userId: Option[UserId] = None,
) derives Schema

/** Paths a tool server serves, relative to its base URL. */
object Paths:
  val invoke: String             = "invoke"
  val closeThread: String        = "close_thread"
  val cancelToolCall: String     = "cancel_tool_call"
  val migrate: String            = "migrate"
  val userChoiceResponse: String = "user_choice_response"
