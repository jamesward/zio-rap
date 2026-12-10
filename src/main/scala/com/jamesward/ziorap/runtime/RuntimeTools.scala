package com.jamesward.ziorap.runtime

import com.jamesward.ziorap.model.*
import com.jamesward.ziorap.server.RapTool
import zio.json.ast.Json
import zio.schema.annotation.fieldName
import zio.schema.codec.json.schemaJson
import zio.schema.{Schema, derived}

/** Arguments of the synthetic `receive_event__injected` call a runtime puts in a thread for a subscription event. */
final case class InjectedEvent(
    @fieldName("original_tool_name") originalToolName: ToolName,
    @fieldName("original_tool_call_id") originalToolCallId: ToolCallId,
    @fieldName("original_args") originalArgs: Json,
) derives Schema

/** Arguments of the runtime's built-in `cancel_subscription` tool. */
final case class CancelSubscription(
    @fieldName("tool_call_id") toolCallId: ToolCallId,
) derives Schema

/** Tools the runtime itself provides; no toolset may use their names. */
object RuntimeTools:
  val receiveEvent: ToolName       = ToolName.unsafe("receive_event__injected")
  val cancelSubscription: ToolName = ToolName.unsafe("cancel_subscription")
  val reserved: Set[ToolName]      = Set(receiveEvent, cancelSubscription)

  /** Offer this to the model so it can end the subscriptions of its own thread. */
  val cancelSubscriptionDefinition: ToolDefinition =
    ToolDefinition(
      cancelSubscription,
      "Cancel an active subscription of this conversation, given the id of the tool call that started it.",
      RapTool.inputSchemaOf(Schema[CancelSubscription]),
    )

  def injectedEvent(subscription: PendingCall): InjectedEvent =
    InjectedEvent(subscription.tool, subscription.id, subscription.arguments)
