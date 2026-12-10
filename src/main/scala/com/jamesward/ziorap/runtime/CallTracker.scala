package com.jamesward.ziorap.runtime

import com.jamesward.ziorap.model.*
import zio.*
import zio.json.ast.Json

/** A call the runtime dispatched and has no terminal result for yet (or an active subscription). */
final case class PendingCall(groupId: GroupId, id: ToolCallId, tool: ToolName, arguments: Json) derives CanEqual

/** What the runtime should do with a callback message. */
enum Disposition:
  /** The call's terminal result: give it to the model. With `subscription`, the call is now an active subscription. */
  case Result(call: PendingCall, result: CallbackMessage.ToolResult)

  /** An `oauth` or `user_choice`: show it to the user. The call stays pending until its result arrives. */
  case Deferred(call: PendingCall, message: CallbackMessage.OAuth | CallbackMessage.UserChoice)

  /** An event of an active subscription: inject it as a `receive_event__injected` call, inline or in a child thread. */
  case Event(subscription: PendingCall, event: CallbackMessage.SubscriptionEvent)

  /** The latest content of one of a known thread's views. */
  case View(update: CallbackMessage.ViewUpdate)

  /** Nothing to do: the message is a duplicate, late, or for an unknown call or thread. It must not reach the model. */
  case Discard(reason: String)

/** The current subscription isn't one of the thread's own. */
final case class NotSubscribed(groupId: GroupId, toolCallId: ToolCallId)

final case class CallKey(groupId: GroupId, id: ToolCallId) derives CanEqual

/** The tracker's state: known threads, pending calls, active subscriptions and finished calls (for deduplication). */
final case class Calls(
    threads: Set[GroupId],
    pending: Map[CallKey, PendingCall],
    subscriptions: Map[CallKey, PendingCall],
    done: Set[CallKey],
)

/**
 * The runtime's routing of callback messages: matches each to a pending call by `group_id` and id, deduplicates, and
 * tracks subscriptions per thread, as the spec requires of a runtime.
 */
final case class CallTracker(state: Ref[Calls]):

  def register(call: PendingCall): UIO[Unit] =
    state.update(s => s.copy(threads = s.threads + call.groupId, pending = s.pending.updated(CallKey(call.groupId, call.id), call)))

  /** Makes a thread known (for view updates) before it has any calls. */
  def registerThread(groupId: GroupId): UIO[Unit] =
    state.update(s => s.copy(threads = s.threads + groupId))

  def accept(message: CallbackMessage): UIO[Disposition] =
    state.modify: s =>
      message match
        case result: CallbackMessage.ToolResult =>
          val key = CallKey(result.groupId, result.id)
          s.pending.get(key) match
            case Some(call) =>
              val subscriptions = if result.subscription then s.subscriptions.updated(key, call) else s.subscriptions
              Disposition.Result(call, result) -> s.copy(pending = s.pending - key, subscriptions = subscriptions, done = s.done + key)
            case None => discard(s, key, "tool_result") -> s

        case deferred: (CallbackMessage.OAuth | CallbackMessage.UserChoice) =>
          val key = deferred match
            case o: CallbackMessage.OAuth      => CallKey(o.groupId, o.id)
            case c: CallbackMessage.UserChoice => CallKey(c.groupId, c.id)
          s.pending.get(key) match
            case Some(call) => Disposition.Deferred(call, deferred) -> s
            case None       => discard(s, key, "deferred message") -> s

        case event: CallbackMessage.SubscriptionEvent =>
          val key = CallKey(event.groupId, event.toolCallId)
          s.subscriptions.get(key) match
            case Some(subscription) =>
              val subscriptions = if event.`final` then s.subscriptions - key else s.subscriptions
              Disposition.Event(subscription, event) -> s.copy(subscriptions = subscriptions)
            case None => Disposition.Discard(s"no active subscription ${event.toolCallId.value} in ${event.groupId.value}") -> s

        case view: CallbackMessage.ViewUpdate =>
          if s.threads.contains(view.groupId) then Disposition.View(view) -> s
          else Disposition.Discard(s"view update for unknown thread ${view.groupId.value}") -> s

  /** Stops waiting for a call, which is returned if it was pending; its later messages are discarded. */
  def cancel(groupId: GroupId, id: ToolCallId): UIO[Option[PendingCall]] =
    state.modify: s =>
      val key = CallKey(groupId, id)
      s.pending.get(key) -> s.copy(pending = s.pending - key, done = s.done + key)

  /** The `cancel_subscription` tool's check: only a thread's own active subscriptions can be cancelled. */
  def cancelSubscription(groupId: GroupId, id: ToolCallId): IO[NotSubscribed, PendingCall] =
    state
      .modify: s =>
        val key = CallKey(groupId, id)
        s.subscriptions.get(key) -> s.copy(subscriptions = s.subscriptions - key)
      .someOrFail(NotSubscribed(groupId, id))

  def subscriptions(groupId: GroupId): UIO[Chunk[PendingCall]] =
    state.get.map(s => Chunk.fromIterable(s.subscriptions.collect { case (key, call) if key.groupId == groupId => call }))

  def pending(groupId: GroupId): UIO[Chunk[PendingCall]] =
    state.get.map(s => Chunk.fromIterable(s.pending.collect { case (key, call) if key.groupId == groupId => call }))

  /** Forgets everything about a closed thread; its later messages are discarded as unknown. */
  def closeThread(groupId: GroupId): UIO[Unit] =
    state.update: s =>
      Calls(
        threads = s.threads - groupId,
        pending = s.pending.filterNot(_._1.groupId == groupId),
        subscriptions = s.subscriptions.filterNot(_._1.groupId == groupId),
        done = s.done.filterNot(_.groupId == groupId),
      )

  private def discard(s: Calls, key: CallKey, what: String): Disposition =
    if s.done.contains(key) then Disposition.Discard(s"duplicate or late $what for ${key.id.value} in ${key.groupId.value}")
    else Disposition.Discard(s"$what for unknown call ${key.id.value} in ${key.groupId.value}")

object CallTracker:
  def make: UIO[CallTracker] = Ref.make(Calls(Set.empty, Map.empty, Map.empty, Set.empty)).map(CallTracker(_))

  val layer: ULayer[CallTracker] = ZLayer.fromZIO(make)
