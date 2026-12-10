package com.jamesward.ziorap.runtime

import com.jamesward.ziorap.model.*
import zio.*
import zio.http.{RoutePattern, Routes}
import zio.stream.ZStream

/** Everything that wakes a thread: callbacks from tools and messages from its user arrive through one channel. */
enum Inbound:
  case Callback(message: CallbackMessage)
  case User(thread: GroupId, text: String)

  def groupId: GroupId = this match
    case Callback(message) => message.groupId
    case User(thread, _)   => thread

/** What a thread's processor receives, in arrival order. */
enum ThreadInput:
  /** A callback, already routed by the [[CallTracker]]. Views are already stored and broadcast by the [[ViewStore]]. */
  case Tool(disposition: Disposition)
  case User(text: String)

/**
 * The runtime's input channel. Each thread's inputs form a stream processed one at a time and in order, as the spec
 * requires; different threads run concurrently. A thread's stream starts with its first input and ends when the
 * thread is closed.
 */
final case class RuntimeInbox(
    tracker: CallTracker,
    views: ViewStore,
    threads: Ref.Synchronized[Map[GroupId, Queue[RuntimeInbox.Slot]]],
    process: (GroupId, ThreadInput) => UIO[Unit],
    scope: Scope,
):

  def offer(inbound: Inbound): UIO[Unit] =
    threads
      .modifyZIO: queues =>
        queues.get(inbound.groupId) match
          case Some(queue) => ZIO.succeed(queue -> queues)
          case None        => start(inbound.groupId).map(queue => queue -> queues.updated(inbound.groupId, queue))
      .flatMap(_.offer(RuntimeInbox.Slot.Input(inbound)))
      .unit

  def callback(message: CallbackMessage): UIO[Unit] = offer(Inbound.Callback(message))

  def userMessage(groupId: GroupId, text: String): UIO[Unit] = offer(Inbound.User(groupId, text))

  /** The callback endpoint, feeding this inbox. */
  def callbackRoutes(pattern: RoutePattern[Unit]): Routes[Any, Nothing] = CallbackRoutes(pattern, callback)

  /**
   * Ends the thread's stream once its queued inputs are processed, and forgets its calls, subscriptions and views.
   * Inputs that arrive later start a new stream and find the thread unknown.
   */
  def closeThread(groupId: GroupId): UIO[Unit] =
    threads
      .modify(queues => queues.get(groupId) -> (queues - groupId))
      .flatMap(queue => ZIO.foreachDiscard(queue)(_.offer(RuntimeInbox.Slot.End)))

  private def start(groupId: GroupId): UIO[Queue[RuntimeInbox.Slot]] =
    for
      queue <- Queue.unbounded[RuntimeInbox.Slot]
      _     <- ZStream
                 .fromQueue(queue)
                 .collectWhile { case RuntimeInbox.Slot.Input(inbound) => inbound }
                 .mapZIO(input)
                 .mapZIO(in => process(groupId, in).catchAllCause(c => ZIO.logErrorCause(s"thread ${groupId.value} failed to process an input", c)))
                 .runDrain
                 .zipRight(tracker.closeThread(groupId) *> views.closeThread(groupId))
                 .ensuring(queue.shutdown)
                 .forkIn(scope)
    yield queue

  private def input(inbound: Inbound): UIO[ThreadInput] = inbound match
    case Inbound.User(_, text) => ZIO.succeed(ThreadInput.User(text))
    case Inbound.Callback(message) =>
      tracker.accept(message).tap:
        case Disposition.View(update) => views.publish(update)
        case _                        => ZIO.unit
      .map(ThreadInput.Tool(_))

object RuntimeInbox:

  /** A thread's queue ends with `End`, so the inputs queued before a close are still processed. */
  enum Slot:
    case Input(inbound: Inbound)
    case End

  /** An inbox whose threads run until they are closed or the scope closes. */
  def make[R](tracker: CallTracker, views: ViewStore)(process: (GroupId, ThreadInput) => URIO[R, Unit]): ZIO[R & Scope, Nothing, RuntimeInbox] =
    for
      env     <- ZIO.environment[R]
      scope   <- ZIO.scope
      threads <- Ref.Synchronized.make(Map.empty[GroupId, Queue[Slot]])
    yield RuntimeInbox(tracker, views, threads, (g, in) => process(g, in).provideEnvironment(env), scope)
