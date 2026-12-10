package com.jamesward.ziorap.runtime

import com.jamesward.ziorap.model.*
import zio.*
import zio.json.ast.Json
import zio.stream.ZStream

/**
 * The latest content of every view, per thread and `view_type`, broadcast to connected clients as the spec requires:
 * a client's stream starts with a replay of the thread's active views, then follows every update.
 */
final case class ViewStore(
    latest: Ref.Synchronized[Map[GroupId, Map[String, CallbackMessage.ViewUpdate]]],
    updates: Hub[CallbackMessage.ViewUpdate],
):

  /** Stores an update (empty content clears the view) and broadcasts it. */
  def publish(update: CallbackMessage.ViewUpdate): UIO[Unit] =
    latest.updateZIO: views =>
      val thread  = views.getOrElse(update.groupId, Map.empty)
      val updated = if ViewStore.isEmpty(update.content) then thread - update.viewType else thread.updated(update.viewType, update)
      updates.publish(update).as(views.updated(update.groupId, updated))

  /** The thread's active views. */
  def views(groupId: GroupId): UIO[Map[String, Json]] =
    latest.get.map(_.getOrElse(groupId, Map.empty).view.mapValues(_.content).toMap)

  /**
   * A client's view of a thread: the active views, then each later update. The subscription and the snapshot are
   * taken together, so no update falls between them.
   */
  def stream(groupId: GroupId): ZStream[Any, Nothing, CallbackMessage.ViewUpdate] =
    ZStream.unwrapScoped:
      latest.modifyZIO: views =>
        updates.subscribe.map: live =>
          val replay = views.getOrElse(groupId, Map.empty).values
          (ZStream.fromIterable(replay) ++ ZStream.fromQueue(live).filter(_.groupId == groupId)) -> views

  def closeThread(groupId: GroupId): UIO[Unit] =
    latest.update(_ - groupId)

object ViewStore:

  /** Updates kept for a slow client before the oldest are dropped; a view's latest content stays in the store. */
  val defaultCapacity: Int = 1024

  def make(capacity: Int = defaultCapacity): UIO[ViewStore] =
    for
      latest  <- Ref.Synchronized.make(Map.empty[GroupId, Map[String, CallbackMessage.ViewUpdate]])
      updates <- Hub.sliding[CallbackMessage.ViewUpdate](capacity)
    yield ViewStore(latest, updates)

  private def isEmpty(content: Json): Boolean = content match
    case _: Json.Null.type => true
    case Json.Obj(fields)  => fields.isEmpty
    case Json.Str(value)   => value.isEmpty
    case Json.Arr(values)  => values.isEmpty
    case _: Json.Bool      => false
    case _: Json.Num       => false
