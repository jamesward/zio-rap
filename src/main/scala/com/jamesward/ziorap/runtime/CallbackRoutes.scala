package com.jamesward.ziorap.runtime

import com.jamesward.ziorap.model.CallbackMessage
import zio.*
import zio.http.*
import zio.schema.codec.JsonCodec.schemaBasedBinaryCodec

/** The runtime's callback endpoint: every `callback_url` it hands to tools must reach these routes. */
object CallbackRoutes:

  /**
   * Decodes and validates each callback, answers 400 to an invalid one, and otherwise answers 200 once `receive` has
   * taken it. Pass `CallTracker.accept` and act on the [[Disposition]] in `receive`; process each thread's messages
   * one at a time, as the spec requires.
   */
  def apply[R](pattern: RoutePattern[Unit], receive: CallbackMessage => URIO[R, Unit]): Routes[R, Nothing] =
    Routes(
      pattern -> handler: (request: Request) =>
        request.body
          .to[CallbackMessage]
          .mapError(_.getMessage)
          .flatMap(message => ZIO.fromEither(CallbackMessage.validate(message)))
          .foldZIO(
            reason => ZIO.logWarning(s"rejected a callback: $reason").as(Response.badRequest("not a valid RAP callback")),
            message => receive(message).as(Response.ok),
          )
    )
