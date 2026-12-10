package com.jamesward.ziorap.http

import com.jamesward.ziorap.model.{CloseThread, GroupId}
import zio.*
import zio.http.*
import zio.test.*

object JsonPostSpec extends ZIOSpecDefault:

  private val retryTwice = RetryPolicy(Schedule.recurs(2))

  /** POSTs to a route that always answers `status`, and counts the attempts. */
  private def attempts(status: Status): ZIO[Server & Client, Throwable, (Int, Either[DeliveryError, Unit])] =
    for
      hits   <- Ref.make(0)
      port   <- Server.install(Routes(Method.POST / "target" -> handler(hits.update(_ + 1).as(Response.status(status)))))
      url    <- ZIO.fromEither(URL.decode(s"http://localhost:$port/target"))
      client <- ZIO.service[Client]
      result <- JsonPost(client, url, CloseThread(GroupId("g")), retryTwice).either
      count  <- hits.get
    yield count -> result

  def spec = suite("JsonPost")(
    test("a 5xx is retried, a 4xx is not, and a 200 is delivered"):
      for
        (serverErrors, failed)   <- attempts(Status.ServiceUnavailable)
        (clientErrors, rejected) <- attempts(Status.BadRequest)
        (oks, delivered)         <- attempts(Status.Ok)
      yield assertTrue(
        serverErrors == 3,
        failed.left.exists(_.retryable),
        clientErrors == 1,
        rejected.left.exists(!_.retryable),
        oks == 1,
        delivered.isRight,
      )
  ).provide(Server.defaultWith(_.onAnyOpenPort), Client.default) @@ TestAspect.withLiveClock
