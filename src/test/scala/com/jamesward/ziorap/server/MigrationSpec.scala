package com.jamesward.ziorap.server

import com.jamesward.ziorap.ExampleTools
import com.jamesward.ziorap.model.*
import zio.*
import zio.http.*
import zio.schema.codec.JsonCodec.schemaBasedBinaryCodec
import zio.test.*

object MigrationSpec extends ZIOSpecDefault:

  private val base = URL.decode("http://tools.local:9000").toOption.get

  private def server(migration: Option[Migrate => IO[String, Unit]]) =
    RapServer.make[Any](RapServerConfig(ToolsetName.unsafe("m"), None, base), NonEmptyChunk(ExampleTools.echo), migration)

  private def migrate(routes: Routes[Any, Nothing], sessionId: String) =
    routes.runZIO(Request.post(base / "migrate", Body.from(Migrate(SessionId(sessionId), base))))

  def spec = suite("migration")(
    test("the toolset says needsMigration only when the server can migrate, and /migrate reports the outcome"):
      for
        plain     <- server(None)
        migrating <- server(Some(m => ZIO.fail("destination unreachable").unless(m.sessionId.value == "ok").unit))
        missing   <- migrate(plain.routes, "ok")
        ok        <- migrate(migrating.routes, "ok")
        failed    <- migrate(migrating.routes, "broken")
        body      <- failed.body.asString
      yield assertTrue(
        !plain.toolset.needsMigration,
        migrating.toolset.needsMigration,
        missing.status.code == 404,
        ok.status.code == 200,
        failed.status.code == 500,
        body == "destination unreachable",
      )
    ,
    test("tools with the same name are refused"):
      for result <- RapServer
                      .make(RapServerConfig(ToolsetName.unsafe("d"), None, base), NonEmptyChunk(ExampleTools.echo, ExampleTools.echo))
                      .either
      yield assertTrue(result.left.map(_.names.map(_.value)) == Left(Set("echo")))
    ,
  ).provide(Client.default, Scope.default)
