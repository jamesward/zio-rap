import com.jamesward.ziorap.ExampleTools
import com.jamesward.ziorap.model.ToolsetName
import com.jamesward.ziorap.server.{RapServer, RapServerConfig}
import zio.*
import zio.http.*

/** Dev server: the example tools as a RAP tool server on `PORT` (default 3001). */
object AppTest extends ZIOAppDefault:

  override val bootstrap: ZLayer[ZIOAppArgs, Any, Any] = Runtime.enableLoomBasedBlockingExecutor

  private def serve(config: RapServerConfig): ZIO[Server & Client & Scope, Any, Nothing] =
    for
      server <- RapServer.make(config, ExampleTools.all)
      _      <- Server.install(server.routes)
      _      <- ZIO.logInfo(s"RAP tool server listening on ${config.baseUrl}")
      never  <- ZIO.never
    yield never

  def run =
    for
      port    <- System.envOrElse("PORT", "3001").flatMap(p => ZIO.attempt(p.toInt))
      baseUrl <- ZIO.fromEither(URL.decode(s"http://localhost:$port"))
      config   = RapServerConfig(ToolsetName.unsafe("examples"), Some("zio-rap example tools"), baseUrl)
      _       <- ZIO.scoped(serve(config)).provide(Server.defaultWithPort(port), Client.default)
    yield ()
