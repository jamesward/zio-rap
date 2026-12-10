package com.jamesward.ziorap.model

import zio.*
import zio.http.URL
import zio.json.*
import zio.json.ast.Json
import zio.schema.Schema
import zio.schema.codec.JsonCodec
import zio.test.*

object ProtocolSpec extends ZIOSpecDefault:

  private def encode[A: Schema](a: A): Json =
    JsonCodec.jsonEncoder(Schema[A]).toJsonAST(a).fold(e => throw RuntimeException(e), identity)

  private def decode[A: Schema](json: String): Either[String, A] =
    JsonCodec.jsonDecoder(Schema[A]).decodeJson(json)

  private def parse(json: String): Json =
    json.fromJson[Json].fold(e => throw RuntimeException(e), identity)

  private given CanEqual[Json, Json]                       = CanEqual.derived
  private given CanEqual[CallbackMessage, CallbackMessage] = CanEqual.derived
  private given CanEqual[ToolInvocation, ToolInvocation]   = CanEqual.derived
  private given CanEqual[Toolset, Toolset]                 = CanEqual.derived

  private val callback = URL.decode("https://agent.example.com/callback").toOption.get

  def spec = suite("RAP wire format")(
    test("tool invocation decodes the spec's fields and omits absent optionals when encoded"):
      val json =
        """{"operation":"subscribe_github_events","arguments":{"owner":"acme","repo":"api"},"id":"call_abc123",
          |"call_id":null,"callback_url":"https://agent.example.com/callback","group_id":"thread_xyz",
          |"thread_ancestors":["thread_root"],"user_id":"user_42"}""".stripMargin
      val decoded = decode[ToolInvocation](json)
      val root    = decoded.map(_.copy(threadAncestors = None, userId = None))
      assertTrue(
        decoded.map(_.operation.value) == Right("subscribe_github_events"),
        decoded.map(_.threadAncestors) == Right(Some(List(GroupId("thread_root")))),
        decoded.map(_.callId) == Right(None),
        decoded.map(_.callbackUrl.encode) == Right("https://agent.example.com/callback"),
        root.map(encode(_)) == Right(parse(
          """{"operation":"subscribe_github_events","arguments":{"owner":"acme","repo":"api"},"id":"call_abc123",
            |"callback_url":"https://agent.example.com/callback","group_id":"thread_xyz"}""".stripMargin
        )),
      )
    ,
    test("invocations with a bad operation name or relative callback URL are rejected"):
      val badName = """{"operation":"has space","arguments":{},"id":"a","callback_url":"https://x/c","group_id":"g"}"""
      val badUrl  = """{"operation":"ok","arguments":{},"id":"a","callback_url":"/c","group_id":"g"}"""
      assertTrue(decode[ToolInvocation](badName).isLeft, decode[ToolInvocation](badUrl).isLeft)
    ,
    test("tool_result golden"):
      val result = CallbackMessage.ToolResult(
        groupId = GroupId("thread_xyz"),
        id = ToolCallId("call_abc123"),
        callId = None,
        text = Some("Deployment completed successfully."),
        content = None,
        displayAs = Some(Chunk(DisplayHint.Text("Deployed instance"))),
      )
      assertTrue(
        encode[CallbackMessage](result) == parse(
          """{"type":"tool_result","group_id":"thread_xyz","id":"call_abc123","text":"Deployment completed successfully.",
            |"display_as":[{"type":"text","content":"Deployed instance"}],"subscription":false}""".stripMargin
        ),
        decode[CallbackMessage](
          """{"type":"tool_result","group_id":"thread_xyz","id":"call_abc123","text":"done"}"""
        ) == Right(CallbackMessage.ToolResult(GroupId("thread_xyz"), ToolCallId("call_abc123"), None, Some("done"), None, None)),
      )
    ,
    test("content items, diff hints and images"):
      val json =
        """{"type":"tool_result","group_id":"g","id":"c","content":[{"type":"text","text":"see"},
          |{"type":"image","data":"aGk=","mediaType":"image/png"}],
          |"display_as":[{"type":"diff","content":{"path":"a.txt","patch":"@@"}},{"type":"text","content":"x"}]}""".stripMargin
      assertTrue(
        decode[CallbackMessage](json) == Right(CallbackMessage.ToolResult(
          GroupId("g"),
          ToolCallId("c"),
          None,
          None,
          Some(Chunk(ContentItem.Text("see"), ContentItem.Image("aGk=", "image/png"))),
          Some(Chunk(DisplayHint.Diff(DiffView("a.txt", "@@")), DisplayHint.Text("x"))),
        ))
      )
    ,
    test("subscription_event golden"):
      val event = CallbackMessage.SubscriptionEvent(GroupId("thread_xyz"), ToolCallId("call_abc123"), "{}", `final` = true)
      assertTrue(
        encode[CallbackMessage](event) == parse(
          """{"type":"subscription_event","group_id":"thread_xyz","tool_call_id":"call_abc123","text":"{}",
            |"associative":false,"final":true}""".stripMargin
        ),
        decode[CallbackMessage]("""{"type":"subscription_event","group_id":"g","tool_call_id":"c","text":"t"}""") ==
          Right(CallbackMessage.SubscriptionEvent(GroupId("g"), ToolCallId("c"), "t")),
      )
    ,
    test("oauth, user_choice and view_update golden"):
      val oauth   = """{"type":"oauth","group_id":"g","id":"c","auth_url":"https://github.com/login/oauth/authorize?x=1"}"""
      val choice  =
        """{"type":"user_choice","group_id":"g","id":"c","prompt":"Allow?","choices":["Yes","No"],"default":1,
          |"response_url":"http://localhost:3001/user_choice_response"}""".stripMargin
      val noChoices = """{"type":"user_choice","group_id":"g","id":"c","prompt":"p","choices":[],"default":0,"response_url":"http://h/r"}"""
      val view    = """{"type":"view_update","group_id":"g","view_type":"diff","content":{"patch":"diff"}}"""
      assertTrue(
        decode[CallbackMessage](oauth).map(encode[CallbackMessage](_)) == Right(parse(oauth)),
        decode[CallbackMessage](choice).map(encode[CallbackMessage](_)) == Right(parse(choice)),
        decode[CallbackMessage](view).map(encode[CallbackMessage](_)) == Right(parse(view)),
        decode[CallbackMessage](noChoices).isLeft,
      )
    ,
    test("validate enforces the rules the types can't"):
      val empty: CallbackMessage.ToolResult = CallbackMessage.ToolResult(GroupId("g"), ToolCallId("c"), None, None, None, None)
      val badChoice = CallbackMessage.UserChoice(
        GroupId("g"), ToolCallId("c"), None, "p", NonEmptyChunk("a"), 1, callback,
      )
      val httpOAuth = CallbackMessage.OAuth(GroupId("g"), ToolCallId("c"), None, callback.copy(kind = URL.Location.Absolute(zio.http.Scheme.HTTP, "x", None)))
      assertTrue(
        CallbackMessage.validate(empty).isLeft,
        CallbackMessage.validate(badChoice).isLeft,
        CallbackMessage.validate(httpOAuth).isLeft,
        CallbackMessage.validate(empty.copy(text = Some("ok"))).isRight,
      )
    ,
    test("toolset decodes, defaults needsMigration and rejects an empty tools array"):
      val json =
        """{"name":"github-tools","description":"GitHub tools","endpoint":"https://tool.example.com/invoke",
          |"tools":[{"name":"get_pull_request","description":"Get a PR","inputSchema":{"type":"object",
          |"properties":{"number":{"type":"integer"}},"required":["number"]},"displayScript":"\"PR #\" + args.number"}]}""".stripMargin
      val empty = """{"name":"t","endpoint":"https://tool.example.com/invoke","tools":[]}"""
      val decoded = decode[Toolset](json)
      assertTrue(
        decoded.map(_.needsMigration) == Right(false),
        decoded.map(_.tools.head.name.value) == Right("get_pull_request"),
        decoded.map(t => decode[Toolset](encode(t).toJson)) == Right(decoded),
        decode[Toolset](empty).isLeft,
      )
    ,
    test("close_thread, cancel_tool_call, migrate and user choice response golden"):
      assertTrue(
        encode(CloseThread(GroupId("g"))) == parse("""{"thread_id":"g"}"""),
        encode(CancelToolCall(GroupId("g"), ToolCallId("c"))) == parse("""{"thread_id":"g","tool_call_id":"c"}"""),
        decode[Migrate]("""{"session_id":"abc-123","destination_url":"http://127.0.0.1:9123"}""").map(_.destinationUrl.encode) ==
          Right("http://127.0.0.1:9123"),
        encode(UserChoiceResponse(ToolCallId("c"), 0)) == parse("""{"id":"c","selected":0}"""),
      )
    ,
  )
