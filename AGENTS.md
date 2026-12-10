# zio-rap

A Scala 3 / ZIO library for the [Reactive Agent Protocol (RAP)](https://infinity.hydro.run/docs/rap/what-is-rap/):
the protocol models, a tool server (`com.jamesward.ziorap.server`) and the runtime side
(`com.jamesward.ziorap.runtime`), on zio-http and zio-schema. Published to Maven Central as `com.jamesward:zio-rap_3`.

## Skills

Follow the `zen-of-projects` Skill.

- For Scala 3 and ZIO code (writing or reviewing it), follow `zen-of-scala`.
- For design, domain modeling, effects and testing strategy, follow `zen-of-james`.

Get them with `./sbta extractSkillsJars` (into `.kiro/skills/`) and read the relevant ones before working.

## MCP

The MCP server is `sbta` (`./sbta --mcp`), configured in `.mcp.json` (Claude Code, approved in
`.claude/settings.json`) and `.kiro/settings/mcp.json` (Kiro). In Claude Code its tools may be deferred: load them
with ToolSearch.

## Build, Test & Dev Workflow

- Use the MCP server `sbta` (this build's `./sbta --mcp`) for all sbt work: build, test and run
  with `compile`, `test` (`tests` for specific classes, `full` for all), `run` (`run-background`
  for a server: `jobs` and `stop-job` follow it), `clean` and
  `publish-local`; inspect the build with `projects`, `test-names`, `main-classes`, `dependencies` and
  `show`. Use `sbt-task` for any other command (e.g. `reload`) and `list-tasks` to find tasks. Don't run
  `sbt` or `./sbta` in a shell while the MCP tools are available; if the server is unavailable, say so and
  fall back to `./sbta <command>`.
- After editing Scala 3 sources, check them with `check` (pass the edited files: a fast type check
  without compiling; `"scope":"module"` after changing an API), then run `compile` and `test` before
  declaring the work done.
- For Scala symbols use `glob-search` (find or list, `kinds` to narrow), `inspect` (members and
  signatures), `symbol-location` (source location), `get-symbol-source` (a definition's source) and
  `get-usages` (references, before a rename or signature change) rather than text search or
  guessing APIs. JavaDoc/ScalaDoc
  lookups are the proxied javadocs.dev tools of the same server.
- Full validation: `./sbta extractSkillsJars` then `./sbta "Test / compile; testFull"`.
- Dev server: `AppTest` (in `src/test/scala`) serves the example tools as a RAP tool server on `PORT` (default
  3001): `./sbta Test/run`, or `run-background` with `configuration: "test"` and `ready` matching
  `RAP tool server listening`.
- No tests need Docker, a paid service or the network beyond localhost.

## Maintenance

`.factory/MAINTENANCE.md` is the maintenance routine; a scheduled routine runs it.

## Exceptions

None.
