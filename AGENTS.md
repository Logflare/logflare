# Logflare

Logflare is a real-time log aggregation platform built with Elixir/Phoenix. Setup and local-environment details live in `DEVELOPMENT.md`.

## Where Things Live

- **Backend adaptors**: `lib/logflare/backends/adaptor/` (note: "adaptor" spelling). Each implements the `Logflare.Backends.Adaptor` behaviour; review it for required and optional callbacks.
- **Log ingestion**: `lib/logflare/logs/` is a namespace, not a context module (`Logflare.Logs.Processor`, `Logflare.Logs.Otel*`, source parsers, validators).
- **SQL**: `lib/logflare/sql.ex`, `lib/logflare/sql/`. Parsing is the `native/sqlparser_ex` NIF (the [`sqlparser`](https://crates.io/crates/sqlparser) crate) behind `lib/logflare/sql/parser.ex`.
- **LQL**: `lib/logflare/lql.ex`, `lib/logflare/lql/`
- **Rust NIFs**: `native/sqlparser_ex`, `native/mapper_ex`, `native/arrowipc_ex`
- **Custom Ecto types**: `lib/logflare/ecto/` - review existing types before creating new ones
- **Custom credo checks**: `lints/credo/`
- **Test support**: `test/support/factory.ex` (ExMachina factories), `test/test_helper.exs` (Mimic setup)
- **Public docs**: `docs/docs.logflare.com/docs`

## Development Commands

```bash
make start                      # Dev server on port 4000
mix ecto.reset                  # Drop and recreate the dev database
MIX_ENV=test mix ecto.reset     # Same for the test database

mix test path/to/test.exs       # Creates and migrates the test DB first
mix test.only path/to/test.exs  # Skips DB create/migrate; use when the test DB is current
mix lint.all                    # credo --strict plus migration checks
MIX_ENV=test mix ci             # Every gate CI enforces
```

`mix ci` must run under `MIX_ENV=test`: the structure baseline is scoped to the test env, so a plain `mix ci` aborts on a scope mismatch. Check the exit code rather than grepping output.

## Static Analysis and CI Gates

Before reading files one by one, use these tools. They answer structural questions faster than grep. All support `--format json`.

- `mix reach.map` - project map: modules, coupling, `--hotspots`, `--boundaries`, `--effects`, `--depth`
- `mix reach.inspect <Mod.fun/arity | file:line> --impact --deps` - blast radius before editing a function
- `mix reach.trace --from params --to write!` - data flow for security and refactor reasoning
- `mix reach.otp` - GenServer state machines, missing message handlers, supervision trees
- `mix ex_dna` lists duplicated code; `mix ex_dna.explain <n>` suggests the extraction

The `ci` alias in `mix.exs` lists the gates. Do not disable a gate to go green - fix the code. CI also runs `mix test.typings` (dialyzer) as a separate job.

- **`lint.all`**: credo with the **ex_slop** plugin, which flags LLM patterns such as narrator comments and anti-idiomatic `Enum`. Checks with pre-existing findings sit in `ex_slop_backlog` in `config/.credo.exs`. Fixing a backlog check's findings and removing it from the list is welcome. Never add a check to the list to go green.
- **`test.slop`**: `ex_dna --max-clones N`, with `N` set in `mix.exs`. The number only goes down. If you remove clones, lower it. Never raise it.
- **`test.structure`**: `reach.check --smells` against `.reach.baseline.json`, so only new smells fail. To accept a new smell, run `mix reach.check --smells --write-baseline .reach.baseline.json`, then `jq . .reach.baseline.json > tmp && mv tmp .reach.baseline.json` so the checked-in file stays pretty-printed.
- **`test.deps`**: `hex.audit` and `deps.audit`. Advisory in CI, not a gate.

Credo config lives in **`config/.credo.exs`**, not the repo root. `mix credo gen.config` writes a root `.credo.exs` that credo ignores.

## Workflow

- **Never** run the full `mix test` suite (~15 minutes) unless explicitly asked
- **Never** run code coverage reports - ask the user to run these instead
- **Always** run the entire test file before considering work complete, so setup and teardown are exercised
- **Always** run `mix format` and `mix lint.all` after Elixir changes
- **Always** check dependency versions in `mix.exs`, `mix.lock`, and `native/*/Cargo.toml` before making assumptions
- **Always** ask before making refactoring changes beyond the immediate task
- Bug fixes need a regression test that fails on the old code, plus a test pinning adjacent behaviour that must keep working
- Commit messages use conventional prefixes: `fix:`, `feat:`, `chore:`, `refactor:`, optionally scoped (`fix(otel): ...`)
- Update `docs/docs.logflare.com/docs` when a change alters user-visible behaviour, configuration, or API

## Security Issues

This repository is public, so anything pushed or posted to it discloses the issue before a fix is deployed.

- **Always** stop and ask what to do when you find a security issue, including one noticed while working on something else
- **Never** commit, push, or open or edit a PR, issue, or comment that fixes or describes it until the user has said how to handle it

## Code Style

Credo does not enforce module layout, alias grouping and order, or specs (`StrictModuleLayout`, `MultiAlias`, `AliasOrder`, and `Specs` are disabled), so follow these by hand.

**Module layout**, in this order with blank lines between groups: `@moduledoc`, `@behaviour`, `use`, `import`, `require`, `alias`, module attributes, `defstruct`, `@type`, `@callback`/`@macrocallback`/`@optional_callbacks`, `defmacro`/`defguard`, `def`.

**Docs and comments**:
- Make code explain itself first: clear names and typespecs on new functions.
- Give public API functions (not `@impl` callbacks) a `@doc` covering what a caller can't see from the name and spec: return shapes, error cases, side effects. Don't restate the signature.
- Inline comments are welcome where they explain *why*: a non-obvious invariant, an ordering constraint, a workaround, or the reason a simpler approach fails. Write them for whoever reads the code next, not about the change that produced them.
- Don't narrate *what* the code does: no comments that restate the next line or number steps. ex_slop's `NarratorComment` fails `mix lint.all` on short comments opening with "Here we", "Now we", "Let's" and similar.
- No `@moduledoc` (or `@moduledoc false`) in test files.

**General**:
- One `alias` per line, alphabetically sorted, never `alias Foo.{Bar, Baz}`. Aliases go at the top of the module, never inside `describe`, `setup`, or `test` blocks.
- Prefer multiple function heads with pattern matching over `if`/`else` on an argument's value
- Capture the result of `if`/`case`/`cond` (`socket = if ..., do: ..., else: socket`); assignments inside the block are lost
- Name keyword-list arguments `opts`; qualify derived ones (`insert_opts`) instead of shadowing
- Predicate functions end with `?` (e.g., `valid?/1`); reserve the `is_` prefix for guards
- Prefer `Logflare.Utils.Guards` (`is_non_empty_binary`, `is_pos_integer`, `is_atom_value`, `is_event_type`, ...) over hand-written guard expressions
- One module per file
- Avoid `String.to_atom/1` on user input
- Name OTP primitives: `{DynamicSupervisor, name: Logflare.MySup}`

## Project-Specific Patterns

### Web Layer

Use the `LogflareWeb` macros (`use LogflareWeb, :controller`, `:live_view`, `:live_component`, `:html`, ...). They bundle the standard imports and aliases - don't import Phoenix modules by hand.

### Testing

- Mock with `Mimic`. A module must be listed with `Mimic.copy/1` in `test/test_helper.exs` before it can be stubbed.
- ClickHouse adaptor tests need a local ClickHouse on port 8123 (`docker compose up clickhouse`). Without it they hang silently instead of failing.

### Ecto and Migrations

- Embedded schemas use `typed_ecto_schema` (`typed_embedded_schema do ... end`).
- Migrations are replicated to pglogical subscribers. Raw `execute/1` DDL and `Oban.Migration` calls must be wrapped in `Migrator.with_replicated_execute/1`; the custom checks in `lints/credo/` enforce this via `mix lint.all`.
- Every migration needs a working `down`. CI migrates, rolls back, and runs tests (`.github/workflows/elixir-migration-check.yml`).

### Architecture

**Single-tenant mode**: Check `Logflare.SingleTenant.single_tenant?()` - behaviour differs between multi-tenant (SaaS) and single-tenant deployments.

**Log processing**: Broadway pipelines handle ingestion, and `Logflare.Backends.DynamicPipeline` scales the number of pipelines on queue depth. `Logflare.LogEvent.TypeDetection` (`lib/logflare/logs/log_event/type_detection.ex`) classifies events as `:log`, `:metric`, or `:trace`, which drives routing and table selection in adaptors. OpenTelemetry protobuf payloads become `LogEvent` structs via the `Logflare.Logs.Otel*` modules.

**ClickHouse pipeline**: Consolidated ingest (`consolidated_ingest?/0`): every source on a backend shares one `DynamicPipeline`, pinned to a single Broadway pipeline (`min_pipelines` and `max_pipelines` are 1). Messages are batched by `{event_type, day_bucket}` via `put_batch_key`, routing to the type-specific OTEL tables (`otel_logs_*`, `otel_metrics_*`, `otel_traces_*`). See `lib/logflare/backends/adaptor/clickhouse_adaptor/`.

**Mapper** (ClickHouse only): Config-driven transformation through the `native/mapper_ex` NIF, with the Elixir interface in `lib/logflare/mapper/native.ex`.
- The per-event mapping path runs on every ingested event and must never return an error. Clamp or default bad values per event, and surface errors only from `compile_mapping`.
- Editing `for_log/0`, `for_metric/0`, or `for_trace/0` in `lib/logflare/mapper/otel_defaults.ex` requires bumping that type's `@*_config_id`. Never bump the IDs of unchanged types.
