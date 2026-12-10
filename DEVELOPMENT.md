# Development

## Frontend assets

Run these commands in order to set up and build development assets (or run `mix setup`, which includes them):

```bash
mix deps.get
mix assets.setup
mix assets.build
```

`mix assets.setup` installs npm packages and the pinned esbuild and Tailwind CSS 3 CLIs. In `dev` and `docker`, Phoenix runs separate esbuild and Tailwind watchers. For releases, run `MIX_ENV=prod mix assets.deploy` before `mix release` to minify and digest assets once; do not run `mix phx.digest` again.

Tailwind builds plain CSS from `assets/css/app.css` to `/js/app.css` with CSS imports, Autoprefixer, and `tw-` utility precedence. esbuild bundles JavaScript and automatic JSX from `assets/js/` to `/js/app.js` and `/js/source.js`. Edit static source files directly in `priv/static/`; Git and Docker ignore `priv/static/js/`, digested and compressed files, and `cache_manifest.json`.

Keep the import order in `assets/css/app.css`: Monaco styles, `bootstrap.css`, application styles, `tailwind.css`, then the date range picker. `assets/css/bootstrap.css` is a checked-in Bootstrap 4.6.2 snapshot from the previous Sass 1.84.0 build, including extended modal and table selectors. It preserves declaration order and numeric/colour values that differ from Bootstrap's distributed CSS, where appending numeric overrides can break responsive grid precedence. Review this snapshot when upgrading Bootstrap; npm still supplies its JavaScript.

## Dev Env Setup

Pre-requisites:

- asdf (or mise)
- docker

### Setup for Supabase Team

```bash
# install deps
make setup

# decrypt secrets
make decrypt.dev

# start dev server
make start
```

To test the ingestion:

```bash
# Set for testing logging ingestion
sed -i 's/LOGFLARE_LOGGER_BACKEND_API_KEY=.*/LOGFLARE_LOGGER_BACKEND_API_KEY=my-cool-api-key-123/' .dev.env
# Set for testing OTEL ingestion
sed -i 's/LOGFLARE_OTEL_SOURCE_UUID=.*/LOGFLARE_OTEL_SOURCE_UUID=my-otel-source-uuid/' .dev.env
sed -i 's/LOGFLARE_OTEL_ACCESS_TOKEN=.*/LOGFLARE_OTEL_ACCESS_TOKEN=my-cool-api-key-123/' .dev.env

# restart server with iex
make start

# with iex
iex> LogflareLogger.info("testing")
```

To run multi-node cluster:

```bash
# in separate terminals
make start.orange
make start.pink
```

### Setup for External Contributors

```bash
# start local databases
docker-compose up -d db clickhouse telegraf

# install dependencies
make setup

# start in single tenant postgres backend (logflare_dev). See [Developing for Single Tenant](#developing-for-single-tenant) for other backends.
make start.st.pg

# run tests
mix test
mix test.watch
make test.failed
mix test --repeat-until-failure 1000 test/...

# run checks
mix test.coverage
mix test.compile
mix format
mix lint
```

To configure the BigQuery backend, please follow the [BigQuery setup documentation](https://docs.logflare.app/self-hosting/#bigquery-setup).

### Developing for Single Tenant

Use a backend-specific single tenant target. Each target loads its corresponding
`.single_tenant_*.env` file and enables `LOGFLARE_SINGLE_TENANT`.

```bash
make start.st.pg
make start.st.bq
make start.st.ch
```

#### ClickHouse

Start the application PostgreSQL database and ClickHouse service, then start Logflare:

```bash
docker compose up -d db clickhouse telegraf
make start.st.ch
```

`make start.st.ch` loads `.single_tenant_ch.env`. The main settings are:

- `CLICKHOUSE_BACKEND_URL` - the ClickHouse HTTP connection URL, including the database name
- `CLICKHOUSE_BACKEND_POOL_SIZE` - optional default query read pool size (defaults to 50; does not change ingestion pools)
- `LOGFLARE_CLICKHOUSE_TABLE_SUFFIX` - suffix for the single-tenant `otel_logs`, `otel_metrics`, and `otel_traces` tables (defaults to `default`; use 1 to 186 ASCII letters, digits, or underscores)
- `LOGFLARE_PUBLIC_ACCESS_TOKEN` and `LOGFLARE_PRIVATE_ACCESS_TOKEN` - local API tokens

PostgreSQL is still required for Logflare application data. ClickHouse becomes the default
log backend and uses one shared ingestion pipeline configured from `CLICKHOUSE_BACKEND_URL`; the
default ClickHouse backend is not stored as a database record.

The local URL is typically:

```text
http://logflare:logflare@localhost:8123/logflare_test
```

In single-tenant mode, Logflare raises at startup if more than one of `GOOGLE_SERVICE_ACCOUNT`,
`POSTGRES_BACKEND_URL`, or `CLICKHOUSE_BACKEND_URL` is set to a non-blank value.
Unset `GOOGLE_SERVICE_ACCOUNT` and `POSTGRES_BACKEND_URL` when using `make start.st.ch`.

To develop with Supabase mode:

```bash
make start.sb.bq
make start.sb.pg
```

### Running with Docker Compose

Use any of the variations, which will start logflare in single-tenant mode:

```bash
# to build locally with bq backend
docker compose up db logflare telegraf

# to build locally with pg backend
docker compose -f docker-compose.yml -f docker-compose.pg.yml up db logflare telegraf

# to run latest image locally with bq backend
docker compose -f docker-compose.yml -f docker-compose.latest.yml up db logflare telegraf

# to run latest image locally with pg backend
docker compose -f docker-compose.yml -f docker-compose.latest.yml -f docker-compose.pg.yml up db logflare telegraf
```

### Developing Logflare alongside Supabase CLI

In order to test all changes locally, perform the following steps:

1. Build logflare docker image locally: `docker-compose build`
   - the compose file tags the image locally.
2. CLI repo: run the CLI locally `go run . start`
   - prefix all CLI commands with `go run .`
   - run `go run . init` to create a local Supabase project
3. Update the test Supabase project's config under `supabase/config.toml`
   - Logflare uses the `analytics` namespace.

### Testing Logflare E2E integration with Supabase

These tests live in `test/e2e/supabase` and use Playwright against a local Supabase docker-compose setup.

Run locally:

```bash
cd test/e2e/supabase

# Boot Supabase services
bash ./setup-supabase-services.sh

# Install JS dependencies
npm ci

# Install Playwright browsers and OS deps
npx playwright install --with-deps

# Run all Playwright tests
npm run playwright:test

# Optional: run with Playwright UI
npm run playwright:test:ui
```

For debugging or troubleshooting you can easily interact with the containers with `bin/compose` with any valid
docker-compose commands. You need to be in the same directory.

```bash
cd test/e2e/supabase

# See Logflare container logs
bin/compose logs analytics -f

# Stop all service containers
bin/compose stop

# Remove all containers and associated volumes
bin/compose down -v
```

## Command Reference

```bash
make setup
make start
make start.{orange|pink}
make start.st.{bq|ch|pg}
make start.sb.{bq|ch|pg}
make decrypt.dev
make encrypt.dev
make reset
make grpc.protoc
make grpc.protoc.bq
make tag-versioned
make ssl.telegraf
```

## Release Management

Use the standalone Elixir script `scripts/bump_release.exs` to prepare a release.
It uses only the standard library and does not compile or start Logflare, fetch
dependencies, or require database services.

```bash
# Preview, then update VERSION and helm/Chart.yaml appVersion.
# The chart version receives a patch bump by default.
elixir scripts/bump_release.exs 1.54.0 --dry-run
elixir scripts/bump_release.exs 1.54.0

# Override the chart version when a minor or major chart release is needed.
elixir scripts/bump_release.exs 1.54.0 --chart-version 0.7.0

# Release chart changes without changing the application version.
elixir scripts/bump_release.exs --chart-only
elixir scripts/bump_release.exs --chart-only --chart-version 0.7.0 --dry-run

# Validate the current versions without writing files (also run in Helm CI).
elixir scripts/bump_release.exs --check
```

The bump examples are alternatives, not a sequence. Versions must be stable
`X.Y.Z` with no leading zeros; prerelease and build suffixes are not supported.
Application and chart bumps must increase their respective versions. Existing
`VERSION` / `appVersion` drift or malformed version fields fail before any
writes; resolve the mismatch before bumping. The script works from any working
directory when invoked by its path and preserves chart comments and unrelated
fields. It does not modify `helm/values.yaml`: the default image tag already
uses `appVersion`. Review the diff and commit the changes through the usual PR
workflow; the script does not commit, tag, push, or publish a release.

Run the dependency-free CLI tests with:

```bash
elixir scripts/bump_release_test.exs
```

The `master` branch reflects what is on production on <https://logflare.app>

The `staging` branch reflects what is on the staging environment.

Version bumping policy is as follows:

- **Patch**: For any changes that do not affect external API. UI changes,
  refactoring, docs, etc. Is the default.
- **Minor**: Non-breaking external API changes, changes in config, major changes
  to core features.
- **Major**: External API breaking changes, major code changes.

### Hotfix Patch Releases

A hotfix ships a patch on top of an existing release without pulling in
unreleased work from `main`. The examples below patch `v1.56.0` to `v1.56.1`.

1. **Branch from the release tag.**

   ```bash
   git fetch --tags origin
   git switch -c hotfix/1-56-1 v1.56.0
   ```

2. **Cherry-pick the fixes.** Every fix must already be merged to `main` as a
   squashed commit. Cherry-pick each one, oldest first. Do not author new
   changes on the hotfix branch; if a fix does not apply cleanly, resolve the
   conflict minimally or land a backport-friendly fix on `main` first.

   ```bash
   git cherry-pick -x <sha>
   ```

3. **Bump the version and push.**

   ```bash
   elixir scripts/bump_release.exs 1.56.1
   git commit -am "chore: release v1.56.1"
   git push -u origin hotfix/1-56-1
   ```

4. **Verify.** Pushing to `hotfix/**` runs the full CI suite against the branch
   head; do not open a PR to `main`. Run the affected tests and verify the fix
   locally.

5. **Cut the release** once CI passes and the fix is verified:
   1. Run the [Docker CI Multi-Platform](https://github.com/Logflare/logflare/actions/workflows/docker-ci-amd-and-arm.yml)
      workflow on `hotfix/1-56-1` to build `supabase/logflare:dev-<short_sha>`.
   2. Once that image is published, create the GitHub release `v1.56.1` targeting
      `hotfix/1-56-1`, listing the cherry-picked PRs. This runs the
      [Docker Retag Dev Image to Versioned Image](https://github.com/Logflare/logflare/actions/workflows/docker-retag-versioned.yml)
      workflow, which publishes `supabase/logflare:1.56.1`. If it fails because the
      dev image was missing, re-run it.

6. **Roll out** `1.56.1` through the usual deployment flow, verifying on dev,
   then staging, then production.

## Development Code Style

### Logging

Use the `:error_string` metadata key when logging, which is for additional
information that we want to log but don't necessarily want searchable or parsed
for schema updating.

For example, do `Logger.error("Some error", error_string: inspect(params))`

## Troubleshooting

### Many `mix test` tests failing

`mix test` only creates/migrates the test DB; it does not clear existing data.
If your `logflare_test` db was left in an intermediate state, it's possible that old state will cause tests to fail.
The fix is to reset the test database.

```bash
# reset
mise exec -- env MIX_ENV=test mix ecto.reset

# run tests again
mise exec -- mix test
```

## Deprecations

### users.bigquery_udfs_hash

The `bigquery_udfs_hash` column on the `users` table is deprecated. It is no
longer referenced in the `Logflare.User` schema and will be dropped from the `users`
table in a future release
