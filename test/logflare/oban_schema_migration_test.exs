defmodule Logflare.ObanSchemaMigrationTest do
  use ExUnit.Case, async: false

  alias Ecto.Adapters.SQL
  alias Ecto.Adapters.SQL.Sandbox
  alias Logflare.Repo
  alias Logflare.Repo.Migrations.AddObanJobsTable
  alias Logflare.Repo.Migrations.AddObanTablesToConfiguredSchema
  alias Logflare.Repo.Migrations.UpgradeObanToV14

  @historical_migration Application.app_dir(
                          :logflare,
                          "priv/repo/migrations/20260216120000_add_oban_jobs_table.exs"
                        )
  @upgrade_migration Application.app_dir(
                       :logflare,
                       "priv/repo/migrations/20260831120000_add_oban_tables_to_configured_schema.exs"
                     )

  @v14_migration Application.app_dir(
                   :logflare,
                   "priv/repo/migrations/20261130120000_upgrade_oban_to_v14.exs"
                 )

  setup do
    Sandbox.mode(Repo, :auto)
    require_migration(AddObanJobsTable, @historical_migration)
    require_migration(AddObanTablesToConfiguredSchema, @upgrade_migration)
    require_migration(UpgradeObanToV14, @v14_migration)

    on_exit(fn -> Sandbox.mode(Repo, :manual) end)

    %{repo_config: Application.get_env(:logflare, Repo, [])}
  end

  test "creates Oban tables in the configured schema for a fresh installation", %{
    repo_config: repo_config
  } do
    schema = unique_schema("fresh")
    public_tables = oban_tables(Repo, "public")

    run_migration(repo_config, AddObanJobsTable, schema, fn ->
      assert oban_tables(Repo, schema) == ["oban_jobs", "oban_peers"]
      assert oban_tables(Repo, "public") == public_tables
    end)
  end

  test "creates Oban tables in the configured schema without moving existing public jobs", %{
    repo_config: repo_config
  } do
    schema = unique_schema("upgrade")
    worker = "LegacyWorker#{System.unique_integer([:positive])}"
    public_tables = oban_tables(Repo, "public")
    legacy_job_id = insert_public_job(Repo, worker)

    try do
      run_migration(repo_config, AddObanTablesToConfiguredSchema, schema, fn ->
        assert oban_tables(Repo, schema) == ["oban_jobs", "oban_peers"]
        assert oban_tables(Repo, "public") == public_tables
        assert job_count(Repo, "public", worker) == 1
        assert job_count(Repo, schema, worker) == 0
      end)
    after
      SQL.query!(Repo, "DELETE FROM public.oban_jobs WHERE id = $1", [legacy_job_id])
    end
  end

  test "upgrades the Oban tables in the configured schema to version 14 and rolls back to 12", %{
    repo_config: repo_config
  } do
    schema = unique_schema("v14")
    base_version = 9_000_000_000_000_000 + System.unique_integer([:positive])
    v14_version = base_version + 1
    Application.put_env(:logflare, Repo, Keyword.put(repo_config, :schema, schema))

    try do
      assert :ok = Ecto.Migrator.up(Repo, base_version, AddObanJobsTable, log: false)
      assert oban_version(Repo, schema) == "12"
      drop_suspended_job_state(Repo, schema)
      refute "suspended" in job_states(Repo, schema)

      assert :ok = Ecto.Migrator.up(Repo, v14_version, UpgradeObanToV14, log: false)
      assert oban_version(Repo, schema) == "14"
      assert "suspended" in job_states(Repo, schema)

      assert :ok = Ecto.Migrator.down(Repo, v14_version, UpgradeObanToV14, log: false)
      assert oban_version(Repo, schema) == "12"
      assert "suspended" in job_states(Repo, schema)
    after
      SQL.query!(Repo, ~s(DROP SCHEMA IF EXISTS "#{schema}" CASCADE))

      SQL.query!(Repo, "DELETE FROM schema_migrations WHERE version = ANY($1)", [
        [base_version, v14_version]
      ])

      Application.put_env(:logflare, Repo, repo_config)
    end
  end

  defp run_migration(repo_config, migration, schema, assertions) do
    version = 9_000_000_000_000_000 + System.unique_integer([:positive])
    Application.put_env(:logflare, Repo, Keyword.put(repo_config, :schema, schema))

    try do
      assert :ok = Ecto.Migrator.up(Repo, version, migration, log: false)
      assertions.()
    after
      SQL.query!(Repo, ~s(DROP SCHEMA IF EXISTS "#{schema}" CASCADE))
      SQL.query!(Repo, "DELETE FROM schema_migrations WHERE version = $1", [version])
      Application.put_env(:logflare, Repo, repo_config)
    end
  end

  defp unique_schema(scenario) do
    "oban_schema_#{scenario}_#{System.unique_integer([:positive])}"
  end

  defp oban_tables(repo, schema) do
    %{rows: rows} =
      SQL.query!(
        repo,
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = $1 AND table_name IN ('oban_jobs', 'oban_peers')
        ORDER BY table_name
        """,
        [schema]
      )

    List.flatten(rows)
  end

  defp insert_public_job(repo, worker) do
    %{rows: [[id]]} =
      SQL.query!(
        repo,
        "INSERT INTO public.oban_jobs (worker, args) VALUES ($1, '{}'::jsonb) RETURNING id",
        [worker]
      )

    id
  end

  defp job_count(repo, schema, worker) do
    %{rows: [[count]]} =
      SQL.query!(repo, ~s|SELECT count(*) FROM "#{schema}".oban_jobs WHERE worker = $1|, [worker])

    count
  end

  defp oban_version(repo, schema) do
    %{rows: [[version]]} =
      SQL.query!(repo, ~s|SELECT obj_description('"#{schema}".oban_jobs'::regclass, 'pg_class')|)

    version
  end

  defp drop_suspended_job_state(repo, schema) do
    type = ~s("#{schema}".oban_job_state)
    table = ~s("#{schema}".oban_jobs)

    [
      "ALTER TYPE #{type} RENAME TO oban_job_state_with_suspended",
      """
      CREATE TYPE #{type} AS ENUM
        ('available', 'scheduled', 'executing', 'retryable', 'completed', 'discarded', 'cancelled')
      """,
      "ALTER TABLE #{table} ALTER COLUMN state DROP DEFAULT",
      "ALTER TABLE #{table} ALTER COLUMN state TYPE #{type} USING state::text::#{type}",
      "ALTER TABLE #{table} ALTER COLUMN state SET DEFAULT 'available'",
      ~s(DROP TYPE "#{schema}".oban_job_state_with_suspended)
    ]
    |> Enum.each(&SQL.query!(repo, &1))
  end

  defp job_states(repo, schema) do
    %{rows: rows} =
      SQL.query!(repo, "SELECT unnest(enum_range(NULL::\"#{schema}\".oban_job_state))::text")

    List.flatten(rows)
  end

  defp require_migration(migration, path) do
    unless Code.ensure_loaded?(migration), do: Code.require_file(path)
  end
end
