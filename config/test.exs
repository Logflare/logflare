import Config

config :logflare,
  env: :test,
  cache_stats: true,
  sql_sandbox: true,
  static_gzip: false,
  sigterm_shutdown_grace_period_ms: 0,
  encryption_key_default: "Q+IS7ogkzRxsj+zAIB1u6jNFquxkFzSrBZXItN27K/Q=",
  feature_flag_override: %{
    "alerts" => "true",
    "endpointBackendSelection" => "true",
    "endpointsOpenBeta" => "true",
    "key_values" => "true",
    "multibackend" => "true",
    "BigqueryStorageWriteApi" => "false"
  }

config :logflare, LogflareWeb.Endpoint,
  url: [host: "localhost", scheme: "http", port: 4001],
  http: [port: 4001],
  server: false

config :logflare, Logflare.Cluster.Utils, min_cluster_size: 1

config :logflare, Logflare.Sources.Source.BigQuery.Schema, updates_per_minute: 900_000

config :logflare, Logflare.Google,
  dataset_id_append: "_test",
  project_number: "1023172132421",
  project_id: "logflare-dev-238720",
  service_account: "logflare-dev@logflare-dev-238720.iam.gserviceaccount.com",
  compute_engine_sa: "GOOGLE_COMPUTE_ENGINE_SA",
  grafana_sa: "GOOGLE_GRAFANA_SA",
  cloud_sql_client_sa: "GOOGLE_CLOUD_SQL_CLIENT_SA",
  api_sa: "GOOGLE_API_SA",
  cloud_build_sa: "GOOGLE_CLOUD_BUILD_SA",
  cloud_build_trigger_sa: "GOOGLE_CLOUD_BUILD_TRIGGER_SA",
  project_viewer: "GOOGLE_PROJECT_VIEWER"

config :logflare, Logflare.Repo,
  username: "postgres",
  password: "postgres",
  database: "logflare_test",
  hostname: "localhost",
  port: 5432,
  pool_size: 10,
  pool: Ecto.Adapters.SQL.Sandbox

config :logflare, :postgres_backend_adapter, pool_size: 1

config :logflare, :clickhouse_table_suffix, "test"

config :logflare, Logflare.Repo.Migrator, replication_sets: []

config :logflare, Logflare.PubSub, pool_size: 10

config :logflare, Logflare.Cache.CachexOps, warmer_refresh_enabled: false

config :logflare, Logflare.Vercel.Client,
  install_vercel_uri: "https://vercel.com/integrations/logflare-test/new"

config :logflare, :stripe_webhook_secret, "whsec_test_only_secret_for_testing"

defmodule LogflareTest.LogFilters do
  def ignore_finch_disconnections(%{meta: %{mfa: {Finch.HTTP2.Pool, :disconnected, _}}}, _opts) do
    :stop
  end

  def ignore_finch_disconnections(le, _opts), do: le

  def ignore_db_connection_failures(
        %{meta: %{mfa: {DBConnection.Connection, :handle_event, 4}}},
        _opts
      ) do
    :stop
  end

  def ignore_db_connection_failures(le, _opts), do: le
end

config :logger,
  default_handler: [
    filters: [
      {:finch_silencer, {&LogflareTest.LogFilters.ignore_finch_disconnections/2, []}},
      {:db_conn_silencer, {&LogflareTest.LogFilters.ignore_db_connection_failures/2, []}}
    ],
    level: :error
  ]

config :tesla, Logflare.Backends.Adaptor.WebhookAdaptor.Client, adapter: Tesla.Mock

config :tesla, GoogleApi.BigQuery.V2.Connection, adapter: Logflare.Tesla.GoogleApi401Stub
config :tesla, GoogleApi.PubSub.V1.Connection, adapter: Logflare.Tesla.GoogleApi401Stub

config :logflare, Oban, testing: :manual

config :phoenix_test, otp_app: :logflare, endpoint: LogflareWeb.Endpoint

config :phoenix_live_view, :test_warnings, missing_form_id: :raise

config :opentelemetry,
  sdk_disabled: false,
  span_processor: :simple,
  traces_exporter: :none
