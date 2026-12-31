# This file is responsible for configuring your application
# and its dependencies with the aid of the Mix.Config module.
#
# This configuration file is loaded before any dependency and
# is restricted to this project.
import Config

# General application configuration

hardcoded_encryption_key = "Q+IS7ogkzRxsj+zAIB1u6jNFquxkFzSrBZXItN27K/Q="

config :logflare,
  ecto_repos: [Logflare.Repo],
  # https://cloud.google.com/compute/docs/instances/deleting-instance#delete_timeout
  # preemtible is 30 seconds from shutdown to sigterm
  # normal instances can be more than 90 seconds
  sigterm_shutdown_grace_period_ms: 15_000,
  cache_stats: false,
  scale_to_zero_adaptors: [],
  scale_to_zero_idle_ms: 600_000,
  broadway_message_sample_denominator: 100,
  encryption_key_fallback: hardcoded_encryption_key,
  encryption_key_default: hardcoded_encryption_key

config :logflare, Logflare.Alerting, enabled: true

# Schema type verification on the ingest path. The verification logic was
# silently broken for years (see #3489) and is being re-enabled gradually:
# disabled by default until validated in production.
config :logflare, Logflare.Logs.Validators.BigQuerySchemaChange, enabled: false

config :logflare, Logflare.Google, dataset_id_append: "_default"

config :logflare, Logflare.Backends.Spool.SpoolAck, ack_stale: true

config :logflare, :postgres_backend_adapter, pool_size: 3

config :logflare, :bigquery_backend_adaptor, managed_service_account_pool_size: 0

config :logflare, :bigquery_pipeline, max_retries: 0

config :logflare, :clickhouse_backend_adaptor, engine: "MergeTree"

config :logflare, Logflare.Sources.Source.BigQuery.Schema,
  updates_per_minute: 6,
  max_pending_samples: 8

# Configures the endpoint
config :logflare, LogflareWeb.Endpoint,
  adapter: Bandit.PhoenixAdapter,
  http: [
    http_options: [log_protocol_errors: :short, log_client_closures: false],
    http_1_options: [gc_every_n_keepalive_requests: 1],
    thousand_island_options: [
      num_acceptors: 1250,
      # default backend keepalive timeout is fixed at 600 seconds
      # https://cloud.google.com/load-balancing/docs/https/request-distribution#timeout-keepalive-backends
      read_timeout: 620_000,
      # transport options are passed wholly to :gen_tcp
      # https://github.com/mtrudel/thousand_island/blob/ae733332892b1bb2482a9cf4e97de03411fba2ad/lib/thousand_island/transports/tcp.ex#L61
      transport_options: [
        # https://www.erlang.org/doc/man/inet
        # both reuseport and reuseport_lb should be provided for linux
        reuseport: true,
        reuseport_lb: true,
        # keepalive defaults to false
        keepalive: true
      ]
    ]
  ],
  url: [host: "localhost", scheme: "http", port: 4000],
  secret_key_base: "DSzZYeAgGaXlfRXPQqMOPiA8hJOYSImhnR2lO8lREOE2vWDmkGn1XWHxoCZoASlP",
  render_errors: [
    view: LogflareWeb.ErrorView,
    accepts: ~w(html json),
    root_layout: {LogflareWeb.LayoutView, :root}
  ],
  pubsub_server: Logflare.PubSub,
  live_view: [signing_salt: "Fvo_-oQi4bjPfQLh"]

config :logflare, Logflare.PubSub, pool_size: 10

# Configures Elixir's Logger
config :logger,
  handle_otp_reports: true,
  handle_sasl_reports: false,
  level: :info

config :logger, :default_handler,
  config: %{
    sync_mode_qlen: 10_000,
    drop_mode_qlen: 10_000,
    flush_qlen: 20_000
  }

config :ueberauth, Ueberauth,
  providers: [
    github: {Ueberauth.Strategy.Github, [default_scope: "user:email"]},
    google: {Ueberauth.Strategy.Google, []},
    slack:
      {Ueberauth.Strategy.SlackV2,
       [
         default_scope: "app_mentions:read",
         default_user_scope: "identity.basic,identity.avatar,identity.email,identity.team"
       ]}
  ],
  json_library: Jason

config :phoenix, :json_library, Jason
config :postgrex, :json_library, Jason

oauth_common = [
  repo: Logflare.Repo,
  grant_flows: ~w(authorization_code),
  use_refresh_token: true,
  default_scopes: ~w(public),
  optional_scopes: ~w(read write private),
  revoke_refresh_token_on_use: true,
  otp_app: :logflare,
  access_token_expires_in: nil
]

config :logflare, ExOauth2Provider, [resource_owner: Logflare.User] ++ oauth_common

config :logflare,
       ExOauth2ProviderPartner,
       [
         resource_owner: Logflare.Partners.Partner,
         application: Logflare.OauthApplications.PartnerOauthApplication,
         access_token: Logflare.OauthAccessTokens.PartnerOauthAccessToken,
         default_scopes: ~w(partner)
       ] ++ oauth_common

config :logflare, PhoenixOauth2Provider,
  current_resource_owner: :user,
  web_module: LogflareWeb,
  force_ssl_in_redirect_uri: true

config :logflare, Logflare.Mailer,
  adapter: Swoosh.Adapters.Local,
  domain: "logflare.app"

config :swoosh, local: true

# use the default querying connection pool
# see application.ex for pool settings
config :tesla,
  # TODO: `use Tesla.Builder` and `use Tesla` are soft-deprecated. It will be removed in future major version in favor of Runtime Configuration instead. See https://github.com/elixir-tesla/tesla/discussions/732 to learn more.
  disable_deprecated_builder_warning: true,
  adapter:
    {Tesla.Adapter.Finch,
     name: Logflare.FinchDefault, receive_timeout: 60_000, request_timeout: 60_000}

# Per-module adapter overrides for the spool producer/consumer's GCS + Pub/Sub
# clients — a global `config :tesla, :adapter` change does NOT affect these,
# since GoogleApi.Gax.Connection's `use Tesla` resolves its adapter per-module,
# not from the process-wide default. Points both at the dedicated
# Logflare.FinchSpool pool (see Logflare.Networking.pools/0) instead of sharing
# FinchDefault's small, unconfigured :default bucket with everything else.
config :tesla, GoogleApi.Storage.V1.Connection,
  adapter:
    {Tesla.Adapter.Finch,
     name: Logflare.FinchSpool, receive_timeout: 60_000, request_timeout: 60_000}

config :tesla, GoogleApi.PubSub.V1.Connection,
  adapter:
    {Tesla.Adapter.Finch,
     name: Logflare.FinchSpool, receive_timeout: 60_000, request_timeout: 60_000}

# oauth2 builds its own Tesla client and defaults to
# Tesla.Adapter.Httpc, ignoring the global `config :tesla, :adapter`, so
# point it at the same Finch pool as the rest of the app.
config :oauth2, adapter: {Tesla.Adapter.Finch, name: Logflare.FinchDefault}

config :logflare, Logflare.ContextCache.CacheBuster,
  replication_slot: :temporary,
  publications: ["logflare_pub"]

config :logflare, Logflare.KeyValues.CacheWarmer, warm_limit: 500_000

config :open_api_spex, :cache_adapter, OpenApiSpex.Plug.PersistentTermCache

config :logflare, Logflare.Cluster.Utils, min_cluster_size: 1

config :logflare, Oban,
  engine: Oban.Engines.Basic,
  repo: Logflare.Repo

config :opentelemetry,
  sdk_disabled: true,
  span_processor: :batch,
  traces_exporter: :none

config :logflare, Logflare.Vault, json_library: Jason

config :broadway, config_storage: :ets

config :mime, :types, %{
  "application/x-protobuf" => ["protobuf"]
}

# use legacy artifacts for users on older CPUs or virtualized environments without advanced CPU features
config :explorer, use_legacy_artifacts: true

config :paper_trail, repo: Logflare.Repo

config :esbuild,
  version: "0.28.2",
  default: [
    args: ~w(js/app.js js/source.js --bundle --jsx=automatic --sourcemap
      --loader:.svg=file --external:*.png --outdir=../priv/static/js),
    cd: Path.expand("../assets", __DIR__),
    env: %{
      "NODE_PATH" => [
        Path.expand("../assets/node_modules", __DIR__),
        Path.expand("../deps", __DIR__)
      ]
    }
  ]

config :tailwind,
  version: "3.4.10",
  default: [
    args: ~w(--config=tailwind.config.js --input=css/app.css --output=../priv/static/js/app.css),
    cd: Path.expand("../assets", __DIR__)
  ]

import_config "#{Mix.env()}.exs"
