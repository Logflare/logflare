import Config

alias Logflare.SingleTenant
alias Logflare.Utils

defmodule Env do
  @max_phash2_range 4_294_967_296

  def get_boolean(env, default \\ false) when is_boolean(default) do
    value = System.get_env(env)
    if value, do: value |> String.downcase() |> String.to_existing_atom(), else: default
  end

  @doc """
  Returns the integer value of an env var, or `default` when it is unset or empty.

  Raises `ArgumentError` naming the env var when its value is not an integer.
  """
  @spec get_integer(String.t(), integer() | nil) :: integer() | nil
  def get_integer(env, default \\ nil) when is_integer(default) or is_nil(default) do
    case System.get_env(env) do
      value when value in [nil, ""] ->
        default

      value ->
        case Integer.parse(value) do
          {integer, ""} ->
            integer

          _ ->
            raise ArgumentError, "Invalid #{env}=#{inspect(value)}. Must be an integer."
        end
    end
  end

  @spec parse_scale_to_zero_idle_ms!(String.t()) :: pos_integer()
  def parse_scale_to_zero_idle_ms!(value) do
    case value |> String.trim() |> Integer.parse() do
      {idle_ms, ""} when idle_ms > 0 ->
        idle_ms

      _ ->
        raise ArgumentError,
              "Invalid LOGFLARE_SCALE_TO_ZERO_IDLE_MS=#{inspect(value)}. Must be a positive integer."
    end
  end

  @spec parse_broadway_message_sample_denominator(String.t() | nil) ::
          :default | :disabled | pos_integer()
  def parse_broadway_message_sample_denominator(nil), do: :default

  def parse_broadway_message_sample_denominator(value) when is_binary(value) do
    case value |> String.trim() |> String.downcase() do
      "" ->
        :default

      "disabled" ->
        :disabled

      normalized_value ->
        case Integer.parse(normalized_value) do
          {denominator, ""} when denominator > 0 and denominator <= @max_phash2_range ->
            denominator

          _ ->
            raise ArgumentError,
                  "LOGFLARE_BROADWAY_MESSAGE_SAMPLE_DENOMINATOR must be 'disabled' or an integer between 1 and #{@max_phash2_range}, got: #{inspect(value)}"
        end
    end
  end

  @spec aws_rds_credentials(map()) :: keyword(String.t())
  def aws_rds_credentials(env) when is_map(env) do
    credentials = [
      access_key_id: env["AWS_ACCESS_KEY_ID"],
      secret_access_key: env["AWS_SECRET_ACCESS_KEY"],
      security_token: env["AWS_SESSION_TOKEN"]
    ]

    if Enum.all?(credentials, fn {_key, value} -> is_binary(value) and value != "" end),
      do: credentials,
      else: []
  end

  @spec aws_region(map()) :: String.t() | nil
  def aws_region(env) when is_map(env) do
    case env["AWS_REGION"] || env["AWS_DEFAULT_REGION"] do
      region when is_binary(region) and region != "" -> region
      _ -> nil
    end
  end
end

if config_env() == :test and Env.get_boolean("E2E") do
  # This configuration file is loaded only for the
  # end-to-end test environment and is executed
  # at runtime.
  config :logflare, LogflareWeb.Endpoint, server: true

  config :phoenix_test,
    playwright: [
      browser: :chromium,
      executable_path: System.get_env("PLAYWRIGHT_CHROMIUM_PATH", ""),
      trace: Env.get_boolean("PW_TRACE"),
      screenshot: Env.get_boolean("PW_SCREENSHOT"),
      js_logger: if(Env.get_boolean("PW_JS_LOGGER"), do: :default, else: false),
      timeout: :timer.seconds(40),
      browser_launch_timeout: 10_000
    ]
end

filter_nil_kv_pairs = fn pairs when is_list(pairs) ->
  Enum.filter(pairs, fn {_k, v} -> v !== nil end)
end

logflare_metadata =
  [cluster: System.get_env("LOGFLARE_METADATA_CLUSTER")]
  |> filter_nil_kv_pairs.()

logflare_health =
  [
    memory_utilization:
      System.get_env("LOGFLARE_HEALTH_MAX_MEMORY_UTILIZATION", "0.95") |> Utils.parse_ratio!()
  ]
  |> filter_nil_kv_pairs.()

http_connection_pools =
  case System.get_env("LOGFLARE_HTTP_CONNECTION_POOLS") do
    nil ->
      # Default behavior - include all providers
      ["all"]

    config when is_binary(config) ->
      config
      |> String.split(",")
      |> Enum.map(&String.trim/1)
      |> Enum.map(&String.downcase/1)
  end

db_schema = System.get_env("DB_SCHEMA")

config :logflare,
       Logflare.PubSub,
       [
         pool_size: Env.get_integer("LOGFLARE_PUBSUB_POOL_SIZE", 56)
       ]
       |> filter_nil_kv_pairs.()

cache_stats =
  case System.get_env("LOGFLARE_CACHE_STATS") do
    # Keep the compile time value
    nil -> nil
    val -> val |> String.downcase() |> String.to_existing_atom()
  end

case Env.parse_broadway_message_sample_denominator(
       System.get_env("LOGFLARE_BROADWAY_MESSAGE_SAMPLE_DENOMINATOR")
     ) do
  :default -> :ok
  denominator -> config :logflare, broadway_message_sample_denominator: denominator
end

clickhouse_table_suffix =
  if config_env() != :test, do: System.get_env("LOGFLARE_CLICKHOUSE_TABLE_SUFFIX", "default")

config :logflare,
       [
         node_shutdown_code: System.get_env("LOGFLARE_NODE_SHUTDOWN_CODE"),
         recaptcha_secret: System.get_env("LOGFLARE_RECAPTCHA_SECRET"),
         config_cat_sdk_key: System.get_env("LOGFLARE_CONFIG_CAT_SDK_KEY"),
         single_tenant: Env.get_boolean("LOGFLARE_SINGLE_TENANT"),
         clickhouse_table_suffix: clickhouse_table_suffix,
         supabase_mode: Env.get_boolean("LOGFLARE_SUPABASE_MODE"),
         show_commit_sha: Env.get_boolean("LOGFLARE_SHOW_COMMIT_SHA"),
         signup_allowed_domains:
           if(config_env() == :test,
             do: [],
             else:
               "LOGFLARE_SIGNUP_ALLOWED_DOMAINS"
               |> System.get_env()
               |> Logflare.Users.SignupDomains.parse!()
           ),
         unsafe_disable_ssrf_s3_endpoint_check:
           Env.get_boolean("LOGFLARE_UNSAFE_DISABLE_SSRF_S3_ENDPOINT_CHECK"),
         public_access_token:
           System.get_env("LOGFLARE_PUBLIC_ACCESS_TOKEN") || System.get_env("LOGFLARE_API_KEY"),
         private_access_token: System.get_env("LOGFLARE_PRIVATE_ACCESS_TOKEN"),
         cache_stats: cache_stats,
         encryption_key_default: System.get_env("LOGFLARE_DB_ENCRYPTION_KEY"),
         encryption_key_retired: System.get_env("LOGFLARE_DB_ENCRYPTION_KEY_RETIRED"),
         metadata: logflare_metadata,
         health: logflare_health,
         http_connection_pools: http_connection_pools,
         bq_write_api_pool_size: Env.get_integer("LOGFLARE_BQ_WRITE_API_POOL_SIZE", 10),
         grpc_max_body_size: Env.get_integer("LOGFLARE_GRPC_MAX_BODY_SIZE", 12_000_000)
       ]
       |> filter_nil_kv_pairs.()

config :logflare, Logflare.NaturalLanguageLql.AnthropicClient,
  api_key: System.get_env("ANTHROPIC_API_KEY"),
  base_url: System.get_env("ANTHROPIC_BASE_URL", "https://api.anthropic.com"),
  model: System.get_env("ANTHROPIC_MODEL", "claude-sonnet-5")

config :logflare,
       :bigquery_backend_adaptor,
       [
         managed_service_account_pool_size:
           Env.get_integer("LOGFLARE_BIGQUERY_MANAGED_SA_POOL", 0)
       ]
       |> filter_nil_kv_pairs.()

config :logflare,
       LogflareWeb.Endpoint,
       filter_nil_kv_pairs.(
         http:
           filter_nil_kv_pairs.(
             port: System.get_env("PHX_HTTP_PORT"),
             ip:
               case System.get_env("PHX_HTTP_IP") do
                 nil ->
                   nil

                 value ->
                   case :inet.parse_address(to_charlist(value)) do
                     {:ok, ip} -> ip
                     {:error, _} -> raise "Failed to parse IP address: #{value}"
                   end
               end
           ),
         url:
           filter_nil_kv_pairs.(
             host: System.get_env("PHX_URL_HOST"),
             scheme: System.get_env("PHX_URL_SCHEME"),
             port: System.get_env("PHX_URL_PORT")
           ),
         secret_key_base: System.get_env("PHX_SECRET_KEY_BASE"),
         check_origin:
           case System.get_env("PHX_CHECK_ORIGIN") do
             nil -> nil
             value when is_binary(value) -> String.split(value, ",")
           end,
         live_view:
           [signing_salt: System.get_env("PHX_LIVE_VIEW_SIGNING_SALT")]
           |> filter_nil_kv_pairs.(),
         live_dashboard: Env.get_boolean("LOGFLARE_ENABLE_LIVE_DASHBOARD")
       )

case Env.aws_rds_credentials(System.get_env()) do
  [] -> :ok
  credentials -> config :ex_aws, :rds, credentials
end

db_auth_options =
  case System.get_env("DB_AUTH") do
    auth when auth in [nil, "", "password"] ->
      []

    "aws_iam" ->
      [logflare_auth: :aws_iam]

    auth ->
      raise "Unsupported DB_AUTH=#{inspect(auth)}, expected password or aws_iam"
  end
  |> Keyword.put(:logflare_aws_region, System.get_env("DB_AWS_REGION"))

config :logflare,
       Logflare.Repo,
       Keyword.merge(
         filter_nil_kv_pairs.(
           pool_size: Env.get_integer("DB_POOL_SIZE"),
           database: System.get_env("DB_DATABASE"),
           url: System.get_env("DB_URL"),
           hostname: System.get_env("DB_HOSTNAME"),
           password: System.get_env("DB_PASSWORD"),
           username: System.get_env("DB_USERNAME"),
           socket_options:
             case Utils.ip_version(System.get_env("DB_HOSTNAME", "")) do
               nil -> []
               version when version in [:inet, :inet6] -> [version]
               error -> raise "Failed to detect IP version for DB_HOSTNAME: #{error}"
             end,
           schema: db_schema,
           after_connect:
             if(db_schema,
               do: {Postgrex, :query!, ["set search_path=#{db_schema}", []]},
               else: nil
             ),
           port: Env.get_integer("DB_PORT")
         ),
         filter_nil_kv_pairs.(db_auth_options)
       )

if min_cluster_size = Env.get_integer("LOGFLARE_MIN_CLUSTER_SIZE") do
  config :logflare, Logflare.Cluster.Utils, min_cluster_size: min_cluster_size
end

config :logflare_logger_backend,
       filter_nil_kv_pairs.(
         source_id: System.get_env("LOGFLARE_LOGGER_BACKEND_SOURCE_ID"),
         url: System.get_env("LOGFLARE_LOGGER_BACKEND_URL"),
         api_key: System.get_env("LOGFLARE_LOGGER_BACKEND_API_KEY")
       )

config :logflare,
       :logger_backends,
       [
         if(System.get_env("LOGFLARE_LOGGER_BACKEND_URL") != nil,
           do: LogflareLogger.HttpBackend,
           else: nil
         )
       ]
       |> Enum.filter(&(&1 != nil))

config :logflare, :logger_json?, Env.get_boolean("LOGFLARE_LOGGER_JSON")

log_level =
  case String.downcase(System.get_env("LOGFLARE_LOG_LEVEL") || "") do
    # TODO: remove at v2
    "warn" -> :warning
    "warning" -> :warning
    "info" -> :info
    "debug" -> :debug
    "error" -> :error
    _ -> nil
  end

config :logger, filter_nil_kv_pairs.(level: log_level)

config :logflare,
       LogflareWeb.Auth.VercelAuth,
       filter_nil_kv_pairs.(
         vercel_app_host: System.get_env("VERCEL_AUTH_HOST"),
         client_id: System.get_env("VERCEL_AUTH_CLIENT_ID")
       )

config :logflare,
       Logflare.Vercel.Client,
       filter_nil_kv_pairs.(
         client_id: System.get_env("VERCEL_CLIENT_ID"),
         client_secret: System.get_env("VERCEL_CLIENT_SECRET"),
         redirect_uri: System.get_env("VERCEL_CLIENT_REDIRECT_URI"),
         install_vercel_uri: System.get_env("VERCEL_CLIENT_INSTALL_URI")
       )

config :logflare,
       Logflare.Google,
       filter_nil_kv_pairs.(
         dataset_id_append: System.get_env("GOOGLE_DATASET_ID_APPEND"),
         default_dataset_location: System.get_env("GOOGLE_DATASET_LOCATION"),
         project_number: System.get_env("GOOGLE_PROJECT_NUMBER"),
         project_id: System.get_env("GOOGLE_PROJECT_ID"),
         service_account: System.get_env("GOOGLE_SERVICE_ACCOUNT"),
         compute_engine_sa: System.get_env("GOOGLE_COMPUTE_ENGINE_SA"),
         grafana_sa: System.get_env("GOOGLE_GRAFANA_SA"),
         cloud_sql_client_sa: System.get_env("GOOGLE_CLOUD_SQL_CLIENT_SA"),
         api_sa: System.get_env("GOOGLE_API_SA"),
         cloud_build_sa: System.get_env("GOOGLE_CLOUD_BUILD_SA"),
         cloud_build_trigger_sa: System.get_env("GOOGLE_CLOUD_BUILD_TRIGGER_SA"),
         project_viewer: System.get_env("GOOGLE_PROJECT_VIEWER")
       )

config :ueberauth,
       Ueberauth.Strategy.Github.OAuth,
       filter_nil_kv_pairs.(
         client_id: System.get_env("UEBERAUTH_GITHUB_CLIENT_ID"),
         client_secret: System.get_env("UEBERAUTH_GITHUB_CLIENT_SECRET")
       )

config :ueberauth,
       Ueberauth.Strategy.Google.OAuth,
       filter_nil_kv_pairs.(
         client_id: System.get_env("UEBERAUTH_GOOGLE_CLIENT_ID"),
         client_secret: System.get_env("UEBERAUTH_GOOGLE_CLIENT_SECRET")
       )

config :ueberauth,
       Ueberauth.Strategy.SlackV2.OAuth,
       filter_nil_kv_pairs.(
         client_id: System.get_env("UEBERAUTH_SLACK_CLIENT_ID"),
         client_secret: System.get_env("UEBERAUTH_SLACK_CLIENT_SECRET")
       )

if System.get_env("LOGFLARE_MAILER_API_KEY") do
  api_key = System.get_env("LOGFLARE_MAILER_API_KEY")
  config :logflare, Logflare.Mailer, adapter: Swoosh.Adapters.Mailgun, api_key: api_key
  config :swoosh, local: false
end

config :ex_twilio,
       filter_nil_kv_pairs.(
         account_sid: System.get_env("TWILLIO_ACCOUNT_SID"),
         auth_token: System.get_env("TWILLIO_AUTH_TOKEN")
       )

config :stripity_stripe,
       filter_nil_kv_pairs.(
         api_key: System.get_env("STRIPE_API_KEY"),
         publishable_key: System.get_env("STRIPE_PUBLISHABLE_KEY")
       )

if config_env() != :test do
  config :logflare, :stripe_webhook_secret, System.get_env("STRIPE_WEBHOOK_SECRET")
end

if config_env() != :test do
  config :grpc, port: Env.get_integer("LOGFLARE_GRPC_PORT", 50_051)
end

socket_options_for_url = fn
  url when is_binary(url) ->
    case URI.parse(url) do
      %URI{host: host} ->
        case Utils.ip_version(host) do
          nil -> []
          version when version in [:inet, :inet6] -> [version]
          reason -> raise "Failed to detect IP version for URL host: #{host}, reason: #{reason}"
        end

      _ ->
        raise "Failed to parse URL: #{inspect(url)}"
    end

  _url ->
    nil
end

single_tenant? = Env.get_boolean("LOGFLARE_SINGLE_TENANT")
bigquery_service_account = System.get_env("GOOGLE_SERVICE_ACCOUNT")
postgres_backend_url = System.get_env("POSTGRES_BACKEND_URL")
clickhouse_backend_url = System.get_env("CLICKHOUSE_BACKEND_URL")

backend_url_set? = fn url -> is_binary(url) and String.trim(url) != "" end

backend_settings = [bigquery_service_account, postgres_backend_url, clickhouse_backend_url]

if single_tenant? and Enum.count(backend_settings, backend_url_set?) > 1 do
  raise "Only one of GOOGLE_SERVICE_ACCOUNT, POSTGRES_BACKEND_URL, or CLICKHOUSE_BACKEND_URL may be configured"
end

single_tenant_backend =
  cond do
    single_tenant? and backend_url_set?.(postgres_backend_url) -> :postgres
    single_tenant? and backend_url_set?.(clickhouse_backend_url) -> :clickhouse
    true -> :bigquery
  end

config :logflare, :single_tenant_backend, single_tenant_backend

cond do
  single_tenant? and single_tenant_backend == :postgres ->
    config :logflare,
           :postgres_backend_adapter,
           filter_nil_kv_pairs.(
             url: postgres_backend_url,
             schema: System.get_env("POSTGRES_BACKEND_SCHEMA"),
             socket_options: socket_options_for_url.(postgres_backend_url)
           )

  single_tenant? and single_tenant_backend == :clickhouse ->
    if clickhouse_table_suffix &&
         !Regex.match?(~r/\A[A-Za-z0-9_]{1,186}\z/, clickhouse_table_suffix) do
      raise "LOGFLARE_CLICKHOUSE_TABLE_SUFFIX must contain 1 to 186 ASCII letters, digits, or underscores"
    end

    clickhouse_backend_config =
      SingleTenant.clickhouse_backend_adapter_opts_from_url!(clickhouse_backend_url)

    config :logflare,
           :clickhouse_backend_adapter,
           filter_nil_kv_pairs.(
             clickhouse_backend_config ++
               [
                 read_pool_size:
                   case System.get_env("CLICKHOUSE_BACKEND_POOL_SIZE") do
                     nil -> nil
                     value -> String.to_integer(value)
                   end
               ]
           )

  config_env() != :test ->
    google_credentials =
      case System.get_env("GOOGLE_APPLICATION_CREDENTIALS_JSON") do
        json when is_binary(json) and json != "" ->
          json

        _ ->
          credentials_path = System.get_env("GOOGLE_APPLICATION_CREDENTIALS", "gcloud.json")
          if File.exists?(credentials_path), do: File.read!(credentials_path)
      end

    if google_credentials do
      config :goth, json: google_credentials
    end

  config_env() == :test ->
    :ok

  true ->
    raise "Missing Google or Backend credentials"
end

tls_cert_path = System.get_env("LOGFLARE_TLS_CERT_PATH", "cert.pem")
tls_key_path = System.get_env("LOGFLARE_TLS_KEY_PATH", "cert.key")

if(
  Env.get_boolean("LOGFLARE_ENABLE_GRPC_SSL") &&
    File.exists?(tls_cert_path) && File.exists?(tls_key_path)
) do
  config :logflare,
    ssl: [
      certfile: tls_cert_path,
      keyfile: tls_key_path
    ]
end

db_ssl_ca_cert_path = System.get_env("DB_SSL_CA_CERT_PATH", "db-server-ca.pem")
db_ssl_client_cert_path = System.get_env("DB_SSL_CLIENT_CERT_PATH", "db-client-cert.pem")
db_ssl_client_key_path = System.get_env("DB_SSL_CLIENT_KEY_PATH", "db-client-key.pem")

if(
  Env.get_boolean("DB_SSL") && File.exists?(db_ssl_ca_cert_path) &&
    File.exists?(db_ssl_client_cert_path) && File.exists?(db_ssl_client_key_path)
) do
  base_db_ssl_opts = [
    # ssl opts follow recs here: https://erlef.github.io/security-wg/secure_coding_and_deployment_hardening/ssl
    verify: :verify_peer,
    cacertfile: Path.absname(db_ssl_ca_cert_path),
    certfile: Path.absname(db_ssl_client_cert_path),
    keyfile: Path.absname(db_ssl_client_key_path),
    depth: 3,
    versions: [:"tlsv1.2", :"tlsv1.3"],
    customize_hostname_check: [
      match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
    ]
  ]

  # RFC 6066 §3 forbids IP literals in SNI. For IP hosts, suppress the SNI
  # extension but still verify the host against iPAddress SANs via the :https
  # match_fun. For hostnames, let OTP default SNI to `host` so dNSName SANs
  # are checked.
  db_ssl_opts =
    case :inet.parse_address(String.to_charlist(System.get_env("DB_HOSTNAME", ""))) do
      {:ok, _ip} -> Keyword.put(base_db_ssl_opts, :server_name_indication, :disable)
      {:error, _} -> base_db_ssl_opts
    end

  config :logflare, Logflare.Repo, ssl: db_ssl_opts
end

config :logflare,
       :rds_ca_cert_path,
       System.get_env("RDS_CA_CERT_PATH", "/etc/ssl/certs/aws-rds-global-bundle.pem")

case System.get_env("LOGFLARE_FEATURE_FLAG_OVERRIDE") do
  nil ->
    nil

  value ->
    config :logflare,
      feature_flag_override:
        value
        |> String.downcase()
        |> String.split(",")
        |> Enum.map(&String.split(&1, "="))
        |> Enum.map(&[List.to_tuple(&1)])
        |> Enum.map(&Map.new/1)
        |> Enum.reduce(&Map.merge/2)
end

if config_env() != :test do
  config :telemetry_poller, :default,
    vm_measurements: [:memory, :total_run_queue_lengths],
    period: 1_000
end

postgres_topology = [
  postgres: [
    strategy: Logflare.Cluster.PostgresStrategy,
    config: [
      release_name: :logflare
    ]
  ]
]

config :libcluster,
  topologies:
    if(System.get_env("LIBCLUSTER_TOPOLOGY") == "postgres", do: postgres_topology, else: [])

if System.get_env("LOGFLARE_OTEL_ENDPOINT") do
  default_sample_ratio =
    System.get_env("LOGFLARE_OTEL_SAMPLE_RATIO", "1.0")
    |> Utils.parse_ratio!()

  ingest_sample_ratio =
    System.get_env("LOGFLARE_OTEL_INGEST_SAMPLE_RATIO")
    |> case do
      nil -> default_sample_ratio
      value -> Utils.parse_ratio!(value)
    end

  endpoint_sample_ratio =
    System.get_env("LOGFLARE_OTEL_ENDPOINT_SAMPLE_RATIO")
    |> case do
      nil -> default_sample_ratio
      value -> Utils.parse_ratio!(value)
    end

  config :logflare,
    opentelemetry_enabled?: true,
    ingest_sample_ratio: ingest_sample_ratio,
    endpoint_sample_ratio: endpoint_sample_ratio

  logflare_trace_metadata =
    ["service.cluster": System.get_env("LOGFLARE_METADATA_CLUSTER")]
    |> filter_nil_kv_pairs.()

  config :opentelemetry,
    sdk_disabled: false,
    traces_exporter: :otlp,
    resource: logflare_trace_metadata,
    sampler:
      {:parent_based,
       %{
         root:
           {LogflareWeb.OpenTelemetrySampler,
            %{
              probability: default_sample_ratio
            }}
       }}

  config :opentelemetry_exporter,
    otlp_protocol: :http_protobuf,
    otlp_endpoint: System.get_env("LOGFLARE_OTEL_ENDPOINT"),
    otlp_compression: :gzip,
    otlp_headers:
      [
        {"x-source", System.get_env("LOGFLARE_OTEL_SOURCE_UUID")},
        {"x-api-key", System.get_env("LOGFLARE_OTEL_ACCESS_TOKEN")}
      ]
      |> filter_nil_kv_pairs.()
end

syn_endpoints_partitions =
  for n <- 0..System.schedulers_online(), do: "endpoints_#{n}" |> String.to_atom()

config :syn,
  scopes: [:core, :ui, :endpoint_isolated_results] ++ syn_endpoints_partitions,
  event_handler: Logflare.SynEventHandler

enable_alerting? = Env.get_boolean("LOGFLARE_ALERTS_ENABLED", true)

config :logflare, Oban,
  prefix: db_schema || "public",
  queues: [default: 10] ++ if(enable_alerting?, do: [alerts: 5], else: []),
  plugins: [
    {Oban.Pruner, max_age: 86_400},
    # crontab must be shared across all nodes, in case leader is set on a node/cluster where alerting is disabled
    # oban internal cron scheduler performs scheduling only if is leader and if crontab configuration is present
    # https://github.com/oban-bg/oban/blob/584e86a8515b7cb8d6eff2f148fb880529fc68f8/lib/oban/plugins/cron.ex#L198
    {Oban.Cron,
     crontab: [
       {"* * * * *", Logflare.Alerting.AlertSchedulerWorker},
       {"*/15 * * * *", Logflare.Sources.RecentEventsTouchWorker},
       {"*/15 * * * *", Logflare.KeyValues.UsageTouchWorker},
       {"0 * * * *", Logflare.Auth.UsedEmailTokenPruner}
     ]}
  ]

config :logflare, Logflare.Alerting, enabled: enable_alerting?

config :logflare,
  clickhouse_read_routing_writes_enabled:
    Env.get_boolean("LOGFLARE_CLICKHOUSE_READ_ROUTING_WRITES_ENABLED", config_env() == :test)

# LOGFLARE_CACHE_GOSSIP_ENABLED: Enable or disable cache gossip
default_cache_gossip_enabled = if config_env() == :test, do: "true", else: "false"

cache_gossip_enabled? =
  System.get_env("LOGFLARE_CACHE_GOSSIP_ENABLED", default_cache_gossip_enabled) == "true"

# LOGFLARE_CACHE_GOSSIP_RATIO: Ratio of nodes to gossip cache updates to
raw_cache_gossip_ratio = System.get_env("LOGFLARE_CACHE_GOSSIP_RATIO", "0.05")

cache_gossip_ratio =
  case Float.parse(raw_cache_gossip_ratio) do
    {ratio, ""} when ratio >= 0.0 and ratio <= 1.0 ->
      ratio

    _ ->
      raise ArgumentError,
            "Invalid LOGFLARE_CACHE_GOSSIP_RATIO: #{raw_cache_gossip_ratio}. Must be a float between 0 and 1."
  end

# LOGFLARE_CACHE_GOSSIP_MAX_NODES: Maximum number of nodes to gossip cache updates to
cache_gossip_max_nodes = Env.get_integer("LOGFLARE_CACHE_GOSSIP_MAX_NODES", 3)

if cache_gossip_max_nodes <= 0 do
  raise ArgumentError,
        "Invalid LOGFLARE_CACHE_GOSSIP_MAX_NODES: #{cache_gossip_max_nodes}. Must be a positive integer."
end

config :logflare, :context_cache_gossip, %{
  enabled: cache_gossip_enabled?,
  ratio: cache_gossip_ratio,
  max_nodes: cache_gossip_max_nodes
}

# LOGFLARE_READ_REPLICAS: PostgreSQL read replicas for selected cache queries.
# An empty list uses the primary database. Entries are bare host names, IP literals, or URIs
# whose omitted options inherit the primary.
# `auth=aws_iam&aws_region=REGION` enables AWS IAM authentication.
read_replicas =
  "LOGFLARE_READ_REPLICAS"
  |> System.get_env("")
  |> String.split(",", trim: true)
  |> Enum.map(&String.trim/1)
  |> Enum.reject(&(&1 == ""))
  |> Enum.uniq()
  |> Enum.map(&Logflare.Repo.Replicas.parse!/1)

config :logflare, :read_replicas, read_replicas

cache_buster_db_url_options =
  case "LOGFLARE_CACHE_BUSTER_DB_URL" |> System.get_env("") |> String.trim() do
    "" -> nil
    url -> Logflare.Repo.ConnectionOptions.parse_replication_url!(url)
  end

config :logflare, Logflare.ContextCache.CacheBuster, db_url_options: cache_buster_db_url_options

# LOGFLARE_PGLOGICAL_REPLICATE_DDL_COMMANDS_SETS: Comma-separated list of pglogical
# replication set names. When set to a non-empty value, Ecto migrations are routed
# through `pglogical.replicate_ddl_command/2` so DDL propagates to replicas subscribed
# to these replication sets. If unset or empty, migrations run directly against the
# primary repo, unchanged.
# Example: "my_set" or "my_set,other_set"
pglogical_replication_sets =
  "LOGFLARE_PGLOGICAL_REPLICATE_DDL_COMMANDS_SETS"
  |> System.get_env("")
  |> String.split(",", trim: true)
  |> Enum.map(&String.trim/1)
  |> Enum.reject(&(&1 == ""))
  |> Enum.uniq()

for set <- pglogical_replication_sets do
  if Regex.match?(~r/^[A-Za-z_][A-Za-z0-9_]*$/, set) do
    :ok
  else
    raise "LOGFLARE_PGLOGICAL_REPLICATE_DDL_COMMANDS_SETS contains an invalid replication set name: #{inspect(set)}"
  end
end

# pglogical resets search_path when applying replicated DDL, so the migration
# adaptor has to restore whatever DB_SCHEMA puts on the repo's connections.
# DB_SCHEMA is only inspected when pglogical DDL replication is enabled; without
# it, DB_SCHEMA keeps its existing pass-through behaviour (see :after_connect above).
# Validated as identifiers because DDL cannot use bind parameters.
pglogical_schema =
  if pglogical_replication_sets == [] do
    []
  else
    "DB_SCHEMA"
    |> System.get_env("public")
    |> Utils.Postgres.parse_identifier_list!()
  end

config :logflare, Logflare.Repo.Migrator,
  replication_sets: pglogical_replication_sets,
  search_path: Enum.join(pglogical_schema, ", ")

spool_mode_override =
  case System.get_env("SPOOL_MODE") do
    p when p in [nil, ""] ->
      []

    mode when mode in ["producer", "consumer", "both", "disable"] ->
      [mode: String.to_atom(mode)]

    other ->
      raise ArgumentError,
            "Invalid SPOOL_MODE=#{other}. Must be producer, consumer, both, or disable."
  end

spool_provider_override =
  case System.get_env("SPOOL_PROVIDER") do
    p when p in [nil, ""] ->
      []

    provider when provider in ["aws", "gcp"] ->
      [provider: String.to_atom(provider)]

    other ->
      raise ArgumentError, "Invalid SPOOL_PROVIDER=#{other}. Must be aws or gcp."
  end

# Which backend the spool DurableBuffer instance commits through — :wal
# (local disk, the default) or :mem (in-memory, never durable locally at
# all). Orthogonal to SPOOL_BLOCKING below: this picks where the buffer
# lives, not how long an ingest caller waits (see
# Logflare.Backends.spool_buffer/0).
spool_buffer_override =
  case System.get_env("SPOOL_BUFFER") do
    v when v in [nil, ""] ->
      []

    "wal" ->
      [buffer: :wal]

    "mem" ->
      [buffer: :mem]

    other ->
      raise ArgumentError, "Invalid SPOOL_BUFFER=#{other}. Must be wal or mem."
  end

# Blocks every ingest caller until its batch is actually committed
# (uploaded to GCS/S3, published to Pub-Sub/SQS) rather than just until
# it's durable in whichever buffer is active — see
# Logflare.Backends.spool_blocking_mode?/0. Off by default.
spool_blocking_override =
  case System.get_env("SPOOL_BLOCKING") do
    v when v in [nil, ""] -> []
    v -> [blocking: v == "true"]
  end

# In :both mode, spools every event regardless of source.enable_spooling.
# Off by default.
spool_force_spooling_override =
  case System.get_env("SPOOL_BOTH_MODE_FORCE_SPOOLING") do
    v when v in [nil, ""] -> []
    v -> [force_spooling: v == "true"]
  end

# Deletes each spool object from storage once its queue message is acked.
# On by default; set to "false" to leave cleanup to the bucket lifecycle rule.
spool_delete_on_ack_override =
  case System.get_env("SPOOL_DELETE_ON_ACK") do
    v when v in [nil, ""] ->
      []

    v when v in ["true", "false"] ->
      [delete_on_ack: v == "true"]

    other ->
      raise ArgumentError, "Invalid SPOOL_DELETE_ON_ACK=#{other}. Must be true or false."
  end

# Bounds for the background spool object deleter (see
# Logflare.Backends.Spool.ObjectDeleter): how many pending deletes are buffered
# before new ones are dropped, how many storage requests run at once, and how
# long each may take. Dropped deletes are left to the bucket lifecycle rule.
spool_delete_tuning_overrides =
  for {env, key} <- [
        {"SPOOL_DELETE_BUFFER_MAX", :delete_buffer_max},
        {"SPOOL_DELETE_CONCURRENCY", :delete_concurrency},
        {"SPOOL_DELETE_TIMEOUT_MS", :delete_timeout_ms}
      ],
      value = Env.get_integer(env),
      value != nil do
    if value <= 0,
      do: raise(ArgumentError, "Invalid #{env}=#{value}. Must be a positive integer.")

    {key, value}
  end

# How much accumulates before the spool's local commit tier flushes (see
# Logflare.Backends.Spool.DurableBuffer.Supervisor's max_batch_bytes,
# default 64KiB) — applies in both :wal and :mem buffer mode, since it
# governs DurableBuffer.Partition's own group-commit trigger rather than
# anything backend-specific.
spool_max_batch_bytes_override =
  case Env.get_integer("SPOOL_MAX_BATCH_BYTES") do
    nil ->
      []

    bytes when bytes > 0 ->
      [max_batch_bytes: bytes]

    bytes ->
      raise ArgumentError, "Invalid SPOOL_MAX_BATCH_BYTES=#{bytes}. Must be a positive integer."
  end

# Local disk directory for the producer's durable WAL segments (see
# Logflare.Backends.Spool.DurableBuffer.Backends.RotatingWal) — only used
# when SPOOL_BUFFER is :wal. Falls back to a tmp dir so a plain
# `mix phx.server` still boots with spool mode on, but that fallback is
# not durable across a real restart — set this explicitly wherever the
# WAL is meant to survive one.
spool_overrides =
  spool_mode_override ++
    spool_provider_override ++
    spool_buffer_override ++
    spool_blocking_override ++
    spool_force_spooling_override ++
    spool_delete_on_ack_override ++
    spool_delete_tuning_overrides ++
    spool_max_batch_bytes_override ++
    if((q = System.get_env("SPOOL_QUEUE_NAME")) && q != "", do: [queue_name: q], else: []) ++
    if((t = System.get_env("SPOOL_PUBSUB_TOPIC")) && t != "", do: [pubsub_topic: t], else: []) ++
    if((b = System.get_env("SPOOL_BUCKET")) && b != "", do: [bucket: b], else: []) ++
    if (w = System.get_env("SPOOL_WAL_DIR")) && w != "", do: [wal_dir: w], else: []

if spool_overrides != [] do
  config :logflare,
         :spool,
         Keyword.merge(Application.get_env(:logflare, :spool, []), spool_overrides)
end

for {env, key} <- [
      {"LOGFLARE_SHUTDOWN_DRAIN_TIMEOUT_MS", :shutdown_drain_timeout_ms},
      {"LOGFLARE_SHUTDOWN_WITHDRAWAL_TIMEOUT_MS", :sigterm_shutdown_grace_period_ms},
      {"LOGFLARE_SHUTDOWN_REQUEST_TIMEOUT_MS", :shutdown_request_timeout_ms},
      {"LOGFLARE_SHUTDOWN_TIMEOUT_MS", :shutdown_timeout_ms}
    ],
    value = System.get_env(env),
    value not in [nil, ""] do
  config :logflare, [{key, Utils.parse_non_neg_integer!(value)}]
end

if groups = System.get_env("LOGFLARE_SCALE_TO_ZERO_ADAPTORS") do
  allowed = %{"webhook" => :webhook, "http_based" => :http_based}

  adaptors =
    groups
    |> String.split(",")
    |> Enum.map(&String.trim/1)
    |> Enum.reject(&(&1 == ""))
    |> Enum.map(fn group ->
      Map.get(allowed, group) || raise "unknown LOGFLARE_SCALE_TO_ZERO_ADAPTORS value: #{group}"
    end)

  config :logflare, :scale_to_zero_adaptors, adaptors
end

if idle_ms = System.get_env("LOGFLARE_SCALE_TO_ZERO_IDLE_MS") do
  config :logflare, :scale_to_zero_idle_ms, Env.parse_scale_to_zero_idle_ms!(idle_ms)
end

spool_ack_stale? =
  case System.get_env("SPOOL_ACK_STALE") do
    v when v in [nil, ""] -> true
    v -> String.downcase(v) == "true"
  end

config :logflare, Logflare.Backends.Spool.SpoolAck, ack_stale: spool_ack_stale?

if region = Env.aws_region(System.get_env()) do
  config :ex_aws, region: region
end
