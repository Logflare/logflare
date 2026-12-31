defmodule Logflare.SingleTenant do
  @moduledoc """
  Handles single tenant-related logic
  """
  alias Logflare.Users
  alias Logflare.Billing
  alias Logflare.Billing.Plan
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.Sources.Source
  alias Logflare.Sources
  alias Logflare.Endpoints
  alias Logflare.Sources.Source.Supervisor
  alias Logflare.Sources.Source.BigQuery.Schema
  alias Logflare.LogEvent
  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.EndpointUtils
  alias Logflare.Backends.Backend
  alias Logflare.User
  alias Logflare.Auth
  alias Logflare.OauthAccessTokens.OauthAccessToken
  alias Logflare.Repo
  alias Logflare.SourceSchemas
  require Logger

  @single_tenant_clickhouse_backend_id 0

  @user_attrs %{
    name: "default",
    email: "default@logflare.app",
    email_preferred: "default@logflare.app",
    provider: "default",
    token: Ecto.UUID.generate(),
    provider_uid: "default",
    endpoints_beta: true
  }
  @plan_attrs %{
    name: "Enterprise",
    period: "year",
    price: 20_000,
    limit_sources: 500,
    limit_rate_limit: 500_000,
    limit_alert_freq: 1_000,
    limit_source_rate_limit: 100_000,
    limit_saved_search_limit: 1,
    limit_team_users_limit: 2,
    limit_source_fields_limit: 500,
    limit_source_ttl: 5_184_000_000,
    type: "standard"
  }

  @source_names [
    "cloudflare.logs.prod",
    "postgres.logs",
    "deno-relay-logs",
    "deno-subhosting-events",
    "gotrue.logs.prod",
    "realtime.logs.prod",
    "storage.logs.prod.2",
    "postgREST.logs.prod",
    "pgbouncer.logs.prod"
  ]

  @type backend_type :: :bigquery | :clickhouse | :postgres

  defp endpoint_params do
    [
      %{
        name: "logs.all",
        query:
          Application.app_dir(:logflare, "priv/supabase/endpoints/logs.all.sql") |> File.read!(),
        sandboxable: true,
        max_limit: 1000,
        language: :bq_sql,
        enable_auth: true,
        cache_duration_seconds: 0
      },
      %{
        name: "usage.api-counts",
        query:
          Application.app_dir(:logflare, "priv/supabase/endpoints/usage.api-counts.sql")
          |> File.read!(),
        sandboxable: true,
        max_limit: 1000,
        language: :bq_sql,
        enable_auth: true,
        cache_duration_seconds: 900,
        proactive_requerying_seconds: 300
      }
    ]
  end

  @doc """
  Retrieves the default user
  """
  def get_default_user do
    Users.get_by(provider_uid: "default", provider: "default")
  end

  @doc """
  Retrieves the default plan
  """
  @spec get_default_plan() :: Plan.t() | nil
  def get_default_plan do
    Billing.list_plans()
    |> Enum.find(fn plan -> plan.name == "Enterprise" end)
  end

  @doc """
  Retrieves the default backend

  TODO: add support for bigquery v2 adaptor
  """
  @spec get_default_backend() :: Backend.t()
  def get_default_backend do
    get_default_user()
    |> Backends.get_default_backend()
  end

  @doc """
  Builds the synthetic backend when ClickHouse is selected in single-tenant mode.

  Uses the supplied user's ID, looking up the default user only when omitted.
  Returns nil when ClickHouse is not selected or the user is nil.

  Backend ID `0` is reserved for this synthetic backend and identifies its
  consolidated pipeline and ingestion queues. The backend is not persisted.
  """
  @spec get_default_clickhouse_backend(User.t() | nil) :: Backend.t() | nil
  @spec get_default_clickhouse_backend() :: Backend.t() | nil
  def get_default_clickhouse_backend do
    if clickhouse_backend?(), do: get_default_clickhouse_backend(get_default_user())
  end

  def get_default_clickhouse_backend(nil), do: nil

  def get_default_clickhouse_backend(%User{id: user_id}) do
    if clickhouse_backend?() do
      %Backend{
        id: @single_tenant_clickhouse_backend_id,
        type: :clickhouse,
        config: Enum.into(clickhouse_backend_adapter_opts(), %{username: nil, password: nil}),
        user_id: user_id,
        name: "Default ClickHouse backend",
        consolidated_ingest?: true
      }
    end
  end

  @doc """
  Creates an enterprise user
  """
  @spec create_default_user() :: {:ok, User.t()} | {:error, :already_created}
  def create_default_user do
    attrs = Map.put(@user_attrs, :api_key, Application.get_env(:logflare, :public_access_token))

    case Users.insert_user(attrs) do
      {:ok, _} = result ->
        result

      {:error, %Ecto.Changeset{errors: [email: {_, [{:constraint, :unique} | _]}]}} ->
        {:error, :already_created}
    end
  end

  @doc "Ensures the selected single-tenant ClickHouse pipeline is running"
  @spec ensure_default_backend() :: :ok
  def ensure_default_backend do
    if clickhouse_backend?() do
      get_default_backend()
      |> Backends.maybe_restart_consolidated_pipeline()
    end

    :ok
  end

  @public_env_var "LOGFLARE_PUBLIC_ACCESS_TOKEN"
  @private_env_var "LOGFLARE_PRIVATE_ACCESS_TOKEN"
  @env_vars [@public_env_var, @private_env_var]

  @doc """
  Makes the configured access tokens the active ones for the default user.

  When a configured value changes, the token it replaces is revoked, and the user's account API key
  follows the public token. An API key that was reset from the account page is kept, and so is the
  revocation of a token that is still configured.
  """
  @spec create_access_tokens() :: {:ok, [OauthAccessToken.t()]}
  def create_access_tokens do
    user = get_default_user()

    configured =
      for {env_var, scope, key} <- [
            {@public_env_var, "public", :public_access_token},
            {@private_env_var, "private", :private_access_token}
          ],
          value = Application.get_env(:logflare, key),
          do: {env_var, scope, value}

    replaced = revoke_replaced_tokens(user, configured)

    for {env_var, scope, value} <- configured do
      attrs = %{token: value, scopes: scope, description: env_var}
      {:ok, _token} = ensure_access_token(user, attrs, env_var in replaced)
    end

    :ok = update_api_key(user, Application.get_env(:logflare, :public_access_token))

    {:ok, Auth.list_valid_access_tokens(user)}
  end

  @spec revoke_replaced_tokens(User.t(), [{String.t(), String.t(), String.t()}]) :: [String.t()]
  defp revoke_replaced_tokens(user, configured) do
    values = Map.new(configured, fn {env_var, _scope, value} -> {env_var, value} end)

    for %{description: env_var} = token <- Auth.list_valid_access_tokens(user),
        is_map_key(values, env_var) and values[env_var] != token.token do
      :ok = Auth.revoke_access_token(token)
      env_var
    end
  end

  # Token values are unique, so returning to an earlier value reuses its row.
  @spec ensure_access_token(User.t(), map(), boolean()) ::
          {:ok, OauthAccessToken.t()} | {:error, Ecto.Changeset.t()}
  defp ensure_access_token(user, attrs, replaced?) do
    case Auth.get_access_token(user, attrs.token) do
      nil ->
        Auth.create_access_token_with_token(user, attrs)

      %{description: description} = token when replaced? and description in @env_vars ->
        token
        |> Ecto.Changeset.change(
          scopes: attrs.scopes,
          description: attrs.description,
          revoked_at: nil
        )
        |> Repo.update()

      token ->
        {:ok, token}
    end
  end

  # The API key starts out as the public token's value, so it is replaced once that value is no
  # longer the configured one or its token was revoked.
  @spec update_api_key(User.t(), String.t() | nil) :: :ok
  defp update_api_key(%User{api_key: api_key} = user, public) do
    api_key_token = Auth.get_access_token(user, api_key)
    public_active? = public != nil and Auth.get_valid_access_token(user, public) != nil

    cond do
      is_nil(api_key_token) or api_key_token.description not in @env_vars -> :ok
      is_nil(public) and is_nil(api_key_token.revoked_at) -> :ok
      api_key == public and public_active? -> :ok
      public_active? -> put_api_key(user, public)
      true -> put_api_key(user, Base.url_encode64(:crypto.strong_rand_bytes(24)))
    end
  end

  @spec put_api_key(User.t(), String.t()) :: :ok
  defp put_api_key(user, api_key) do
    {:ok, _user} = Users.update_user_all_fields(user, %{api_key: api_key})
    :ok
  end

  @doc """
  Creates a default enterprise plan for single tenant
  """
  @spec create_default_plan() :: {:ok, Plan.t()} | {:error, :already_created}
  def create_default_plan do
    plans = Enum.filter(Billing.list_plans(), fn plan -> plan.name == "Enterprise" end)

    case plans do
      [plan] ->
        # maybe update if stored values are different
        keys = Map.keys(@plan_attrs)
        attrs = Map.take(plan, keys)

        if attrs != @plan_attrs do
          Billing.update_plan(plan, @plan_attrs)
        else
          {:error, :already_created}
        end

      # multiple plans
      [_ | _] ->
        keys = Map.keys(@plan_attrs)

        to_keep =
          Enum.find(plans, fn plan ->
            attrs = Map.take(plan, keys)
            attrs == @plan_attrs
          end)

        if to_keep do
          # delete all except the correct one
          plans
          |> Enum.filter(fn plan -> plan.id != to_keep.id end)
          |> Enum.each(&Billing.delete_plan/1)

          {:ok, to_keep}
        else
          # take the first one and update it, delete the rest
          [to_keep_and_update | other_plans] = plans
          {:ok, updated} = Billing.update_plan(to_keep_and_update, @plan_attrs)

          Enum.each(other_plans, &Billing.delete_plan/1)

          {:ok, updated}
        end

      [] ->
        Billing.create_plan(@plan_attrs)
    end
  end

  @doc """
  Inserts a preset number of supabase sources, and ensures that the supervision trees are started and ready for ingestion.
  """
  @spec create_supabase_sources() :: {:ok, [Source.t()]}
  def create_supabase_sources do
    user = get_default_user()
    count = Sources.count_sources_by_user(user)

    if count == 0 do
      sources =
        for name <- @source_names do
          # creating a source will automatically start the source's SourceSup process
          {:ok, source} = Sources.create_source(%{name: name}, user)

          source
        end

      {:ok, sources}
    else
      {:error, :already_created}
    end
  end

  @doc """
  Starts supabase sources if present.
  Note: not tested as `Logflare.Sources.Source.Supervisor` is a pain to mock.
  TODO: add testing for v2
  """
  @spec ensure_supabase_sources_started() :: :ok
  def ensure_supabase_sources_started do
    user = get_default_user()

    if user do
      user
      |> Sources.list_sources_by_user()
      |> Enum.each(&start_supabase_source/1)
    end

    :ok
  end

  defp start_supabase_source(source) do
    if bigquery_backend?() do
      Supervisor.ensure_started(source)
    else
      Backends.start_source_sup(source)
    end
  end

  @doc """
  Inserts supabase endpoints via SQL files under priv/supabase.any()
  These SQL scripts are directly exported from logflare prod.
  """
  @spec create_supabase_endpoints() :: {:ok, [EndpointQuery.t()]}
  def create_supabase_endpoints do
    user = get_default_user()
    count = Endpoints.count_endpoints_by_user(user)

    if count == 0 do
      endpoints =
        for params <- endpoint_params() do
          {:ok, endpoint} = Endpoints.create_query(user, params, user)
          endpoint
        end

      {:ok, endpoints}
    else
      {:error, :already_created}
    end
  end

  @doc "Returns true if single tenant flag is set via config"
  @spec single_tenant? :: boolean()
  def single_tenant?, do: !!Application.get_env(:logflare, :single_tenant)

  @doc "Builds ClickHouse adapter configuration from a connection URL"
  @spec clickhouse_backend_adapter_opts_from_url!(String.t()) :: keyword()
  def clickhouse_backend_adapter_opts_from_url!(url) when is_binary(url) do
    uri = parse_clickhouse_backend_url!(url)
    {username, password} = clickhouse_credentials(uri)
    {_, _, port} = EndpointUtils.origin(url, nil)

    sanitized_url =
      uri
      |> Map.merge(%{userinfo: nil, path: nil, query: nil, fragment: nil, port: port})
      |> URI.to_string()

    [
      url: sanitized_url,
      username: username,
      password: password,
      database: clickhouse_database(uri),
      port: port
    ]
    |> Enum.reject(fn {_key, value} -> is_nil(value) end)
  end

  @doc "Returns true if supabase mode flag is set via config and if is single tenant"
  @spec supabase_mode? :: boolean()
  def supabase_mode?, do: !!Application.get_env(:logflare, :supabase_mode) and single_tenant?()

  @doc "Returns PostgreSQL backend adapter configuration in single-tenant mode"
  @spec postgres_backend_adapter_opts :: keyword() | nil
  def postgres_backend_adapter_opts do
    if single_tenant?() do
      Application.get_env(:logflare, :postgres_backend_adapter)
    end
  end

  @doc "Returns ClickHouse backend adapter configuration when selected in single-tenant mode"
  @spec clickhouse_backend_adapter_opts :: keyword() | nil
  def clickhouse_backend_adapter_opts do
    if clickhouse_backend?() do
      Application.get_env(:logflare, :clickhouse_backend_adapter)
    end
  end

  @doc """
  Adds ingestion samples for the default user's seeded supabase sources, so that schema is built and stored correctly.
  Sources outside the seeded set are skipped.
  """
  @spec update_supabase_source_schemas :: nil
  def update_supabase_source_schemas do
    if supabase_mode?() do
      {seeded, skipped} =
        get_default_user()
        |> Sources.list_sources_by_user()
        |> Enum.split_with(&(&1.name in @source_names))

      log_skipped_sources(skipped)

      seeded
      |> Enum.map(&async_update_source_schema/1)
      |> Task.await_many()
    end
  end

  @spec log_skipped_sources([Source.t()]) :: :ok
  defp log_skipped_sources([]), do: :ok

  defp log_skipped_sources(sources) do
    Logger.info(
      "Skipping schema samples for sources outside the seeded set: #{inspect(Enum.map(sources, & &1.name))}"
    )
  end

  defp async_update_source_schema(source) do
    Task.async(fn -> update_source_schema(source) end)
  end

  defp update_source_schema(source) do
    source = Sources.refresh_source_metrics_for_ingest(source)
    Logger.info("Updating schemas for #{source.name}")
    event = read_ingest_sample_json(source.name)

    log_event =
      event
      |> LogEvent.make(%{source: source})
      |> LogEvent.apply_copy_fields(source)
      |> LogEvent.transform(source, nil)

    source
    |> Backends.via_source(Schema)
    |> Schema.update(log_event, source)
  end

  @doc """
  Returns the status of supabase mode setup process.
  Possible statuses: :ok, nil
  """
  @spec supabase_mode_status :: %{atom() => :ok | nil}
  def supabase_mode_status do
    default_plan = get_default_plan()
    default_user = if default_plan, do: get_default_user()
    seed_user = if default_user, do: :ok
    seed_plan = if default_plan, do: :ok

    seed_sources =
      if default_user && not Enum.empty?(Sources.list_sources_by_user(default_user)) do
        :ok
      end

    seed_endpoints =
      if default_user && not Enum.empty?(Endpoints.list_endpoints_by(user_id: default_user.id)) do
        :ok
      end

    source_schemas_updated =
      cond do
        not bigquery_backend?() -> :ok
        # for mocking, use full qualified function name
        __MODULE__.supabase_mode_source_schemas_updated?() -> :ok
        true -> nil
      end

    %{
      seed_user: seed_user,
      seed_plan: seed_plan,
      seed_sources: seed_sources,
      seed_endpoints: seed_endpoints,
      source_schemas_updated: source_schemas_updated
    }
  end

  @doc """
  Returns the selected single-tenant backend type.
  """
  @spec backend_type :: backend_type()
  def backend_type do
    Application.fetch_env!(:logflare, :single_tenant_backend)
  end

  @doc "Returns true if BigQuery is selected in single-tenant mode"
  @spec bigquery_backend? :: boolean()
  def bigquery_backend?, do: selected_backend?(:bigquery)

  @doc "Returns true if PostgreSQL is selected in single-tenant mode"
  @spec postgres_backend? :: boolean()
  def postgres_backend?, do: selected_backend?(:postgres)

  @doc "Returns true if ClickHouse is selected in single-tenant mode"
  @spec clickhouse_backend? :: boolean()
  def clickhouse_backend?, do: selected_backend?(:clickhouse)

  @doc "Whether PostgreSQL backends accept BigQuery SQL, translated before it runs."
  @spec bigquery_sql_on_postgres?() :: boolean()
  def bigquery_sql_on_postgres?, do: supabase_mode?() and postgres_backend?()

  @doc "Returns whether this is the default backend in a single-tenant ClickHouse mode."
  @spec default_clickhouse_backend?(Backend.t()) :: boolean()
  def default_clickhouse_backend?(%Backend{
        id: @single_tenant_clickhouse_backend_id,
        type: :clickhouse
      }),
      do: clickhouse_backend?()

  def default_clickhouse_backend?(%Backend{}), do: false

  def supabase_mode_source_schemas_updated? do
    user = get_default_user()

    if user do
      sources = Sources.list_sources_by_user(user)

      checks =
        for source <- sources,
            source.name in @source_names,
            source_schema = SourceSchemas.Cache.get_source_schema_by(source_id: source.id),
            source_schema != nil do
          length(source_schema.bigquery_schema.fields) > 3
        end

      !!Enum.empty?(checks) and !!Enum.empty?(sources) and Enum.all?(checks)
    else
      false
    end
  end

  # Read a source ingest sample json file
  defp read_ingest_sample_json(source_name) do
    Application.app_dir(:logflare, "priv/supabase/ingest_samples/#{source_name}.json")
    |> File.read!()
    |> Jason.decode!()
  end

  defp parse_clickhouse_backend_url!(url) do
    case URI.parse(url) do
      %URI{host: host} = uri when host not in [nil, ""] -> uri
      %URI{} -> raise "CLICKHOUSE_BACKEND_URL must include a hostname"
    end
  end

  defp clickhouse_database(%URI{path: path}) when path in [nil, "", "/"], do: "default"

  defp clickhouse_database(%URI{path: path}) do
    path
    |> String.trim_leading("/")
    |> URI.decode()
  end

  defp clickhouse_credentials(%URI{userinfo: nil}), do: {nil, nil}

  defp clickhouse_credentials(%URI{userinfo: userinfo}) do
    case String.split(userinfo, ":", parts: 2) do
      [username, password] -> {URI.decode(username), URI.decode(password)}
      [username] -> {URI.decode(username), nil}
    end
  end

  defp selected_backend?(backend_type) do
    single_tenant?() and backend_type() == backend_type
  end
end
