defmodule Logflare.Endpoints do
  @moduledoc false

  import Ecto.Query
  import Logflare.Utils.Guards

  require Logger

  alias Logflare.Alerting
  alias Logflare.Alerting.AlertQuery
  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ReadClusterOverrides
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Backends.Backend
  alias Logflare.Backends.QueryError
  alias Logflare.ContextCache
  alias Logflare.Endpoints.Cache
  alias Logflare.Endpoints.ClickHouseSettings
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.Endpoints.FilesystemCachePolicy
  alias Logflare.Endpoints.PiiRedactor
  alias Logflare.Endpoints.Resolver
  alias Logflare.Endpoints.ResultsCache
  alias Logflare.Lql
  alias Logflare.Lql.Rules
  alias Logflare.Lql.Rules.FromRule
  alias Logflare.ManagedBy
  alias Logflare.OauthAccessTokens.OauthAccessToken
  alias Logflare.QueryContext
  alias Logflare.Repo
  alias Logflare.SingleTenant
  alias Logflare.Sql
  alias Logflare.Teams
  alias Logflare.TeamUsers
  alias Logflare.TeamUsers.TeamUser
  alias Logflare.User
  alias Logflare.Users
  alias Logflare.Utils
  alias Logflare.Utils.LoggerMetadata
  alias PaperTrail.Version

  @endpoint_version_label "endpoint_version"
  @valid_sql_languages ~w(bq_sql ch_sql pg_sql)a

  @typep language :: :bq_sql | :ch_sql | :pg_sql | :lql
  @typep origin :: User.t() | TeamUser.t() | OauthAccessToken.t()
  @typep route_snapshot :: {integer() | nil, language(), String.t() | nil, String.t() | nil}
  @typep run_query_return ::
           {:ok, %{required(:rows) => [term()], optional(atom()) => any()}}
           | {:error,
              String.t()
              | QueryError.t()
              | FilesystemCachePolicy.error()
              | :sandboxing_disabled
              | {:stale_route, route_snapshot()}
              | Cache.policy_error()}

  @typep query_route :: %{
           backend: Backend.t() | nil,
           effective_label: String.t() | nil,
           rule_index: pos_integer() | nil
         }
  @typep query_route_result :: {:ok, query_route()} | {:error, term()}

  @typep cache_error :: %{required(String.t()) => term()}
  @typep cached_query_return :: run_query_return() | {:error, cache_error()}

  defguardp is_integer_or_string(value) when is_integer(value) or is_non_empty_binary(value)

  @spec count_endpoints_by_user(User.t()) :: integer()
  def count_endpoints_by_user(%User{id: user_id}), do: count_endpoints_by_user(user_id)

  @spec count_endpoints_by_user(user_id :: integer()) :: integer()
  def count_endpoints_by_user(user_id) when is_integer(user_id) do
    q = from(s in EndpointQuery, where: s.user_id == ^user_id)
    Repo.aggregate(q, :count)
  end

  @spec list_endpoints_by(Keyword.t()) :: [EndpointQuery.t()] | []
  def list_endpoints_by(kw) when is_list(kw) do
    q = from(e in EndpointQuery)

    Enum.reduce(kw, q, fn {k, v}, q ->
      case k do
        :name -> where(q, [e], e.name == ^v)
        :id -> where(q, [e], e.id == ^v)
        :user_id -> where(q, [e], e.user_id == ^v)
      end
    end)
    |> Repo.all()
  end

  @spec list_query_names(pos_integer()) :: [
          %{id: pos_integer(), name: String.t(), language: atom(), kind: String.t()}
        ]
  def list_query_names(user_id) when is_integer(user_id) do
    alerts =
      from(a in AlertQuery,
        where: a.user_id == ^user_id,
        select: %{id: a.id, name: a.name, language: a.language, kind: type(^"alert", :string)}
      )

    from(e in EndpointQuery,
      where: e.user_id == ^user_id,
      select: %{id: e.id, name: e.name, language: e.language, kind: type(^"endpoint", :string)},
      union_all: ^alerts
    )
    |> Repo.all()
  end

  @doc """
  Lists all endpoints a user has access to, including where the user is a team member.
  """
  @spec list_endpoints_by_user_access(User.t()) :: [EndpointQuery.t()]
  def list_endpoints_by_user_access(%User{} = user) do
    EndpointQuery
    |> Teams.filter_by_user_access(user)
    |> Repo.all()
  end

  @doc """
  Gets an endpoint query that the user has access to.
  Returns the endpoint query if the user owns it or is a team member, otherwise returns nil.
  """
  @spec get_endpoint_query_by_user_access(
          User.t() | TeamUser.t(),
          integer() | String.t() | keyword()
        ) :: EndpointQuery.t() | nil
  def get_endpoint_query_by_user_access(user_or_team_user, id)
      when is_integer(id) or is_binary(id) do
    get_endpoint_query_by_user_access(user_or_team_user, id: id)
  end

  def get_endpoint_query_by_user_access(user_or_team_user, filters) when is_list(filters) do
    EndpointQuery
    |> Teams.filter_by_user_access(user_or_team_user)
    |> where([query], ^filters)
    |> Repo.one()
  end

  @doc """
  Retrieves an endpoint `EndpointQuery`
  """
  @spec get_endpoint_query(query_id :: integer() | String.t()) :: EndpointQuery.t() | nil
  def get_endpoint_query(query_id) when is_integer_or_string(query_id),
    do: Repo.get(EndpointQuery, query_id)

  @spec get_endpoint_query_at_version(EndpointQuery.t() | integer() | String.t(), integer()) ::
          {:ok, EndpointQuery.t()}
          | {:error, :invalid_version | :version_not_found | String.t() | :database_unavailable}
  def get_endpoint_query_at_version(%EndpointQuery{} = endpoint, version_number)
      when is_integer(version_number) and version_number > 0 do
    case get_endpoint_query_version(endpoint.id, version_number) do
      %Version{} = version ->
        with %EndpointQuery{} = query <- endpoint_from_version(endpoint, version, version_number) do
          {:ok, query}
        end

      nil ->
        {:error, :version_not_found}
    end
  end

  def get_endpoint_query_at_version(%EndpointQuery{}, _version_number),
    do: {:error, :invalid_version}

  def get_endpoint_query_at_version(nil, _version_number), do: {:error, :version_not_found}

  def get_endpoint_query_at_version(query_id, version_number)
      when is_integer_or_string(query_id) do
    query_id
    |> get_endpoint_query()
    |> get_endpoint_query_at_version(version_number)
  end

  @doc """
  Retrieves a mapped endpoint `EndpointQuery` by token
  """
  @spec get_mapped_query_by_token(token :: String.t()) ::
          EndpointQuery.t() | nil | {:error, String.t() | :database_unavailable}
  def get_mapped_query_by_token(token) when is_non_empty_binary(token) do
    with %EndpointQuery{} = query <- get_query_with_user_by_token(token) do
      EndpointQuery.map_query_sources(query)
    end
  end

  @spec get_query_with_user_by_token(String.t()) :: EndpointQuery.t() | nil
  def get_query_with_user_by_token(token) when is_non_empty_binary(token) do
    get_by(token: token)
    |> Repo.preload(:user)
  end

  @doc """
  Puts the `:query` key of the `EndpointQuery` with the latest source mappings.
  This ensure that the query will have the latest source names (assuming a name change)
  """
  @spec map_query_sources(EndpointQuery.t() | nil) ::
          EndpointQuery.t() | nil | {:error, String.t() | :database_unavailable}
  def map_query_sources(nil), do: nil
  def map_query_sources(%EndpointQuery{} = query), do: EndpointQuery.map_query_sources(query)

  @spec get_by(Keyword.t()) :: EndpointQuery.t() | nil
  def get_by(kw), do: Repo.get_by(EndpointQuery, kw)

  @doc false
  @spec snapshot_backend_type(EndpointQuery.t() | {:error, :database_unavailable} | nil) ::
          EndpointQuery.t() | {:error, :database_unavailable} | nil
  def snapshot_backend_type(%EndpointQuery{backend_id: id} = query) when is_integer(id),
    do: %{query | backend_type_snapshot: QueryContext.backend_type_snapshot(id)}

  def snapshot_backend_type(query), do: query

  @spec create_query(User.t(), map(), origin()) :: {:ok, EndpointQuery.t()} | {:error, any()}
  def create_query(%User{} = user, params, origin) when is_map(params) do
    changeset =
      user
      |> Ecto.build_assoc(:endpoint_queries)
      |> Repo.preload(:user)
      |> EndpointQuery.update_by_user_changeset(params)

    opts = paper_trail_opts(changeset, origin, 1)

    changeset
    |> PaperTrail.insert(opts)
    |> case do
      {:ok, %{model: endpoint}} -> {:ok, endpoint}
      {:error, reason} -> {:error, reason}
    end
  end

  @spec enforced_settings_admin?(User.t() | TeamUser.t()) :: boolean()
  def enforced_settings_admin?(actor) do
    Repo.with_primary(fn -> match?({:ok, %User{}}, authorize_settings_admin(actor)) end)
  end

  @doc """
  Configure ClickHouse resource limits from an internal operator context.
  Only persisted admin User accounts are authorized, not TeamUser actors.
  This field is intentionally not cast by user-facing endpoint changesets.
  With `:replace_keys`, those keys are cleared before merging the supplied settings
  into current policy under the endpoint row lock. Otherwise, the entire policy is replaced.
  """
  @spec configure_enforced_clickhouse_settings(
          User.t() | TeamUser.t(),
          EndpointQuery.t(),
          map(),
          keyword()
        ) :: {:ok, EndpointQuery.t()} | {:error, term()}
  def configure_enforced_clickhouse_settings(actor, %EndpointQuery{id: id}, settings, opts \\ []) do
    Repo.with_primary(fn -> persist_endpoint_settings(actor, id, settings, opts) end)
    |> case do
      {:ok, %{model: updated}} ->
        ContextCache.bust_keys([{__MODULE__, updated.id}])

        policy_status = Cache.invalidate_endpoint_policy_cluster(updated.id)

        results_status =
          maybe_kill_endpoint_caches(updated, %{enforced_clickhouse_settings: settings})

        case {policy_status, results_status} do
          {:ok, :ok} -> {:ok, updated}
          _failure -> {:error, {:settings_saved, updated, :cache_invalidation_failed}}
        end

      error ->
        error
    end
  end

  @spec persist_endpoint_settings(User.t() | TeamUser.t(), integer(), map(), keyword()) ::
          {:ok, map()} | {:error, term()}
  defp persist_endpoint_settings(actor, id, settings, opts) do
    Repo.transact(fn ->
      with {:ok, admin} <- authorize_settings_admin(actor),
           %EndpointQuery{} = query <-
             Repo.one(from(query in EndpointQuery, where: query.id == ^id, lock: "FOR UPDATE")),
           settings =
             replace_endpoint_settings(query.enforced_clickhouse_settings, settings, opts),
           :ok <- require_clickhouse_endpoint(query, settings),
           {:ok, settings} <- ClickHouseSettings.normalize(settings) do
        opts = [
          origin: admin.email,
          meta: %{
            kind: "endpoint_policy",
            operator_id: admin.id,
            previous_settings: query.enforced_clickhouse_settings,
            settings: settings
          }
        ]

        query
        |> Ecto.Changeset.change(enforced_clickhouse_settings: settings)
        |> PaperTrail.update(opts)
      else
        nil -> {:error, :not_found}
        error -> error
      end
    end)
  end

  @spec replace_endpoint_settings(map(), term(), keyword()) :: term()
  defp replace_endpoint_settings(current, settings, opts) when is_map(settings) do
    case Keyword.fetch(opts, :replace_keys) do
      {:ok, keys} -> Map.merge(Map.drop(current, keys), settings)
      :error -> settings
    end
  end

  defp replace_endpoint_settings(_current, settings, _opts), do: settings

  @spec authorize_settings_admin(User.t() | TeamUser.t()) ::
          {:ok, User.t()} | {:error, :forbidden}
  defp authorize_settings_admin(%User{id: id}) do
    case Repo.get(User, id) do
      %User{admin: true} = admin -> {:ok, admin}
      _ -> {:error, :forbidden}
    end
  end

  defp authorize_settings_admin(_actor), do: {:error, :forbidden}

  @spec require_clickhouse_endpoint(EndpointQuery.t(), map()) ::
          :ok | {:error, :not_clickhouse_endpoint}
  defp require_clickhouse_endpoint(_query, settings) when settings == %{}, do: :ok

  defp require_clickhouse_endpoint(%EndpointQuery{language: :ch_sql} = query, _settings),
    do: require_clickhouse_backend(query)

  defp require_clickhouse_endpoint(_query, _settings), do: {:error, :not_clickhouse_endpoint}

  @spec require_clickhouse_backend(EndpointQuery.t()) :: :ok | {:error, :not_clickhouse_endpoint}
  defp require_clickhouse_backend(%EndpointQuery{backend_id: nil}), do: :ok

  defp require_clickhouse_backend(%EndpointQuery{backend_id: backend_id}) do
    case Backends.get_backend(backend_id) do
      %Backend{type: :clickhouse} -> :ok
      _ -> {:error, :not_clickhouse_endpoint}
    end
  end

  @doc "returns an ecto changeset for changing an endpoint."
  @spec change_query(EndpointQuery.t(), map()) :: Ecto.Changeset.t()
  def change_query(%EndpointQuery{} = query, attrs \\ %{}) do
    query
    |> Repo.preload(:user)
    |> EndpointQuery.update_by_user_changeset(attrs)
  end

  @doc """
  Updates an endpoint under a row lock and records a version.

  Pass `guard_managed: true` from the web UI. The update then checks `managed_by` on the
  locked row and returns `{:error, {:managed, lock}}` when an IaC tool manages the endpoint.
  The management API does not pass it, so it can always write.
  """
  @spec update_query(User.t() | TeamUser.t(), EndpointQuery.t(), map(), origin(), keyword()) ::
          {:ok, EndpointQuery.t()}
          | {:error,
             Ecto.Changeset.t()
             | {:saved, EndpointQuery.t(), :cache_invalidation_failed}
             | {:managed, ManagedBy.lock()}}
  def update_query(user_or_team_user, %EndpointQuery{} = query, params, origin, opts \\ [])
      when is_map(params) do
    Repo.transact(fn ->
      with {:ok, query} <- authorize_update(user_or_team_user, query, params),
           query = lock_endpoint_query(query),
           :ok <- ManagedBy.guard_loaded(query, opts),
           changeset = EndpointQuery.update_by_user_changeset(query, params),
           version_opts =
             paper_trail_opts(changeset, origin, next_endpoint_version_number(query.id)),
           {:ok, %{model: updated_query}} <- PaperTrail.update(changeset, version_opts) do
        {:ok, {updated_query, changeset.changes}}
      end
    end)
    |> case do
      {:ok, {updated_query, changes}} ->
        ContextCache.bust_keys([{__MODULE__, updated_query.id}])

        case maybe_kill_endpoint_caches(updated_query, changes) do
          :ok -> {:ok, updated_query}
          {:error, reason} -> {:error, {:saved, updated_query, reason}}
        end

      {:error, changeset} ->
        {:error, changeset}
    end
  end

  @doc """
  Restores an older version of an endpoint through `update_query/5`. Takes the same
  `guard_managed` option.
  """
  @spec restore_query_version(
          User.t() | TeamUser.t(),
          EndpointQuery.t(),
          integer(),
          origin(),
          keyword()
        ) ::
          {:ok, EndpointQuery.t(), integer()}
          | {:error,
             Ecto.Changeset.t()
             | {:saved, EndpointQuery.t(), :cache_invalidation_failed}
             | {:managed, ManagedBy.lock()}}
  def restore_query_version(
        user_or_team_user,
        %EndpointQuery{id: endpoint_id} = query,
        version_number,
        origin,
        opts \\ []
      )
      when is_integer(version_number) do
    with {:version, %Version{id: version_id, meta: meta}} <-
           {:version, get_endpoint_query_version(endpoint_id, version_number)},
         {:restorable, true} <-
           {:restorable, version_id != current_endpoint_version_id(endpoint_id)},
         {:snapshot, snapshot} when is_map(snapshot) and map_size(snapshot) > 0 <-
           {:snapshot, endpoint_snapshot(meta)},
         attrs = EndpointQuery.version_snapshot_attrs(snapshot),
         {:ok, endpoint} <- update_query(user_or_team_user, query, attrs, origin, opts) do
      {:ok, endpoint, version_number}
    else
      {:error, _reason} = error ->
        error

      {:restorable, false} ->
        {:error, invalid_query_changeset(query, "Version is already current")}

      {:snapshot, _} ->
        {:error, invalid_query_changeset(query, "Version snapshot is missing")}

      {:version, nil} ->
        {:error, invalid_query_changeset(query, "Version not found")}
    end
  end

  @doc """
  Derives the SQL language from a backend ID.

  Returns `:bq_sql` if no backend ID is specified or if the backend ID is invalid.
  """
  @spec derive_language_from_backend_id(String.t() | integer() | nil) :: atom()
  def derive_language_from_backend_id(backend_id) when is_non_empty_binary(backend_id) do
    case Integer.parse(backend_id) do
      {id, ""} -> derive_language_from_backend_id(id)
      _ -> :bq_sql
    end
  end

  def derive_language_from_backend_id(backend_id) when is_integer(backend_id) do
    case Backends.get_backend(backend_id) do
      %Backend{} = backend ->
        EndpointQuery.map_backend_to_language(backend, SingleTenant.bigquery_sql_on_postgres?())

      nil ->
        :bq_sql
    end
  end

  def derive_language_from_backend_id(_), do: :bq_sql

  @spec paper_trail_opts(Ecto.Changeset.t(), origin(), integer() | nil) :: keyword()
  defp paper_trail_opts(changeset, origin, version_number) do
    [origin: version_origin(origin), meta: version_meta(changeset, version_number)]
  end

  @spec version_meta(Ecto.Changeset.t(), integer() | nil) :: map()
  defp version_meta(changeset, version_number) do
    %{
      version_number: version_number,
      endpoint_snapshot: EndpointQuery.version_snapshot(changeset)
    }
    |> maybe_put_query_diff(changeset)
  end

  @spec maybe_put_query_diff(map(), Ecto.Changeset.t()) :: map()
  defp maybe_put_query_diff(meta, changeset) do
    case endpoint_version_query_diff(changeset) do
      [] -> meta
      query_diff -> Map.put(meta, :query_diff, query_diff)
    end
  end

  @spec endpoint_version_query_diff(Ecto.Changeset.t()) ::
          [%{required(:type) => String.t(), required(:value) => String.t()}]
  defp endpoint_version_query_diff(changeset) do
    previous_query = changeset.data.query
    current_query = Ecto.Changeset.get_field(changeset, :query)

    if previous_query != current_query do
      previous_query
      |> to_query_words()
      |> List.myers_difference(to_query_words(current_query))
      |> Enum.map(fn {type, words} ->
        value = Enum.join(words, " ")

        %{
          type: Atom.to_string(type),
          value: if(value == "", do: "", else: value <> " ")
        }
      end)
      |> Enum.reject(&(&1.value == ""))
    else
      []
    end
  end

  @spec to_query_words(String.t() | nil) :: [String.t()]
  defp to_query_words(query) when is_binary(query), do: String.split(query)
  defp to_query_words(nil), do: []

  @spec version_origin(origin()) :: String.t() | nil
  defp version_origin(%User{email: email}), do: email
  defp version_origin(%TeamUser{email: email}), do: email

  defp version_origin(%OauthAccessToken{description: description})
       when is_non_empty_binary(description), do: "API: #{description}"

  defp version_origin(%OauthAccessToken{id: id}), do: "API: id #{id}"

  @spec endpoint_snapshot(term()) :: term()
  defp endpoint_snapshot(%{"endpoint_snapshot" => snapshot}), do: snapshot
  defp endpoint_snapshot(_meta), do: nil

  @spec backend_id(map()) :: integer() | String.t() | nil
  defp backend_id(%{backend_id: backend_id}), do: backend_id
  defp backend_id(%{"backend_id" => backend_id}), do: backend_id
  defp backend_id(_attrs), do: nil

  @spec authorize_update(User.t() | TeamUser.t(), EndpointQuery.t(), map()) ::
          {:ok, EndpointQuery.t()} | {:error, Ecto.Changeset.t()}
  defp authorize_update(user_or_team_user, query, params) do
    user_or_team_user =
      case user_or_team_user do
        # Reload in case access changed
        %TeamUser{id: team_user_id} -> TeamUsers.get_team_user_by(id: team_user_id)
        %User{} = user -> user
      end

    with %_{} = user_or_team_user <- user_or_team_user,
         %EndpointQuery{} = authorized_query <-
           get_endpoint_query_by_user_access(user_or_team_user, query.id) do
      authorize_backend(user_or_team_user, query, backend_id(params), authorized_query)
    else
      nil -> {:error, invalid_query_changeset(query, "Endpoint not found")}
    end
  end

  @spec authorize_backend(
          User.t() | TeamUser.t(),
          EndpointQuery.t(),
          integer() | String.t() | nil,
          EndpointQuery.t()
        ) :: {:ok, EndpointQuery.t()} | {:error, Ecto.Changeset.t()}
  defp authorize_backend(_user_or_team_user, _query, backend_id, authorized_query)
       when backend_id in [nil, ""],
       do: {:ok, authorized_query}

  # The endpoint later runs as its own account, so that account needs access too.
  defp authorize_backend(user_or_team_user, query, backend_id, authorized_query) do
    account = Users.get(authorized_query.user_id)

    if Enum.all?(
         [user_or_team_user, account],
         &Backends.get_backend_by_user_access(&1, backend_id)
       ) do
      {:ok, authorized_query}
    else
      {:error, invalid_query_changeset(query, "Backend not found")}
    end
  end

  @spec invalid_query_changeset(EndpointQuery.t(), String.t()) :: Ecto.Changeset.t()
  defp invalid_query_changeset(%EndpointQuery{} = query, message) do
    query
    |> change_query(%{})
    |> Ecto.Changeset.add_error(:base, message)
  end

  @spec lock_endpoint_query(EndpointQuery.t()) :: EndpointQuery.t()
  defp lock_endpoint_query(%EndpointQuery{id: query_id}) do
    from(query in EndpointQuery,
      where: query.id == ^query_id,
      lock: "FOR UPDATE"
    )
    |> Repo.one!()
    |> Repo.preload(:user)
  end

  @spec next_endpoint_version_number(integer()) :: integer()
  defp next_endpoint_version_number(endpoint_id) do
    from(version in Version,
      where: version.item_type == "EndpointQuery" and version.item_id == ^endpoint_id,
      select: fragment("COALESCE(MAX((?->>'version_number')::integer), 0)", version.meta)
    )
    |> Repo.one()
    |> Kernel.+(1)
  end

  @spec current_endpoint_version_id(integer()) :: integer() | nil
  defp current_endpoint_version_id(endpoint_id) do
    from(version in Version,
      where: version.item_type == "EndpointQuery" and version.item_id == ^endpoint_id,
      where: fragment("COALESCE(?->>'kind', '')", version.meta) != "endpoint_policy",
      order_by: [desc: version.id],
      limit: 1,
      select: version.id
    )
    |> Repo.one()
  end

  @spec should_kill_caches?(map()) :: boolean()
  defp should_kill_caches?(changes) when is_map(changes) do
    Enum.any?(
      [
        :query,
        :sandboxable,
        :cache_duration_seconds,
        :proactive_requerying_seconds,
        :max_limit,
        :enforced_clickhouse_settings,
        :filesystem_cache_policy,
        :enable_auth,
        :labels,
        :backend_id
      ],
      &is_map_key(changes, &1)
    )
  end

  @spec maybe_kill_endpoint_caches(EndpointQuery.t(), map()) ::
          :ok | {:error, :cache_invalidation_failed}
  defp maybe_kill_endpoint_caches(endpoint, changes) do
    if should_kill_caches?(changes) do
      endpoint
      |> Resolver.list_caches(cache_scope(changes))
      |> invalidate_caches()
    else
      :ok
    end
  end

  @spec cache_scope(map()) :: :all_versions | :selected_version
  defp cache_scope(%{enforced_clickhouse_settings: _settings}), do: :all_versions
  defp cache_scope(_changes), do: :selected_version

  @spec invalidate_caches([pid()]) :: :ok | {:error, :cache_invalidation_failed}
  defp invalidate_caches(pids) do
    supervisor = {:via, PartitionSupervisor, {Logflare.TaskSupervisors, self()}}

    supervisor
    |> Task.Supervisor.async_stream_nolink(pids, ResultsCache, :invalidate, [],
      timeout: 10_000,
      on_timeout: :kill_task
    )
    |> Enum.reduce(:ok, fn
      {:ok, {:ok, result}}, status when result in [:stopped, :draining] ->
        status

      failure, _status ->
        Logger.warning("Endpoint cache invalidation failed", reason: inspect(failure))
        {:error, :cache_invalidation_failed}
    end)
  end

  @spec get_endpoint_query_version(integer(), integer()) :: Version.t() | nil
  def get_endpoint_query_version(endpoint_id, version_number)
      when is_integer(endpoint_id) and is_integer(version_number) do
    from(version in Version,
      where:
        version.item_type == "EndpointQuery" and version.item_id == ^endpoint_id and
          fragment("?->>'version_number' = ?", version.meta, ^Integer.to_string(version_number))
    )
    |> Repo.one()
  end

  @spec endpoint_from_version(EndpointQuery.t(), Version.t(), pos_integer()) ::
          EndpointQuery.t() | {:error, String.t() | :database_unavailable}
  defp endpoint_from_version(%EndpointQuery{} = endpoint, %Version{meta: meta}, version_number)
       when is_map(meta) do
    snapshot = Map.get(meta, "endpoint_snapshot", %{})

    snapshot
    |> EndpointQuery.from_version_snapshot()
    |> Map.merge(%{
      id: endpoint.id,
      user_id: endpoint.user_id,
      token: endpoint.token,
      enforced_clickhouse_settings: endpoint.enforced_clickhouse_settings,
      version_number: version_number
    })
    |> snapshot_backend_type()
    |> map_query_sources()
  end

  @doc """
  Deletes an endpoint under a row lock and records a version.

  Takes the same `guard_managed` option as `update_query/5`. With `guard_managed: true` the
  delete checks `managed_by` on the locked row and returns `{:error, {:managed, lock}}` when
  an IaC tool manages the endpoint. The management API does not pass it.
  """
  @spec delete_query(EndpointQuery.t(), origin(), keyword()) ::
          {:ok, EndpointQuery.t()} | {:error, {:managed, ManagedBy.lock()} | any()}
  def delete_query(%EndpointQuery{} = query, origin, opts \\ []) do
    Repo.transact(fn ->
      endpoint = lock_endpoint_query(query)

      with :ok <- ManagedBy.guard_loaded(endpoint, opts),
           changeset = Ecto.Changeset.change(endpoint),
           version_opts =
             paper_trail_opts(changeset, origin, next_endpoint_version_number(endpoint.id)),
           {:ok, %{model: deleted_endpoint}} <- PaperTrail.delete(endpoint, version_opts) do
        {:ok, deleted_endpoint}
      end
    end)
  end

  @doc """
  Parses a query string without running it.
  """
  @spec parse_query_string(
          language :: :bq_sql | :ch_sql | :pg_sql,
          query_string :: String.t(),
          endpoint_queries :: [EndpointQuery.t()],
          alerts :: [AlertQuery.t()]
        ) ::
          {:ok, %{parameters: [String.t()], expanded_query: String.t()}} | {:error, any()}
  def parse_query_string(language, query_string, endpoint_queries, alerts)
      when language in @valid_sql_languages and is_non_empty_binary(query_string) and
             is_list(endpoint_queries) and is_list(alerts) do
    with {:ok, expanded_query} <-
           Sql.expand_subqueries(
             language,
             query_string,
             endpoint_queries ++ alerts
           ),
         {:ok, declared_params} <-
           Sql.parameters(expanded_query, dialect: Sql.to_dialect(language)) do
      {:ok, %{parameters: declared_params, expanded_query: expanded_query}}
    end
  end

  @doc """
  Parses endpoint labels from allowlist configuration, request headers, and query parameters.

  This function processes label configurations that can come from three sources:
  1. Static values defined in the allowlist string
  2. Dynamic values from query parameters (prefixed with "@")
  3. Values from request headers

  The allowlist string defines which labels are allowed and how they should be populated.
  It supports three formats:
  - `key=value` - static label with fixed value
  - `key=@param` - dynamic label populated from query parameter "param"
  - `key` - label populated from request header with the same key name

  ## Parameters

    * `allowlist_str` - Comma-separated string defining allowed labels and their sources
    * `header_str` - Comma-separated string from LF-ENDPOINT-LABELS header containing key=value pairs
    * `params` - Map of query parameters that may contain label values

  ## Examples

      # Static labels
      iex> Logflare.Endpoints.parse_labels("environment=production,team=backend", "", %{})
      %{"environment" => "production", "team" => "backend"}

      # Header-based labels
      iex> Logflare.Endpoints.parse_labels("user_id,session_id", "user_id=123,session_id=abc", %{})
      %{"user_id" => "123", "session_id" => "abc"}

      # Parameter-based labels
      iex> Logflare.Endpoints.parse_labels("tenant=@tenant_id", "", %{"tenant_id" => "org-123"})
      %{"tenant" => "org-123"}

      # Mixed sources with fallback
      iex> Logflare.Endpoints.parse_labels("user=@user_id", "user=999", %{"user_id" => "123"})
      %{"user" => "123"}

      # Fallback to header when param missing
      iex> Logflare.Endpoints.parse_labels("user=@user_id", "user=999", %{})
      %{"user" => "999"}

      # Empty or nil inputs
      iex> Logflare.Endpoints.parse_labels(nil, nil, %{})
      %{}

      iex> Logflare.Endpoints.parse_labels("", "", %{})
      %{}

  ## Returns

  A map where keys are label names and values are the resolved label values.
  """
  @spec parse_labels(String.t() | nil, String.t() | nil, map()) :: map()
  def parse_labels(allowlist_str, header_str, params) do
    header_values =
      for item <- String.split(header_str || "", ","), into: %{} do
        case String.split(item, "=", parts: 2) do
          [key, value] -> {key, value}
          [key] -> {key, nil}
        end
      end

    for split <- String.split(allowlist_str || "", ","), split != "", into: %{} do
      case String.split(split, "=", parts: 2) do
        [key, "@" <> param_key] ->
          {key, Map.get(params, param_key) || Map.get(header_values, key)}

        [key] ->
          {key, Map.get(header_values, key)}

        [key, value] ->
          {key, value}
      end
    end
  end

  @doc """
  Returns missing labels and conflicting fixed values for a rule scoped to a known endpoint.
  """
  @spec read_routing_label_warnings(Backend.t(), map()) ::
          %{missing: [String.t()], conflicts: [{String.t(), String.t(), String.t()}]}
  def read_routing_label_warnings(%Backend{user_id: user_id}, %{"match" => conditions}) do
    with [_ | _] = keys <- ReadClusterOverrides.endpoint_labels(conditions),
         %EndpointQuery{name: name, labels: labels} <- read_routing_endpoint(user_id, conditions),
         true <- Map.get(conditions, "endpoint_name", name) == name do
      defaults = parse_labels(labels, "", %{})

      conflicts =
        for key <- Enum.sort(keys),
            expected = conditions[key],
            fixed = defaults[key],
            is_binary(fixed) and fixed != expected,
            do: {key, fixed, expected}

      %{missing: Enum.sort(keys -- Map.keys(defaults)), conflicts: conflicts}
    else
      _ -> %{missing: [], conflicts: []}
    end
  end

  @spec read_routing_endpoint(pos_integer(), map()) :: EndpointQuery.t() | nil
  defp read_routing_endpoint(user_id, %{"endpoint_id" => id} = conditions) do
    with true <- ReadClusterOverrides.valid_endpoint_id?(id),
         %EndpointQuery{} = endpoint <- get_by(id: id, user_id: user_id) do
      read_routing_endpoint_version(endpoint, conditions["endpoint_version"])
    else
      _ -> nil
    end
  end

  defp read_routing_endpoint(_user_id, %{"endpoint_version" => _version}), do: nil

  defp read_routing_endpoint(user_id, %{"endpoint_name" => name}) do
    query =
      from(endpoint in EndpointQuery,
        where: endpoint.user_id == ^user_id and endpoint.name == ^name,
        limit: 2
      )

    case Repo.all(query) do
      [endpoint] -> endpoint
      _ -> nil
    end
  end

  defp read_routing_endpoint(_user_id, _conditions), do: nil

  @spec read_routing_endpoint_version(EndpointQuery.t(), String.t() | nil) ::
          EndpointQuery.t() | nil
  defp read_routing_endpoint_version(endpoint, nil), do: endpoint

  defp read_routing_endpoint_version(%EndpointQuery{id: id}, version) do
    with {number, ""} when number > 0 <- Integer.parse(version),
         true <- Integer.to_string(number) == version,
         %Version{meta: %{"endpoint_snapshot" => snapshot}} <-
           get_endpoint_query_version(id, number) do
      EndpointQuery.from_version_snapshot(snapshot)
    else
      _ -> nil
    end
  end

  @doc """
  Runs an endpoint query.
  """
  @spec run_query(EndpointQuery.t(), params :: map(), opts :: Keyword.t()) :: run_query_return()
  def run_query(
        %EndpointQuery{} = endpoint_query,
        params \\ %{},
        opts \\ []
      )
      when is_map(params) and is_list(opts) do
    %{language: query_language} = endpoint_query = put_endpoint_version_label(endpoint_query)
    opts = Keyword.put_new(opts, :allow_clickhouse_sql_settings, true)

    %EndpointQuery{query: query_string, user_id: user_id, sandboxable: sandboxable} =
      endpoint_query

    sql_param = Map.get(params, "sql")
    lql_param = Map.get(params, "lql")

    with {:ok, endpoint_query} <- reload_enforced_settings(endpoint_query),
         :ok <- validate_query_override(endpoint_query, params),
         {:ok, expanded_query} <- expand_query_subqueries(endpoint_query),
         {:ok, declared_params} <-
           Sql.parameters(query_string, dialect: Sql.to_dialect(query_language)),
         {:ok, consumer_query} <-
           maybe_convert_lql_to_sql(
             lql_param,
             sql_param,
             expanded_query,
             query_language,
             sandboxable
           ),
         transform_input =
           if(sandboxable && consumer_query,
             do: {expanded_query, consumer_query},
             else: expanded_query
           ),
         {:ok, transformed_query} <-
           Sql.transform(query_language, transform_input, user_id,
             consistency: :cached,
             allow_clickhouse_sql_settings: Keyword.fetch!(opts, :allow_clickhouse_sql_settings)
           ) do
      opts =
        Keyword.put(
          opts,
          :sandboxed_clickhouse_sql,
          query_language == :ch_sql and is_tuple(transform_input)
        )

      :telemetry.span(
        [:logflare, :endpoints, :run_query, :exec_query_on_backend],
        %{endpoint_id: endpoint_query.id, language: query_language},
        fn ->
          exec_query_on_backend(
            endpoint_query,
            transformed_query,
            declared_params,
            params,
            opts
          )
          |> emit_query_telemetry(endpoint_query)
        end
      )
    end
  end

  @spec put_endpoint_version_label(EndpointQuery.t()) :: EndpointQuery.t()
  defp put_endpoint_version_label(%EndpointQuery{version_number: version_number} = endpoint_query)
       when is_integer(version_number) do
    parsed_labels =
      (endpoint_query.parsed_labels || %{})
      |> Map.put(@endpoint_version_label, Integer.to_string(version_number))

    %{endpoint_query | parsed_labels: parsed_labels}
  end

  defp put_endpoint_version_label(%EndpointQuery{} = endpoint_query), do: endpoint_query

  @spec emit_query_telemetry(result :: run_query_return(), endpoint_query :: EndpointQuery.t()) ::
          {run_query_return(), map()}
  defp emit_query_telemetry({:ok, data} = result, endpoint_query) do
    measurements = %{
      total_bytes_processed:
        if(is_integer(data.total_bytes_processed), do: data.total_bytes_processed, else: 0)
    }

    backend_type =
      case endpoint_query.backend_id && QueryContext.get_backend(endpoint_query.backend_id) do
        %Backend{type: type} -> to_string(type)
        _ -> nil
      end

    metadata =
      (endpoint_query.parsed_labels || %{})
      |> Map.delete("system_source")
      |> Map.merge(%{
        "endpoint_id" => endpoint_query.id,
        "endpoint_uuid" => Utils.stringify(endpoint_query.token),
        "user_id" => endpoint_query.user_id,
        "backend_id" => endpoint_query.backend_id,
        "backend_type" => backend_type
      })

    :telemetry.execute([:logflare, :endpoints, :query], measurements, metadata)

    {result, %{}}
  end

  defp emit_query_telemetry(result, _endpoint_query) do
    {result, %{}}
  end

  @doc """
  Runs an ad hoc query string. The endpoint editor can opt into endpoint-only SQL settings.

  A `:backend_id` is looked up among the backends that `:actor` can access, and gives
  `{:error, "Backend not found"}` otherwise. `:actor` defaults to `user`; pass the team user when a
  team member runs the query.

  ### Example
    iex> run_query_string(%User{...}, {:bq_sql, "select current_time() where @value > 4"}, params: %{"value" => "123"})
    {:ok, %{rows:  [...]} }
  """
  @spec run_query_string(User.t(), {language(), String.t()}, opts :: Keyword.t()) ::
          run_query_return()
  def run_query_string(user, {language, query_string}, opts \\ []) do
    params = Keyword.get(opts, :params, %{})

    query = %EndpointQuery{
      id: Keyword.get(opts, :endpoint_id),
      name: Keyword.get(opts, :endpoint_name),
      query: query_string,
      language: language,
      max_limit: Keyword.get(opts, :max_limit, %EndpointQuery{}.max_limit),
      sandboxable: Keyword.get(opts, :sandboxable, false),
      user: user,
      user_id: user.id,
      parsed_labels: Keyword.get(opts, :parsed_labels, %{}),
      redact_pii: Keyword.get(opts, :redact_pii, false),
      filesystem_cache_policy: Keyword.get(opts, :filesystem_cache_policy),
      backend_id: Keyword.get(opts, :backend_id)
    }

    opts =
      opts
      |> Keyword.put_new(:allow_clickhouse_sql_settings, false)
      |> Keyword.put(:actor, opts[:actor] || user)

    run_query(query, params, opts)
  end

  @doc """
  Runs a cached query.
  """
  @spec run_cached_query(EndpointQuery.t(), map(), keyword()) :: cached_query_return()
  def run_cached_query(%EndpointQuery{} = query, params \\ %{}, opts \\ [])
      when is_map(params) and is_list(opts) do
    run_cached_query(query, params, opts, 3)
  end

  @doc false
  @spec run_cached_query(EndpointQuery.t(), map(), keyword(), non_neg_integer()) ::
          cached_query_return()
  def run_cached_query(_query, _params, _opts, 0), do: cache_replaced_error()

  def run_cached_query(%EndpointQuery{} = query, params, opts, attempts) do
    with :ok <- validate_query_override(query, params),
         true <- is_pos_integer(query.cache_duration_seconds),
         {:ok, route} <- route_for_cache_lookup(query, opts) do
      query_results_cache(query, params, opts, route, attempts)
    else
      false -> run_query(query, params, opts)
      {:error, _reason} = error -> error
    end
  end

  @spec route_for_cache_lookup(EndpointQuery.t(), keyword()) :: query_route_result()
  defp route_for_cache_lookup(%EndpointQuery{language: language, backend_id: nil}, opts)
       when language != :ch_sql,
       do: {:ok, unmatched_route(nil, opts)}

  defp route_for_cache_lookup(%EndpointQuery{backend_id: id} = query, opts) when is_integer(id) do
    case lookup_backend_type(query) do
      :clickhouse -> query_route(query, opts)
      nil -> {:error, "Backend not found"}
      {:error, _reason} = error -> error
      _type -> {:ok, unmatched_route(nil, opts)}
    end
  end

  defp route_for_cache_lookup(query, opts), do: query_route(query, opts)

  @spec query_route(EndpointQuery.t(), keyword()) :: query_route_result()
  defp query_route(query, opts) do
    case route_backend(query, Keyword.get(opts, :default_backend)) do
      {:ok, %Backend{type: :clickhouse, config: config} = backend} ->
        case ReadClusterOverrides.match(config, query, opts[:read_cluster]) do
          {label, index} -> {:ok, %{backend: backend, effective_label: label, rule_index: index}}
          nil -> {:ok, unmatched_route(backend, opts)}
        end

      {:ok, backend} ->
        {:ok, unmatched_route(backend, opts)}

      {:error, _reason} = error ->
        error
    end
  end

  @spec route_backend(EndpointQuery.t(), Backend.t() | nil) ::
          {:ok, Backend.t()} | {:error, String.t() | :database_unavailable}
  defp route_backend(%EndpointQuery{backend_id: nil}, %Backend{} = backend), do: {:ok, backend}
  defp route_backend(query, _default_backend), do: get_backend_for_query(query)

  @spec unmatched_route(Backend.t() | nil, keyword()) :: query_route()
  defp unmatched_route(backend, opts),
    do: %{backend: backend, effective_label: opts[:read_cluster], rule_index: nil}

  @spec result_cache_route(query_route(), EndpointQuery.t(), keyword()) :: ResultsCache.route()
  defp result_cache_route(
         %{backend: %Backend{id: id}, effective_label: label, rule_index: index},
         query,
         opts
       )
       when not is_nil(index),
       do: {:routed, {id, label, Keyword.get(opts, :redact_pii, query.redact_pii)}}

  defp result_cache_route(
         %{backend: %Backend{type: :clickhouse, id: id}, effective_label: "quarantine"},
         query,
         opts
       ),
       do: {:quarantine, id, Keyword.get(opts, :redact_pii, query.redact_pii)}

  defp result_cache_route(_route, query, opts), do: ResultsCache.default_route(query, opts)

  @spec cache_replaced_error() :: {:error, cache_error()}
  defp cache_replaced_error do
    {:error,
     %{
       "code" => 503,
       "errors" => [],
       "status" => "CACHE_REPLACED",
       "message" => "Query cache was replaced during execution. Retry the request."
     }}
  end

  @spec query_results_cache(
          EndpointQuery.t(),
          map(),
          keyword(),
          query_route(),
          pos_integer()
        ) ::
          cached_query_return()
  defp query_results_cache(query, params, opts, route, attempts) do
    effective_class = route.effective_label

    case Resolver.resolve(query, params, opts, result_cache_route(route, query, opts)) do
      {:error, :cache_replaced} ->
        cache_replaced_error()

      pid when is_pid(pid) ->
        snapshot = cache_route_snapshot(query)

        case ResultsCache.query(pid) do
          {:error, {:stale_route, ^snapshot}} ->
            retry_cached_query(pid, query, params, opts, attempts - 1)

          {:error, {:stale_route, _other_snapshot}} ->
            cache_replaced_error()

          {:error, :stale_cache} ->
            retry_cached_query(pid, query, params, opts, attempts - 1)

          {:error,
           %QueryError{
             kind: :invalid_query,
             backend: ClickHouseAdaptor,
             raw_error: {:missing_clickhouse_sql_baseline, executed_class}
           }}
          when effective_class != executed_class and attempts > 1 ->
            retry_cached_query(pid, query, params, opts, attempts - 1)

          response ->
            response
        end
    end
  end

  @spec retry_cached_query(pid(), EndpointQuery.t(), map(), keyword(), non_neg_integer()) ::
          cached_query_return()
  defp retry_cached_query(_pid, _query, _params, _opts, 0), do: cache_replaced_error()

  defp retry_cached_query(pid, query, params, opts, attempts) when node(pid) == node(),
    do: run_cached_query(query, params, opts, attempts)

  defp retry_cached_query(pid, query, params, opts, attempts) do
    :erpc.call(
      node(pid),
      __MODULE__,
      :run_cached_query,
      [query, params, opts, attempts],
      70_000 * attempts
    )
  catch
    :error, {:exception, :undef, [{__MODULE__, :run_cached_query, [_q, _p, _o, _a], _} | _]} ->
      run_cached_query(query, params, opts, attempts)

    :error, {:erpc, _reason} ->
      cache_replaced_error()
  end

  @spec validate_query_override(EndpointQuery.t(), map()) ::
          :ok | {:error, :sandboxing_disabled | :database_unavailable | String.t()}
  defp validate_query_override(%EndpointQuery{} = query, params) do
    if query_override?(params), do: validate_override_target(query), else: :ok
  end

  @spec query_override?(map()) :: boolean()
  defp query_override?(params),
    do: is_non_empty_binary(params["sql"]) or is_non_empty_binary(params["lql"])

  @spec validate_override_target(EndpointQuery.t()) ::
          :ok | {:error, :sandboxing_disabled | :database_unavailable | String.t()}
  defp validate_override_target(%EndpointQuery{sandboxable: false}),
    do: {:error, :sandboxing_disabled}

  defp validate_override_target(%EndpointQuery{language: :ch_sql}), do: :ok

  defp validate_override_target(%EndpointQuery{language: :pg_sql}),
    do: {:error, :sandboxing_disabled}

  defp validate_override_target(%EndpointQuery{backend_id: nil}), do: :ok

  defp validate_override_target(%EndpointQuery{} = query) do
    case lookup_backend_type(query) do
      :clickhouse -> {:error, :sandboxing_disabled}
      nil -> {:error, "Backend not found"}
      {:error, _reason} = error -> error
      _type -> :ok
    end
  end

  @spec lookup_backend_type(EndpointQuery.t()) :: atom() | nil | {:error, term()}
  defp lookup_backend_type(%EndpointQuery{backend_id: id} = query) when is_integer(id),
    do:
      QueryContext.cached_backend_type(id, query.backend_type_snapshot) ||
        QueryContext.get_backend_type(id)

  @spec check_backend_language(EndpointQuery.t(), Backend.t()) :: :ok | {:error, String.t()}
  defp check_backend_language(%EndpointQuery{id: endpoint_id, language: language}, backend) do
    with {:error, reason} = error <- EndpointQuery.validate_backend_language(language, backend) do
      log_language_refusal(endpoint_id, language, backend, reason)
      error
    end
  end

  @spec log_language_refusal(integer() | nil, language(), Backend.t(), String.t()) :: :ok
  defp log_language_refusal(nil, _language, _backend, _reason), do: :ok

  defp log_language_refusal(endpoint_id, language, backend, reason) do
    Logger.warning("Endpoint language does not match its backend, query not run",
      endpoint_id: endpoint_id,
      language: language,
      backend_id: backend.id,
      backend_type: backend.type,
      reason: reason
    )
  end

  @doc """
  Calculates and sets the `:metrics` key with `EndpointQuery.Metrics`, which contains info and stats relating to the endpoint
  """
  @spec calculate_endpoint_metrics(EndpointQuery.t() | [EndpointQuery.t()]) ::
          EndpointQuery.t() | [EndpointQuery.t()]
  def calculate_endpoint_metrics(endpoint_queries) when is_list(endpoint_queries) do
    for endpoint_query <- endpoint_queries, do: calculate_endpoint_metrics(endpoint_query)
  end

  def calculate_endpoint_metrics(%EndpointQuery{} = endpoint_query) do
    cache_count = endpoint_query |> Resolver.list_caches() |> length()

    %{
      endpoint_query
      | metrics: %EndpointQuery.Metrics{
          cache_count: cache_count
        }
    }
  end

  @doc """
  Returns the transformed query without executing it.

  Useful for debugging and UI display of merged sandbox queries.
  """
  @spec get_transformed_query(EndpointQuery.t(), map(), Keyword.t()) ::
          {:ok, String.t()}
          | {:error,
             String.t()
             | :sandboxing_disabled
             | FilesystemCachePolicy.error()
             | Cache.policy_error()}
  def get_transformed_query(%EndpointQuery{} = endpoint_query, params \\ %{}, opts \\ [])
      when is_map(params) and is_list(opts) do
    %EndpointQuery{
      user_id: user_id,
      sandboxable: sandboxable,
      language: query_language
    } =
      endpoint_query

    sql_param = Map.get(params, "sql")
    lql_param = Map.get(params, "lql")

    with {:ok, endpoint_query} <- reload_enforced_settings(endpoint_query),
         :ok <- validate_query_override(endpoint_query, params),
         {:ok, expanded_query} <- expand_query_subqueries(endpoint_query),
         {:ok, consumer_query} <-
           maybe_convert_lql_to_sql(
             lql_param,
             sql_param,
             expanded_query,
             query_language,
             sandboxable
           ),
         transform_input =
           if(sandboxable && consumer_query,
             do: {expanded_query, consumer_query},
             else: expanded_query
           ),
         {:ok, transformed_query} <-
           Sql.transform(query_language, transform_input, user_id,
             allow_clickhouse_sql_settings: true
           ),
         opts =
           Keyword.put(
             opts,
             :sandboxed_clickhouse_sql,
             query_language == :ch_sql and is_tuple(transform_input)
           ),
         {:ok, transformed_query} <-
           preview_query_policy(endpoint_query, transformed_query, params, opts) do
      {:ok, transformed_query}
    end
  end

  @doc """
  Expands endpoint or alert references, loading cached catalogs only when needed.
  """
  @spec expand_query_subqueries(EndpointQuery.t() | AlertQuery.t()) ::
          {:ok, String.t()} | {:error, String.t() | :database_unavailable}
  def expand_query_subqueries(%{__struct__: kind, query: "", language: language})
      when kind in [EndpointQuery, AlertQuery] do
    Sql.expand_subqueries(language, "", [])
  end

  def expand_query_subqueries(%{__struct__: kind, query: query, language: language} = caller)
      when kind in [EndpointQuery, AlertQuery] do
    with {:ok, names} <-
           Sql.extract_table_names(query,
             dialect: Sql.to_dialect(language),
             include_cte_aliases: true
           ),
         {:ok, queries} <- queries_for_names(caller, names) do
      LoggerMetadata.with_metadata(saved_query_metadata(caller), fn ->
        Sql.expand_subqueries(language, query, queries)
      end)
    end
  end

  @spec saved_query_metadata(EndpointQuery.t() | AlertQuery.t()) :: keyword()
  defp saved_query_metadata(%EndpointQuery{id: id}), do: [endpoint_id: id]
  defp saved_query_metadata(%AlertQuery{}), do: []

  @spec queries_for_names(EndpointQuery.t() | AlertQuery.t(), [String.t()]) ::
          {:ok, [EndpointQuery.t() | AlertQuery.t()]} | {:error, :database_unavailable}
  defp queries_for_names(_caller, []), do: {:ok, []}

  defp queries_for_names(caller, names) do
    with index when is_list(index) <- Cache.list_query_names(caller.user_id) do
      references = MapSet.new(names)
      caller_kind = if match?(%EndpointQuery{}, caller), do: "endpoint", else: "alert"

      referenced? =
        Enum.any?(index, fn entry ->
          MapSet.member?(references, entry.name) and entry.language == caller.language and
            (entry.kind != caller_kind or entry.id != caller.id)
        end)

      if referenced?, do: load_subquery_catalogs(caller), else: {:ok, []}
    end
  end

  @spec load_subquery_catalogs(EndpointQuery.t() | AlertQuery.t()) ::
          {:ok, [EndpointQuery.t() | AlertQuery.t()]} | {:error, :database_unavailable}
  defp load_subquery_catalogs(caller) do
    with endpoints when is_list(endpoints) <- Cache.list_by_user_id(caller.user_id),
         alerts when is_list(alerts) <- Alerting.Cache.list_by_user_id(caller.user_id) do
      queries =
        Enum.reject(endpoints ++ alerts, fn query ->
          query.__struct__ == caller.__struct__ and query.id == caller.id
        end)

      {:ok, queries}
    end
  end

  @spec reload_enforced_settings(EndpointQuery.t()) ::
          {:ok, EndpointQuery.t()} | {:error, String.t() | Cache.policy_error()}
  defp reload_enforced_settings(%EndpointQuery{id: id, language: :ch_sql} = endpoint)
       when is_integer(id) do
    case Cache.get_endpoint_policy(id) do
      %EndpointQuery{enforced_clickhouse_settings: settings} ->
        {:ok, %{endpoint | enforced_clickhouse_settings: settings}}

      nil ->
        {:error, "Endpoint not found"}

      {:error, _reason} = error ->
        error
    end
  end

  defp reload_enforced_settings(endpoint), do: {:ok, endpoint}

  @spec preview_query_policy(EndpointQuery.t(), String.t(), map(), keyword()) ::
          {:ok, String.t()} | {:error, term()}
  defp preview_query_policy(
         %EndpointQuery{language: language, backend_id: id} = endpoint,
         query,
         params,
         opts
       )
       when language == :ch_sql or is_integer(id) do
    case query_route(endpoint, opts) do
      {:ok, %{backend: %Backend{type: :clickhouse} = backend, effective_label: label}} ->
        with {:ok, settings} <- endpoint_clickhouse_settings(endpoint, params) do
          policy_opts = [
            query_type: :endpoint,
            allow_clickhouse_sql_settings: true,
            sandboxed_clickhouse_sql: Keyword.get(opts, :sandboxed_clickhouse_sql, false),
            read_cluster: label,
            filesystem_cache_settings: settings,
            enforced_clickhouse_settings: endpoint.enforced_clickhouse_settings
          ]

          ClickHouseAdaptor.prepare_query(backend, query, policy_opts)
        end

      {:ok, _route} ->
        {:ok, query}

      {:error, _reason} = error ->
        error
    end
  end

  defp preview_query_policy(_endpoint_query, query, _params, _opts), do: {:ok, query}

  @spec endpoint_clickhouse_settings(EndpointQuery.t(), map()) ::
          {:ok, map()} | {:error, FilesystemCachePolicy.error()}
  defp endpoint_clickhouse_settings(%EndpointQuery{language: :ch_sql} = endpoint, params) do
    with {:ok, decision} <-
           FilesystemCachePolicy.resolve(endpoint.filesystem_cache_policy, params) do
      {:ok, decision.settings}
    end
  end

  defp endpoint_clickhouse_settings(_endpoint, _params),
    do: {:ok, %{}}

  @spec maybe_convert_lql_to_sql(
          lql_param :: String.t() | nil,
          sql_param :: String.t() | nil,
          expanded_query :: String.t(),
          language :: :bq_sql | :ch_sql | :pg_sql,
          sandboxable :: boolean()
        ) :: {:ok, String.t() | nil} | {:error, String.t()}
  # no sql_param provided, but lql_param is present for SANDBOXED endpoint
  defp maybe_convert_lql_to_sql(lql_param, nil, expanded_query, language, true)
       when is_non_empty_binary(lql_param) and language in [:bq_sql, :ch_sql, :pg_sql] do
    with {:ok, cte_names} <- Sql.extract_cte_aliases(expanded_query),
         {:ok, lql_rules} <- Lql.Parser.parse(lql_param),
         from_rule <- Rules.get_from_rule(lql_rules),
         {:ok, cte_table_name} <- validate_from_rule_for_sandbox(from_rule, cte_names),
         dialect <- Lql.language_to_dialect(language),
         {:ok, sql_string} <- Lql.to_sandboxed_sql(lql_param, cte_table_name, dialect) do
      {:ok, sql_string}
    end
  end

  # If sql_param is provided, use it (takes precedence over lql_param)
  defp maybe_convert_lql_to_sql(_lql_param, sql_param, _expanded_query, _language, _sandboxable)
       when is_non_empty_binary(sql_param) do
    {:ok, sql_param}
  end

  # No lql or sql param, return nil
  defp maybe_convert_lql_to_sql(_lql_param, _sql_param, _expanded_query, _language, _sandboxable) do
    {:ok, nil}
  end

  # Multiple CTEs, no FromRule → ERROR (user must specify which CTE)
  defp validate_from_rule_for_sandbox(nil, [_, _ | _] = cte_names) do
    available = Enum.join(cte_names, ", ")

    {:error,
     "Multiple CTEs available (#{available}). You must specify which one to query using `f:name`"}
  end

  # Single CTE, no FromRule → Use that CTE
  defp validate_from_rule_for_sandbox(nil, [cte_name]) do
    {:ok, cte_name}
  end

  # No CTEs at all (edge case)
  defp validate_from_rule_for_sandbox(nil, []) do
    {:error, "No CTEs found in query"}
  end

  # FromRule specified, validate it exists in CTEs
  defp validate_from_rule_for_sandbox(%FromRule{table: table}, cte_names)
       when is_list(cte_names) do
    if Enum.member?(cte_names, table) do
      {:ok, table}
    else
      available = Enum.join(cte_names, ", ")
      {:error, "Table '#{table}' not found in available CTEs: #{available}"}
    end
  end

  @spec exec_query_on_backend(
          endpoint_query :: EndpointQuery.t(),
          transformed_query :: String.t(),
          declared_params :: [String.t()],
          input_params :: map(),
          opts :: Keyword.t()
        ) :: run_query_return()
  defp exec_query_on_backend(
         %EndpointQuery{language: sql_language} = endpoint_query,
         transformed_query,
         declared_params,
         input_params,
         opts
       )
       when sql_language in @valid_sql_languages and is_binary(transformed_query) and
              is_list(declared_params) and is_map(input_params) and is_list(opts) do
    {cache_execution_route, opts} = Keyword.pop(opts, :cache_execution_route)
    {actor, opts} = Keyword.pop(opts, :actor)

    with {:ok, %{backend: backend} = route} <- query_route(endpoint_query, opts),
         :ok <- check_backend_access(endpoint_query, backend, actor),
         :ok <- allow_cache_execution(cache_execution_route, route, endpoint_query, opts),
         :ok <- check_backend_language(endpoint_query, backend),
         adaptor <- Backends.Adaptor.get_adaptor(backend),
         {:ok, settings} <- endpoint_clickhouse_settings(endpoint_query, input_params),
         {:ok, final_query} <-
           maybe_transform_query(backend, adaptor, transformed_query, sql_language) do
      # handle parameter mapping
      query_args =
        if Backends.Adaptor.can_map_query_parameters?(backend) do
          mapped_params =
            adaptor.map_query_parameters(
              endpoint_query.query,
              final_query,
              declared_params,
              input_params
            )

          {final_query, mapped_params}
        else
          {final_query, declared_params, input_params, endpoint_query}
        end

      redact_pii = Keyword.get(opts, :redact_pii, endpoint_query.redact_pii)

      query_opts =
        opts
        |> Keyword.put(:query_type, :endpoint)
        |> Keyword.put(:enforced_clickhouse_settings, endpoint_query.enforced_clickhouse_settings)
        |> Keyword.put(:filesystem_cache_settings, settings)
        |> Keyword.put(:validated_clickhouse_sql, endpoint_query.language == :ch_sql)
        |> Keyword.put(:endpoint_id, endpoint_query.id)
        |> Keyword.put(:requested_read_cluster, opts[:read_cluster])
        |> Keyword.put(:read_cluster_rule, route.rule_index)
        |> put_read_cluster_override(route)

      emit_read_cluster_override(route, opts[:read_cluster])

      case adaptor.execute_query(backend, query_args, query_opts) do
        {:ok, %QueryResult{rows: rows} = result} ->
          redacted_rows = PiiRedactor.redact_query_result(rows, redact_pii)
          {:ok, result |> Map.put(:rows, redacted_rows) |> Map.from_struct()}

        {:error, error} ->
          {:error, redact_query_error(error, redact_pii)}
      end
    end
  end

  @spec allow_cache_execution(
          ResultsCache.execution_route() | nil,
          query_route(),
          EndpointQuery.t(),
          keyword()
        ) :: :ok | {:error, {:stale_route, route_snapshot()}}
  defp allow_cache_execution(nil, _route, _query, _opts), do: :ok

  defp allow_cache_execution({expected_route, label_definition}, route, query, opts) do
    if expected_route == result_cache_route(route, query, opts) and
         cache_labels_current?(route, query, label_definition),
       do: :ok,
       else: {:error, {:stale_route, cache_route_snapshot(query)}}
  end

  @spec cache_labels_current?(query_route(), EndpointQuery.t(), String.t() | nil) :: boolean()
  defp cache_labels_current?(
         %{backend: %Backend{type: :clickhouse}},
         query,
         label_definition
       ),
       do: label_definition == query.labels

  defp cache_labels_current?(_route, _query, _label_definition), do: true

  @spec cache_route_snapshot(EndpointQuery.t()) :: route_snapshot()
  defp cache_route_snapshot(%EndpointQuery{} = query),
    do: {query.backend_id, query.language, query.name, query.labels}

  @spec put_read_cluster_override(keyword(), query_route()) :: keyword()
  defp put_read_cluster_override(opts, %{rule_index: nil}), do: opts

  defp put_read_cluster_override(opts, %{effective_label: label}),
    do: Keyword.put(opts, :read_cluster, label)

  @spec emit_read_cluster_override(query_route(), String.t() | nil) :: :ok
  defp emit_read_cluster_override(%{rule_index: nil}, _requested), do: :ok

  defp emit_read_cluster_override(
         %{backend: %Backend{id: id}, effective_label: label, rule_index: index},
         requested
       ) do
    metadata = %{
      backend_id: id,
      requested_label: requested,
      final_label: label,
      rule_index: index
    }

    Logger.debug("ClickHouse endpoint read cluster override applied", Map.to_list(metadata))
    :telemetry.execute([:logflare, :clickhouse, :read_cluster_override], %{count: 1}, metadata)
  end

  @spec redact_query_error(term(), boolean()) :: term()
  defp redact_query_error(%QueryError{description: description} = error, true)
       when is_non_empty_binary(description),
       do: %{error | description: PiiRedactor.redact_ip_addresses(description)}

  defp redact_query_error(error, _redact_pii), do: error

  @spec maybe_transform_query(
          backend :: Backend.t(),
          adaptor :: module(),
          transformed_query :: String.t(),
          sql_language :: atom()
        ) :: {:ok, String.t()} | {:error, String.t()}
  defp maybe_transform_query(backend, adaptor, transformed_query, sql_language) do
    if Backends.Adaptor.can_transform_query?(backend) do
      transformation_context = build_transformation_context(backend)

      case adaptor.transform_query(transformed_query, sql_language, transformation_context) do
        {:ok, adapted_query} ->
          {:ok, adapted_query}

        {:error, reason} ->
          Logger.warning("transform_query failed, query not run",
            reason: inspect(reason),
            language: sql_language,
            backend_id: backend.id
          )

          {:error, "The query could not be translated for this backend"}
      end
    else
      {:ok, transformed_query}
    end
  end

  @spec get_backend_for_query(EndpointQuery.t()) ::
          {:ok, Backend.t()} | {:error, String.t() | :database_unavailable}
  defp get_backend_for_query(%EndpointQuery{backend_id: backend_id})
       when is_integer(backend_id) do
    case QueryContext.get_backend(backend_id) do
      %Backend{} = backend -> {:ok, backend}
      nil -> {:error, "Backend not found"}
      {:error, :database_unavailable} = error -> error
    end
  end

  defp get_backend_for_query(%EndpointQuery{user_id: user_id, language: language}) do
    backend_type = unassigned_backend_type(language, EndpointQuery.default_language())
    find_backend_by_type_or_default(user_id, backend_type)
  end

  # Saved endpoints run without an actor, so the endpoint's own account needs access to the backend.
  @spec check_backend_access(EndpointQuery.t(), Backend.t(), User.t() | TeamUser.t() | nil) ::
          :ok | {:error, String.t() | :database_unavailable}
  defp check_backend_access(%EndpointQuery{backend_id: nil}, _backend, _actor), do: :ok

  defp check_backend_access(%EndpointQuery{user_id: id}, %Backend{user_id: id}, _actor), do: :ok

  defp check_backend_access(%EndpointQuery{user_id: user_id} = query, backend, nil) do
    case QueryContext.get_user(user_id) do
      %User{} = user -> check_backend_access(query, backend, user)
      nil -> {:error, "Backend not found"}
      {:error, :database_unavailable} = error -> error
    end
  end

  defp check_backend_access(_query, %Backend{id: id}, actor) do
    if Backends.get_backend_by_user_access(actor, id),
      do: :ok,
      else: {:error, "Backend not found"}
  end

  @spec unassigned_backend_type(
          language :: :bq_sql | :ch_sql | :pg_sql,
          default_language :: :bq_sql | :pg_sql
        ) :: :bigquery | :clickhouse | :postgres
  defp unassigned_backend_type(default_language, default_language), do: :bigquery

  defp unassigned_backend_type(language, _default_language),
    do: language_to_backend_type(language)

  @spec default_query_backend(User.t()) ::
          {:ok, Backend.t()} | {:error, String.t() | :database_unavailable}
  def default_query_backend(%User{id: user_id}),
    do: find_backend_by_type_or_default(user_id, :bigquery)

  @spec first_query_backend(User.t(), :bq_sql | :ch_sql | :pg_sql) ::
          {:ok, Backend.t()} | {:error, String.t() | :database_unavailable}
  def first_query_backend(%User{id: user_id}, language),
    do: find_backend_by_type_or_default(user_id, language_to_backend_type(language))

  @spec language_to_backend_type(:bq_sql | :ch_sql | :pg_sql) ::
          :bigquery | :clickhouse | :postgres
  defp language_to_backend_type(:pg_sql), do: :postgres
  defp language_to_backend_type(:ch_sql), do: :clickhouse
  defp language_to_backend_type(:bq_sql), do: :bigquery

  @spec find_backend_by_type_or_default(
          user_id :: integer(),
          backend_type :: :bigquery | :clickhouse | :postgres
        ) ::
          {:ok, Backend.t()} | {:error, String.t() | :database_unavailable}
  defp find_backend_by_type_or_default(user_id, backend_type)
       when is_integer(user_id) and is_atom_value(backend_type) do
    with user_backends when is_list(user_backends) <-
           QueryContext.list_backends(user_id) do
      case Enum.find(user_backends, &(&1.type == backend_type)) do
        nil -> get_default_backend_for_user(user_id)
        backend -> {:ok, backend}
      end
    end
  end

  @spec get_default_backend_for_user(user_id :: integer()) ::
          {:ok, Backend.t()} | {:error, String.t() | :database_unavailable}
  defp get_default_backend_for_user(user_id) when is_integer(user_id) do
    case QueryContext.get_user(user_id) do
      %User{} = user -> {:ok, Backends.get_default_backend(user)}
      nil -> {:error, "User not found"}
      {:error, :database_unavailable} = error -> error
    end
  end

  @spec build_transformation_context(Backend.t()) :: map()
  defp build_transformation_context(%Backend{} = backend) do
    context = %{}

    context =
      if SingleTenant.bigquery_sql_on_postgres?() do
        schema_prefix = Keyword.get(SingleTenant.postgres_backend_adapter_opts(), :schema)
        Map.put(context, :schema_prefix, schema_prefix)
      else
        context
      end

    Map.put(context, :backend_config, backend.config)
  end
end
