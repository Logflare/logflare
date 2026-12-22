defmodule Logflare.Users do
  @moduledoc false

  import Ecto.Query

  require Logger

  alias Logflare.AccountEmail
  alias Logflare.Backends
  alias Logflare.Billing
  alias Logflare.Billing.Plan
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Endpoints
  alias Logflare.Generators
  alias Logflare.Google.BigQuery
  alias Logflare.Mailer
  alias Logflare.QueryContext
  alias Logflare.Repo
  alias Logflare.Sources
  alias Logflare.Sources.Source
  alias Logflare.Sources.Source.Supervisor
  alias Logflare.Teams
  alias Logflare.Teams.Team
  alias Logflare.TeamUsers.TeamUser
  alias Logflare.User
  alias Logflare.Users
  alias Logflare.Users.Cache
  alias Logflare.Users.UserPreferences

  @max_limit 100

  @destination_fields [:bigquery_project_id, :bigquery_dataset_id, :bigquery_dataset_location]

  @bigquery_fields [
    :bigquery_project_id,
    :bigquery_dataset_location,
    :bigquery_dataset_id,
    :bigquery_reservation_alerts,
    :bigquery_reservation_search,
    :bigquery_processed_bytes_limit,
    :bigquery_enable_managed_service_accounts,
    :bigquery_additional_projects
  ]

  def user_changeset(user, attrs) do
    User.changeset(user, attrs)
  end

  @spec count_users() :: integer()
  def count_users do
    Repo.aggregate(User, :count)
  end

  @doc "Lists users with sources that are actively ingesting events"
  @spec list_ingesting_users(keyword()) :: [User.t()]
  def list_ingesting_users(limit: limit) do
    from(u in User,
      join: s in assoc(u, :sources),
      where: s.log_events_updated_at >= ago(1, "day"),
      group_by: u.id,
      order_by: [desc: max(s.log_events_updated_at), asc: u.id],
      limit: ^limit,
      select: u
    )
    |> Repo.all()
  end

  @doc """
  Lists users and performs filtering based on filter keywords.

  Filters:
  - `metadata`: filter on each key-value pair provided, each additional is considered an AND.
  - `partner_id`: filters down to users of that partner.

  Options:
  - `limit`: max returned users. Defaults to #{@max_limit}

  """
  @spec list_users(keyword()) :: [User.t()]
  def list_users(kw) do
    {opts, filters} =
      Enum.into(kw, %{
        limit: @max_limit
      })
      |> Map.split([:limit])

    filters
    |> Enum.reduce(from(u in User), &apply_user_filter/2)
    |> limit(^min(opts.limit, @max_limit))
    |> Repo.all()
    |> Enum.map(&maybe_put_bigquery_defaults/1)
  end

  defp apply_user_filter({:partner_id, partner_id}, query) when is_integer(partner_id) do
    where(query, [u], u.partner_id == ^partner_id)
  end

  defp apply_user_filter({:metadata, %{} = filters}, query) do
    Enum.reduce(filters, query, fn {filter_k, v}, acc ->
      normalized_k = if is_atom(filter_k), do: Atom.to_string(filter_k), else: filter_k
      where(acc, [u], fragment("? -> ?", u.metadata, ^normalized_k) == ^v)
    end)
  end

  defp apply_user_filter({:provider, :google}, query) do
    where(query, [u], u.provider == "google" and u.valid_google_account != false)
  end

  defp apply_user_filter({:paying, true}, query) do
    query
    |> join(:left, [u], ba in assoc(u, :billing_account))
    |> where(
      [u, ..., ba],
      (not is_nil(ba.stripe_subscriptions) and
         fragment("jsonb_array_length(? -> 'data')", ba.stripe_subscriptions) > 0) or
        (is_nil(ba) and u.billing_enabled) == false or ba.lifetime_plan == true
    )
  end

  defp apply_user_filter(_filter, query), do: query

  def get(user_id) do
    Repo.get(User, user_id)
    |> maybe_put_bigquery_defaults()
  end

  def get_by(kw) do
    Repo.get_by(User, kw)
    |> maybe_put_bigquery_defaults()
  end

  def get_by_and_preload(kw) do
    get_by(kw)
    |> preload_defaults()
  end

  def preload_defaults(nil), do: nil

  def preload_defaults(%User{} = user) do
    user
    |> Repo.preload([:sources, :billing_account, :team])
    |> put_sources_retention_days()
  end

  def preload_defaults(users) when is_list(users) do
    users = Repo.preload(users, [:sources, :billing_account, :team])
    plans_by_user_id = Billing.get_plans_by_users(users)

    Enum.map(users, fn user ->
      plan = Map.fetch!(plans_by_user_id, user.id)

      user
      |> maybe_put_bigquery_defaults()
      |> put_sources_retention_days(plan)
    end)
  end

  defp put_sources_retention_days(%User{sources: []} = user), do: user

  defp put_sources_retention_days(%User{} = user) do
    plan = Billing.Cache.get_plan_by_user(user)
    put_sources_retention_days(user, plan)
  end

  defp put_sources_retention_days(%User{} = user, plan) do
    Map.update!(user, :sources, fn sources ->
      Enum.map(sources, &Sources.put_retention_days(&1, plan))
    end)
  end

  def preload_team(user) do
    Repo.preload(user, :team)
  end

  def preload_valid_google_team_users(user) do
    query =
      from(tu in TeamUser, where: tu.valid_google_account != false and tu.provider == "google")

    Repo.preload(user, team: [team_users: query])
  end

  def preload_billing_account(user) do
    Repo.preload(user, :billing_account)
  end

  def preload_vercel_auths(user) do
    Repo.preload(user, :vercel_auths)
  end

  def preload_sources(user) do
    plan = Billing.Cache.get_plan_by_user(user)

    user
    |> Repo.preload(:sources)
    |> Map.update!(:sources, fn sources ->
      Enum.map(sources, &Sources.put_retention_days(&1, plan))
    end)
  end

  def preload_endpoints(user) do
    Repo.preload(user, :endpoint_queries)
  end

  defp maybe_put_bigquery_defaults(nil), do: nil

  defp maybe_put_bigquery_defaults(user) do
    user =
      case user.bigquery_dataset_id do
        nil -> %{user | bigquery_dataset_id: User.generate_bq_dataset_id(user)}
        _ -> user
      end

    case user.bigquery_project_id do
      nil -> %{user | bigquery_project_id: BigQuery.GCPConfig.default_project_id()}
      _ -> user
    end
  end

  def get_by_source(source_id) when is_atom(source_id) do
    %Source{user_id: user_id} = Sources.get_by(token: source_id)
    Users.get_by_and_preload(id: user_id)
  end

  def get_related_user_id(map) do
    case map do
      %{user_id: user_id} -> %{user_id: user_id}
      %{"user_id" => user_id} -> %{user_id: user_id}
      %{source_id: source_id} -> Sources.Cache.get_by_id(source_id)
      %{"source_id" => source_id} -> Sources.Cache.get_by_id(source_id)
      %{source_token: token} -> Sources.Cache.get_source_by_token(token)
      %{"source_token" => token} -> Sources.Cache.get_source_by_token(token)
      %{backend_id: backend_id} -> Backends.Cache.get_backend(backend_id)
      %{"backend_id" => backend_id} -> Backends.Cache.get_backend(backend_id)
      %{endpoint_id: endpoint_id} -> Endpoints.Cache.get_endpoint_query(endpoint_id)
      %{"endpoint_id" => endpoint_id} -> Endpoints.Cache.get_endpoint_query(endpoint_id)
      _ -> nil
    end
    |> case do
      %{user_id: user_id} -> user_id
      _ -> nil
    end
  end

  def update_user_all_fields(user, params) do
    user
    |> user_changeset(params)
    |> save_user(user)
  end

  def update_user_allowed(user, params) do
    user
    |> User.user_allowed_changeset(params)
    |> save_user(user)
  end

  @doc """
  Updates the account settings from the web UI account page.

  After a BigQuery change, it resets the sources of the account and updates the IAM policy.
  """
  @spec update_account(User.t(), map()) :: {:ok, User.t()} | {:error, Ecto.Changeset.t()}
  def update_account(%User{} = user, params) do
    user
    |> update_user_allowed(params)
    |> apply_bigquery_changes(user)
  end

  @doc """
  Updates the account settings, `managed_by` and `managed_by_url` from `PUT /api/account`.

  It reads the account from the primary database, and has the same side effects as
  `update_account/2`.
  """
  @spec update_account_by_api(User.t(), map()) ::
          {:ok, User.t()} | {:error, Ecto.Changeset.t()}
  def update_account_by_api(%User{id: id}, params) do
    user = Repo.with_primary(fn -> id |> get() |> Repo.preload(:team) end)

    with :ok <- check_bigquery_plan(user, params) do
      user
      |> User.api_changeset(put_team_id(params, user))
      |> save_user(user)
      |> apply_bigquery_changes(user)
    end
  end

  @doc """
  Returns the account as `GET /api/account` shows it. Like the web UI form, it shows `nil` for
  the BigQuery settings that use the Logflare defaults.
  """
  @spec get_api_view(User.id()) :: User.t() | nil
  def get_api_view(user_id) do
    case get(user_id) do
      nil -> nil
      user -> User.hide_bigquery_defaults(user)
    end
  end

  @spec check_bigquery_plan(User.t(), map()) :: :ok | {:error, Ecto.Changeset.t()}
  defp check_bigquery_plan(user, params) do
    case User.changed_bigquery_fields(user, params) do
      [] -> :ok
      fields -> check_paid_plan(Billing.get_plan_by_user(user), user, fields)
    end
  end

  @spec check_paid_plan(Plan.t(), User.t(), [atom()]) :: :ok | {:error, Ecto.Changeset.t()}
  defp check_paid_plan(%Plan{name: "Free"}, user, fields) do
    changeset =
      Enum.reduce(fields, Ecto.Changeset.change(user), fn field, acc ->
        Ecto.Changeset.add_error(acc, field, "requires a paid plan")
      end)

    {:error, changeset}
  end

  defp check_paid_plan(_plan, _user, _fields), do: :ok

  @spec put_team_id(map(), User.t()) :: map()
  defp put_team_id(%{"team" => team_params} = params, %User{team: %Team{id: team_id}})
       when is_map(team_params),
       do: Map.put(params, "team", Map.put(team_params, "id", team_id))

  defp put_team_id(params, _user), do: params

  @spec save_user(Ecto.Changeset.t(), User.t()) ::
          {:ok, User.t()} | {:error, Ecto.Changeset.t()}
  defp save_user(changeset, user) do
    changeset
    |> Repo.update()
    |> invalidate_billing_plan_cache(user)
    |> update_system_sources(user.system_monitoring)
  end

  @spec apply_bigquery_changes({:ok, User.t()} | {:error, Ecto.Changeset.t()}, User.t()) ::
          {:ok, User.t()} | {:error, Ecto.Changeset.t()}
  defp apply_bigquery_changes({:ok, updated} = result, user) do
    before = User.hide_bigquery_defaults(user)
    changes = bigquery_changes(before, updated)

    if changes != %{} do
      Logger.info("user audit: BigQuery backend settings changed",
        action: "user.bq_settings_updated",
        user_id: user.id,
        user_email: user.email,
        changes: inspect(changes)
      )
    end

    if destination_change?(changes), do: Supervisor.reset_all_user_sources(user)

    if iam_change?(changes, updated), do: BigQueryAdaptor.update_iam_policy(updated)

    result
  end

  defp apply_bigquery_changes(result, _user), do: result

  @spec destination_change?(map()) :: boolean()
  defp destination_change?(changes),
    do: Enum.any?(@destination_fields, &Map.has_key?(changes, &1))

  @spec iam_change?(map(), User.t()) :: boolean()
  defp iam_change?(%{bigquery_enable_managed_service_accounts: _change}, _updated), do: true
  defp iam_change?(%{bigquery_additional_projects: _change}, _updated), do: true

  defp iam_change?(
         %{bigquery_project_id: _change},
         %User{bigquery_enable_managed_service_accounts: true}
       ),
       do: true

  defp iam_change?(_changes, _updated), do: false

  @spec bigquery_changes(User.t(), User.t()) :: %{atom() => %{from: term(), to: term()}}
  defp bigquery_changes(before, updated) do
    for field <- @bigquery_fields,
        Map.fetch!(before, field) != Map.fetch!(updated, field),
        into: %{},
        do: {field, %{from: Map.fetch!(before, field), to: Map.fetch!(updated, field)}}
  end

  @spec invalidate_billing_plan_cache({:ok, User.t()} | {:error, Ecto.Changeset.t()}, User.t()) ::
          {:ok, User.t()} | {:error, Ecto.Changeset.t()}
  defp invalidate_billing_plan_cache({:ok, user} = result, original_user) do
    QueryContext.invalidate_user(user)

    if user.billing_enabled != original_user.billing_enabled or
         user.partner_upgraded != original_user.partner_upgraded do
      Billing.Cache.delete_keys([{:get_plan_by_user, [user.id]}])
    end

    result
  end

  defp invalidate_billing_plan_cache(result, _original_user), do: result

  defp update_system_sources({:ok, user}, original_system_monitoring) do
    if user.system_monitoring != original_system_monitoring do
      toggle_system_monitoring(user)

      Cache.update(user)
    end

    {:ok, user}
  end

  defp update_system_sources(result, _), do: result

  defp toggle_system_monitoring(%{system_monitoring: true} = user) do
    user.id
    |> Sources.create_user_system_sources()
    |> Enum.each(&Supervisor.reset_source(&1.token))
  end

  defp toggle_system_monitoring(%{system_monitoring: false} = user) do
    user.id
    |> Sources.list_monitoring_sources_by_user()
    |> Enum.each(&Supervisor.stop_source(&1.token))
  end

  @spec insert_user(map()) :: {:ok, User.t()} | {:error, any()}
  def insert_user(params) do
    %User{}
    |> user_changeset(params)
    |> Repo.insert()
    |> invalidate_query_context()
  end

  @doc "create user from team user"
  @spec create_user(TeamUser.t()) :: {:ok, User.t()} | {:error, Ecto.Changeset.t()}
  def create_user(%TeamUser{} = team_user) do
    auth_params =
      Map.take(team_user, [
        :email,
        :provider,
        :provider_uid,
        :name,
        :image,
        :phone,
        :email_preferred,
        :valid_google_account
      ])

    Repo.transaction(fn ->
      with {:ok, user} <- insert_user(auth_params),
           {:ok, _team} <- Teams.create_team(user, %{name: Generators.team_name()}) do
        user
      else
        {:error, changeset} -> Repo.rollback(changeset)
      end
    end)
    |> post_insert_user()
  end

  defp post_insert_user({:ok, user} = result) do
    user
    |> AccountEmail.welcome()
    |> Mailer.deliver()

    BigQueryAdaptor.update_iam_policy(user)
    BigQueryAdaptor.patch_dataset_access(user)
    result
  end

  defp post_insert_user(other), do: other

  def insert_or_update_user(auth_params)
      when not is_map_key(auth_params, :email) or not is_map_key(auth_params, :provider_uid) do
    {:error, "Missing email or provider_uid"}
  end

  def insert_or_update_user(auth_params) do
    cond do
      user = Repo.get_by(User, provider_uid: auth_params.provider_uid) ->
        update_user_by_provider_id(user, auth_params)

      user = Repo.get_by(User, email: auth_params.email) ->
        update_user_by_email(user, auth_params)

      true ->
        insert_user(auth_params)
        |> post_insert_user()
    end
  end

  def delete_user(user) do
    case user |> delete_user_and_backends() |> invalidate_query_context() do
      {:ok, _user} = response ->
        BigQuery.delete_dataset(user)
        BigQueryAdaptor.update_iam_policy()
        response

      {:error, _reason} = response ->
        response
    end
  end

  defp delete_user_and_backends(user) do
    Repo.transact(fn -> do_delete_user_and_backends(user) end)
  end

  defp do_delete_user_and_backends(user) do
    Backends.delete_user_backends(user)
    sources = user |> Ecto.assoc(:sources) |> Repo.all()

    with {:ok, deleted} <- Repo.delete(user) do
      Repo.after_commit(fn -> Enum.each(sources, &Supervisor.stop_source/1) end)
      {:ok, deleted}
    end
  end

  defp update_user_by_email(user, auth_params) do
    updated_changeset = user_changeset(user, drop_managed_settings(auth_params, user))

    case Repo.update(updated_changeset) |> invalidate_billing_plan_cache(user) do
      {:ok, user} ->
        {:ok_found_user, user}

      {:error, changeset} ->
        {:error, changeset}
    end
  end

  defp update_user_by_provider_id(user, auth_params) do
    updated_changeset = user_changeset(user, drop_managed_settings(auth_params, user))

    case Repo.update(updated_changeset) |> invalidate_billing_plan_cache(user) do
      {:ok, user} ->
        {:ok_found_user, user}

      {:error, changeset} ->
        {:error, changeset}
    end
  end

  def change_user_preferences(user_preferences, attrs \\ %{}) do
    (user_preferences || %UserPreferences{})
    |> UserPreferences.changeset(attrs)
  end

  def update_user_with_preferences(user_or_team_user, attrs)
      when user_or_team_user.__struct__ in [User, TeamUser] do
    user_or_team_user
    |> Ecto.Changeset.cast(attrs, [])
    |> Ecto.Changeset.cast_embed(:preferences, required: true)
    |> Repo.update()
    |> invalidate_query_context()
  end

  defp invalidate_query_context({:ok, %User{} = user} = result) do
    QueryContext.invalidate_user(user)
    result
  end

  defp invalidate_query_context(result), do: result

  def change_owner(%TeamUser{} = team_user, %User{} = user) do
    new_user =
      Map.take(team_user, [
        :email,
        :provider,
        :email_preferred,
        :name,
        :image,
        :phone,
        :valid_google_account,
        :provider_uid
      ])

    update_user_all_fields(user, drop_managed_settings(new_user, user))
  end

  @spec drop_managed_settings(map(), User.t()) :: map()
  defp drop_managed_settings(params, %User{managed_by: managed_by}) when is_binary(managed_by),
    do: Map.drop(params, User.account_settings_fields())

  defp drop_managed_settings(params, _user), do: params
end
