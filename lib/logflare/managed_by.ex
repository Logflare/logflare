defmodule Logflare.ManagedBy do
  @moduledoc """
  Marks a resource as managed by an external tool, such as an infrastructure as code (IaC)
  tool.

  Alerts, endpoints and sources have a nullable `managed_by` string and a nullable
  `managed_by_url`. When `managed_by` is set, the web UI locks the resource: it cannot edit
  or delete it. The management API is not locked, so the tool keeps full access.

  To unlock a resource, set `managed_by` and `managed_by_url` to `null` through the API, or
  use the Unlock button in the web UI. The button calls `unlock/1`.

  The account (`Logflare.User`) has the same two fields, set through `PUT /api/account`.
  While the account is managed, the web UI cannot create sources, endpoints or alerts, and
  cannot change the account settings or the team name. Existing resources keep their own
  lock.

  This module holds the data rules. `LogflareWeb.ManagedByHelpers` holds the UI text and the
  flash helpers. The UI layer calls this module. The contexts do not, because the API shares
  their write functions. A context only checks the lock when a UI caller asks for it with an
  option.

  The dependent checks (`managed_dependents_of_backend/1`, `managed_dependents_of_source/1`)
  run before a UI delete. They are not atomic with a concurrent IaC apply: a dependent that
  the API adds after the check can still lose its link to the delete.
  """

  import Ecto.Changeset
  import Ecto.Query, only: [from: 2, subquery: 1, union_all: 2]

  alias Logflare.Alerting.AlertQuery
  alias Logflare.Backends.Backend
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.Repo
  alias Logflare.Rules.Rule
  alias Logflare.Sources.Source
  alias Logflare.User

  @max_length 64
  @max_url_length 2048
  @max_dependents 5
  @format ~r/\A[A-Za-z0-9][A-Za-z0-9._-]*\z/
  @fields [:managed_by, :managed_by_url]

  @type resource :: %{
          required(:__struct__) => module(),
          required(:id) => pos_integer() | nil,
          required(:managed_by) => String.t() | nil,
          required(:managed_by_url) => String.t() | nil,
          optional(atom()) => any()
        }

  @type lock :: %{
          required(:managed_by) => String.t(),
          optional(:managed_by_url) => String.t() | nil,
          optional(atom()) => any()
        }

  @type dependent :: {:alert | :endpoint | :source, String.t(), String.t() | nil}

  @typedoc """
  The first #{@max_dependents} managed dependents, by type and name, and the total count.
  """
  @type dependents :: {[dependent()], non_neg_integer()}

  @doc """
  Returns `true` when the resource has a `managed_by` value.

      iex> Logflare.ManagedBy.managed?(%{managed_by: "logflare-iac"})
      true

      iex> Logflare.ManagedBy.managed?(%{managed_by: nil})
      false
  """
  @spec managed?(map() | nil) :: boolean()
  def managed?(%{managed_by: managed_by}) when is_binary(managed_by), do: true
  def managed?(_resource), do: false

  @doc """
  Reads the current `managed_by` and `managed_by_url` of a stored resource from the primary
  database.

  Returns `:ok` when the resource is not managed, or not stored yet. Returns
  `{:error, {:managed, lock}}` when it is managed. UI handlers call it before a write, so a
  socket or page that loaded the resource before an IaC apply cannot overwrite it.
  """
  @spec check_unmanaged(resource() | nil) :: :ok | {:error, {:managed, lock()}}
  def check_unmanaged(nil), do: :ok
  def check_unmanaged(%{id: nil}), do: :ok

  def check_unmanaged(%schema{id: id}) do
    query =
      from(r in schema,
        where: r.id == ^id,
        select: %{managed_by: r.managed_by, managed_by_url: r.managed_by_url}
      )

    case Repo.with_primary(fn -> Repo.one(query) end) do
      nil -> :ok
      stored -> check_loaded(stored)
    end
  end

  @doc """
  Checks a resource that the caller already read, for example under a row lock in a
  transaction.

      iex> Logflare.ManagedBy.check_loaded(%{managed_by: nil, managed_by_url: nil})
      :ok

      iex> Logflare.ManagedBy.check_loaded(%{managed_by: "logflare-iac", managed_by_url: nil})
      {:error, {:managed, %{managed_by: "logflare-iac", managed_by_url: nil}}}
  """
  @spec check_loaded(map()) :: :ok | {:error, {:managed, lock()}}
  def check_loaded(%{managed_by: managed_by} = resource) when is_binary(managed_by),
    do: {:error, {:managed, Map.take(resource, @fields)}}

  def check_loaded(_resource), do: :ok

  @doc """
  Checks a row that the caller locked when the options have `guard_managed: true`. The web
  UI passes the option to a context write. The management API does not, so it can always
  write.

      iex> Logflare.ManagedBy.guard_loaded(%{managed_by: "logflare-iac", managed_by_url: nil}, [])
      :ok
  """
  @spec guard_loaded(map(), keyword()) :: :ok | {:error, {:managed, lock()}}
  def guard_loaded(resource, opts) do
    if Keyword.get(opts, :guard_managed, false), do: check_loaded(resource), else: :ok
  end

  @doc """
  Clears `managed_by` and `managed_by_url`, so the web UI can edit the resource again.

  Only the Unlock button of the web UI calls it. The normal UI changesets cannot set or
  clear these fields. If an IaC tool still manages the resource, its next apply locks the
  resource again.
  """
  @spec unlock(resource()) :: {:ok, resource()} | {:error, Ecto.Changeset.t()}
  def unlock(%_{} = resource) do
    resource
    |> unlock_changeset()
    |> Repo.update()
  end

  @spec unlock_changeset(resource()) :: Ecto.Changeset.t()
  defp unlock_changeset(resource) do
    resource
    |> change()
    |> force_change(:managed_by, nil)
    |> force_change(:managed_by_url, nil)
  end

  @doc """
  Reads the `managed_by` and `managed_by_url` of the account from the primary database.

  Returns `{:error, {:managed_account, lock}}` when the account is managed. The web UI calls
  it before it creates a source, an endpoint or an alert.
  """
  @spec check_account_unmanaged(User.t()) :: :ok | {:error, {:managed_account, lock()}}
  def check_account_unmanaged(%User{} = account) do
    case check_unmanaged(account) do
      :ok -> :ok
      {:error, {:managed, lock}} -> {:error, {:managed_account, lock}}
    end
  end

  @doc """
  Checks a web UI save. A new resource (`nil` or no `id`) needs an unmanaged account. A
  stored resource needs to be unmanaged itself, also while the account is managed.
  """
  @spec check_writable(resource() | nil, User.t()) ::
          :ok | {:error, {:managed, lock()} | {:managed_account, lock()}}
  def check_writable(nil, account), do: check_account_unmanaged(account)
  def check_writable(%{id: nil}, account), do: check_account_unmanaged(account)
  def check_writable(resource, _account), do: check_unmanaged(resource)

  @doc """
  Checks a web UI update of the account settings, read from the primary database.

  Returns `{:error, {:managed_account, lock}}` when the account is managed and the params
  change an account setting or the team name (see `Logflare.User.account_settings_fields/0`).
  Other fields, such as `phone`, stay editable.
  """
  @spec check_account_settings(User.t(), map()) :: :ok | {:error, {:managed_account, lock()}}
  def check_account_settings(%User{id: id}, params) when is_map(params) do
    fn -> User |> Repo.get(id) |> Repo.preload(:team) end
    |> Repo.with_primary()
    |> check_stored_settings(params)
  end

  @spec check_stored_settings(User.t() | nil, map()) :: :ok | {:error, {:managed_account, lock()}}
  defp check_stored_settings(%User{managed_by: managed_by} = stored, params)
       when is_binary(managed_by) do
    case User.changes_account_settings?(stored, params) do
      true -> {:error, {:managed_account, Map.take(stored, @fields)}}
      false -> :ok
    end
  end

  defp check_stored_settings(_stored, _params), do: :ok

  @doc """
  Lists the managed dependents of a backend in the account of the backend, read from the
  primary database.

  A backend delete cascades to its dependents. It detaches alerts, clears the backend of
  endpoints and deletes the routing rules of sources. The UI calls this function before it
  deletes a backend, and refuses the delete when a managed dependent exists. The dependents
  are:

    * each managed alert that sends to the backend,
    * each managed endpoint that queries the backend,
    * each managed source that has a routing rule to the backend.

  Returns the first #{@max_dependents} by type and name, and the total count. A dependent in
  another account does not count.
  """
  @spec managed_dependents_of_backend(Backend.t()) :: dependents()
  def managed_dependents_of_backend(%Backend{id: backend_id, user_id: user_id}) do
    alerts =
      from(a in AlertQuery,
        join: ab in "alert_queries_backends",
        on: ab.alert_query_id == a.id,
        where: ab.backend_id == ^backend_id and a.user_id == ^user_id,
        where: not is_nil(a.managed_by),
        select: %{rank: 1, name: a.name, url: a.managed_by_url}
      )

    endpoints =
      from(e in EndpointQuery,
        where: e.backend_id == ^backend_id and e.user_id == ^user_id,
        where: not is_nil(e.managed_by),
        select: %{rank: 2, name: e.name, url: e.managed_by_url}
      )

    sources =
      from(s in Source,
        join: r in Rule,
        on: r.source_id == s.id,
        where: r.backend_id == ^backend_id and s.user_id == ^user_id,
        where: not is_nil(s.managed_by),
        distinct: true,
        select: %{rank: 3, name: s.name, url: s.managed_by_url}
      )

    alerts
    |> union_all(^endpoints)
    |> union_all(^sources)
    |> first_dependents()
  end

  @doc """
  Lists the other managed sources in the account of a source that have a routing rule into
  it, read from the primary database.

  A source delete cascades to the routing rules that sink into it, also when another source
  owns the rule. The UI calls this function before it deletes a source, and refuses the
  delete when a managed dependent exists. Returns the first #{@max_dependents} by name, and
  the total count. A source in another account does not count.
  """
  @spec managed_dependents_of_source(Source.t()) :: dependents()
  def managed_dependents_of_source(%Source{id: id, token: token, user_id: user_id}) do
    from(s in Source,
      join: r in Rule,
      on: r.source_id == s.id,
      where: r.sink == ^token and s.id != ^id and s.user_id == ^user_id,
      where: not is_nil(s.managed_by),
      distinct: true,
      select: %{rank: 3, name: s.name, url: s.managed_by_url}
    )
    |> first_dependents()
  end

  @spec first_dependents(Ecto.Query.t()) :: dependents()
  defp first_dependents(query) do
    first =
      from(d in subquery(query),
        order_by: [d.rank, d.name],
        limit: @max_dependents,
        select: {d.rank, d.name, d.url, over(count(), [])}
      )

    case Repo.with_primary(fn -> Repo.all(first) end) do
      [] ->
        {[], 0}

      [{_rank, _name, _url, total} | _rest] = rows ->
        {Enum.map(rows, fn {rank, name, url, _total} -> {dependent_type(rank), name, url} end),
         total}
    end
  end

  @spec dependent_type(1..3) :: :alert | :endpoint | :source
  defp dependent_type(1), do: :alert
  defp dependent_type(2), do: :endpoint
  defp dependent_type(3), do: :source

  @doc """
  Casts and validates `managed_by` and `managed_by_url` for the API changesets.

  The cast keeps an empty string, so `""` fails validation. Only `null` clears a field.
  `managed_by` has at most #{@max_length} characters: a letter or digit first, then letters,
  digits, `.`, `_` or `-`. `managed_by_url` is an absolute `http://` or `https://` URL with a
  host, at most #{@max_url_length} characters. `managed_by_url` needs `managed_by`.
  """
  @spec cast_and_validate(Ecto.Changeset.t(), map()) :: Ecto.Changeset.t()
  def cast_and_validate(changeset, attrs) do
    changeset
    |> cast(attrs, @fields, empty_values: [])
    |> validate_length(:managed_by, max: @max_length)
    |> validate_format(:managed_by, @format,
      message: "must start with a letter or digit and contain only letters, digits, . _ or -"
    )
    |> validate_length(:managed_by_url, max: @max_url_length)
    |> validate_change(:managed_by_url, &url_errors/2)
    |> validate_url_owner()
  end

  @spec url_errors(:managed_by_url, String.t()) :: [{:managed_by_url, String.t()}]
  defp url_errors(:managed_by_url, url) do
    case URI.new(url) do
      {:ok, %URI{scheme: scheme, host: host}}
      when scheme in ["http", "https"] and is_binary(host) and host != "" ->
        []

      _ ->
        [managed_by_url: "must be an absolute http or https URL"]
    end
  end

  @spec validate_url_owner(Ecto.Changeset.t()) :: Ecto.Changeset.t()
  defp validate_url_owner(changeset) do
    case {get_field(changeset, :managed_by), get_field(changeset, :managed_by_url)} do
      {nil, url} when is_binary(url) ->
        add_error(changeset, :managed_by, "is required when managed_by_url is set")

      _ ->
        changeset
    end
  end
end
