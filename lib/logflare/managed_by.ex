defmodule Logflare.ManagedBy do
  @moduledoc """
  Marks a resource as managed by an external tool, such as an infrastructure as code (IaC)
  tool.

  Alerts, endpoints and sources have a nullable `managed_by` string. When it is set, the
  web UI locks the resource: it cannot edit or delete it. The management API is not
  locked, so the tool keeps full access. Setting `managed_by` to `null` through the API
  unlocks the resource.

  This module is the single predicate for that lock. The UI layer calls it. The contexts
  do not, because the API shares their write functions.
  """

  import Ecto.Changeset
  import Ecto.Query, only: [from: 2]

  alias Logflare.Alerting.AlertQuery
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.Repo
  alias Logflare.Rules.Rule
  alias Logflare.Sources.Source

  @max_length 64
  @format ~r/\A[A-Za-z0-9][A-Za-z0-9._-]*\z/

  @type resource :: %{
          required(:__struct__) => module(),
          required(:id) => pos_integer() | nil,
          required(:managed_by) => String.t() | nil,
          optional(atom()) => any()
        }

  @type backend_user :: {:alert | :endpoint | :source, String.t()}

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
  Reads the current `managed_by` of a stored resource from the primary database.

  Returns `:ok` when the resource is not managed, or not stored yet. Returns
  `{:error, {:managed, managed_by}}` when it is managed. UI handlers call it before a
  write, so a socket or page that loaded the resource before an IaC apply cannot
  overwrite it.
  """
  @spec check_unmanaged(resource() | nil) :: :ok | {:error, {:managed, String.t()}}
  def check_unmanaged(nil), do: :ok
  def check_unmanaged(%{id: nil}), do: :ok

  def check_unmanaged(%schema{id: id}) do
    query = from(r in schema, where: r.id == ^id, select: r.managed_by)

    case Repo.with_primary(fn -> Repo.one(query) end) do
      managed_by when is_binary(managed_by) -> {:error, {:managed, managed_by}}
      nil -> :ok
    end
  end

  @doc """
  Lists the managed resources that use a backend, read from the primary database.

  A backend delete cascades to the resources that use it. It detaches alerts, clears the
  backend of endpoints and deletes the routing rules of sources. The UI calls this function
  before it deletes a backend, and refuses the delete when the list is not empty. The list
  holds:

    * each managed alert that sends to the backend,
    * each managed endpoint that queries the backend,
    * each managed source that has a routing rule to the backend.
  """
  @spec managed_users_of_backend(pos_integer()) :: [backend_user()]
  def managed_users_of_backend(backend_id) when is_integer(backend_id) do
    alerts =
      from(a in AlertQuery,
        join: ab in "alert_queries_backends",
        on: ab.alert_query_id == a.id,
        where: ab.backend_id == ^backend_id and not is_nil(a.managed_by),
        order_by: a.name,
        select: a.name
      )

    endpoints =
      from(e in EndpointQuery,
        where: e.backend_id == ^backend_id and not is_nil(e.managed_by),
        order_by: e.name,
        select: e.name
      )

    sources =
      from(s in Source,
        join: r in Rule,
        on: r.source_id == s.id,
        where: r.backend_id == ^backend_id and not is_nil(s.managed_by),
        distinct: true,
        order_by: s.name,
        select: s.name
      )

    Repo.with_primary(fn ->
      Enum.map(Repo.all(alerts), &{:alert, &1}) ++
        Enum.map(Repo.all(endpoints), &{:endpoint, &1}) ++
        Enum.map(Repo.all(sources), &{:source, &1})
    end)
  end

  @doc """
  Returns the UI message that explains why a backend cannot be deleted.

      iex> Logflare.ManagedBy.backend_in_use_notice([{:alert, "prod.errors"}, {:endpoint, "logs.all"}])
      ~s(Managed resources use this backend: alert "prod.errors", endpoint "logs.all". Change them in code before you delete the backend.)
  """
  @spec backend_in_use_notice([backend_user(), ...]) :: String.t()
  def backend_in_use_notice([_ | _] = users) do
    names = Enum.map_join(users, ", ", fn {type, name} -> ~s(#{type} "#{name}") end)

    "Managed resources use this backend: #{names}. Change them in code before you delete the backend."
  end

  @doc """
  Returns the UI notice for a managed resource or a `managed_by` value.

      iex> Logflare.ManagedBy.notice(%{managed_by: "logflare-iac"})
      "Managed by logflare-iac. Change it in code, not here."

      iex> Logflare.ManagedBy.notice("logflare-iac")
      "Managed by logflare-iac. Change it in code, not here."
  """
  @spec notice(map() | String.t()) :: String.t()
  def notice(%{managed_by: managed_by}), do: notice(managed_by)

  def notice(managed_by) when is_binary(managed_by),
    do: "Managed by #{managed_by}. Change it in code, not here."

  @doc """
  Validates the `managed_by` change: at most #{@max_length} characters, a letter or digit
  first, then letters, digits, `.`, `_` or `-`.
  """
  @spec validate(Ecto.Changeset.t()) :: Ecto.Changeset.t()
  def validate(changeset) do
    changeset
    |> validate_length(:managed_by, max: @max_length)
    |> validate_format(:managed_by, @format,
      message: "must start with a letter or digit and contain only letters, digits, . _ or -"
    )
  end

  @doc """
  Removes `managed_by` from UI form params, so the UI cannot set or clear it.

      iex> Logflare.ManagedBy.drop_param(%{"name" => "a", "managed_by" => "x"})
      %{"name" => "a"}
  """
  @spec drop_param(map()) :: map()
  def drop_param(params) when is_map(params), do: Map.delete(params, "managed_by")
end
