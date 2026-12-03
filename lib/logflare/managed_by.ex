defmodule Logflare.ManagedBy do
  @moduledoc """
  Marks a resource as managed by an external tool, such as an infrastructure as code (IaC)
  tool.

  Alerts, endpoints and sources have a nullable `managed_by` string and a nullable
  `managed_by_url`. When `managed_by` is set, the web UI locks the resource: it cannot edit
  or delete it. The notice names the tool and links to `managed_by_url`, for example the
  repository that holds the resource definition. The management API is not locked, so the
  tool keeps full access.

  To unlock a resource, set `managed_by` to `null` through the API, or use the Unlock
  button in the web UI. The button calls `unlock/1`.

  The UI layer calls this module. The contexts do not, because the API shares their write
  functions. A context only checks the lock when a UI caller asks for it with an option.
  """

  import Ecto.Changeset
  import Ecto.Query, only: [from: 2]

  alias Logflare.Alerting.AlertQuery
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.Repo
  alias Logflare.Rules.Rule
  alias Logflare.Sources.Source

  @max_length 64
  @max_url_length 2048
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

  @type user :: {:alert | :endpoint | :source, String.t(), String.t() | nil}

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
  Returns the confirm text of the Unlock button.

      iex> Logflare.ManagedBy.unlock_confirm(%{managed_by: "logflare-iac"})
      "Unlock this resource? The web UI can then edit it. If logflare-iac still manages it, its next apply locks the resource again and replaces your changes."
  """
  @spec unlock_confirm(lock()) :: String.t()
  def unlock_confirm(%{managed_by: managed_by}) when is_binary(managed_by) do
    "Unlock this resource? The web UI can then edit it. If #{managed_by} still manages it, its next apply locks the resource again and replaces your changes."
  end

  @doc """
  Lists the managed resources that use a backend, read from the primary database.

  A backend delete cascades to the resources that use it. It detaches alerts, clears the
  backend of endpoints and deletes the routing rules of sources. The UI calls this function
  before it deletes a backend, and refuses the delete when the list is not empty. The list
  holds the type, the name and the `managed_by_url` of:

    * each managed alert that sends to the backend,
    * each managed endpoint that queries the backend,
    * each managed source that has a routing rule to the backend.
  """
  @spec managed_users_of_backend(pos_integer()) :: [user()]
  def managed_users_of_backend(backend_id) when is_integer(backend_id) do
    alerts =
      from(a in AlertQuery,
        join: ab in "alert_queries_backends",
        on: ab.alert_query_id == a.id,
        where: ab.backend_id == ^backend_id and not is_nil(a.managed_by),
        order_by: a.name,
        select: {:alert, a.name, a.managed_by_url}
      )

    endpoints =
      from(e in EndpointQuery,
        where: e.backend_id == ^backend_id and not is_nil(e.managed_by),
        order_by: e.name,
        select: {:endpoint, e.name, e.managed_by_url}
      )

    sources =
      from(s in Source,
        join: r in Rule,
        on: r.source_id == s.id,
        where: r.backend_id == ^backend_id and not is_nil(s.managed_by),
        distinct: true,
        order_by: s.name,
        select: {:source, s.name, s.managed_by_url}
      )

    Repo.with_primary(fn -> Repo.all(alerts) ++ Repo.all(endpoints) ++ Repo.all(sources) end)
  end

  @doc """
  Lists the other managed sources that have a routing rule into a source, read from the
  primary database.

  A source delete cascades to the routing rules that sink into it, also when another source
  owns the rule. The UI calls this function before it deletes a source, and refuses the
  delete when the list is not empty.
  """
  @spec managed_sources_routing_to(Source.t()) :: [user()]
  def managed_sources_routing_to(%Source{id: id, token: token}) do
    query =
      from(s in Source,
        join: r in Rule,
        on: r.source_id == s.id,
        where: r.sink == ^token and s.id != ^id and not is_nil(s.managed_by),
        distinct: true,
        order_by: s.name,
        select: {:source, s.name, s.managed_by_url}
      )

    Repo.with_primary(fn -> Repo.all(query) end)
  end

  @doc """
  Returns the UI message that explains why a backend or a source cannot be deleted. It links
  the `managed_by_url` of each managed resource that has one. The result is safe HTML.

      iex> [{:alert, "prod.errors", nil}, {:endpoint, "logs.all", nil}]
      ...> |> Logflare.ManagedBy.in_use_notice("backend")
      ...> |> Phoenix.HTML.safe_to_string()
      "Managed resources use this backend: alert &quot;prod.errors&quot;, endpoint &quot;logs.all&quot;. Change them in code before you delete the backend."
  """
  @spec in_use_notice([user(), ...], String.t()) :: Phoenix.HTML.safe()
  def in_use_notice([_ | _] = users, noun) when is_binary(noun) do
    Phoenix.HTML.html_escape([
      "Managed resources use this #{noun}: ",
      Enum.map_intersperse(users, ", ", &user_name/1),
      ". Change them in code before you delete the #{noun}."
    ])
  end

  @spec user_name(user()) :: [String.t() | Phoenix.HTML.safe()]
  defp user_name({type, name, nil}), do: [~s(#{type} "#{name}")]
  defp user_name({type, name, url}), do: [~s(#{type} "#{name}" \(), repo_link(url), ")"]

  @doc """
  Returns the UI notice for a managed resource or a lock. It names the tool, and links to
  `managed_by_url` when it is set. The result is safe HTML: the tool name and the URL are
  escaped.

      iex> %{managed_by: "logflare-iac", managed_by_url: nil}
      ...> |> Logflare.ManagedBy.notice()
      ...> |> Phoenix.HTML.safe_to_string()
      "Managed by logflare-iac. Change it in code, not here."

      iex> %{managed_by: "logflare-iac", managed_by_url: "https://github.com/acme/infra"}
      ...> |> Logflare.ManagedBy.notice()
      ...> |> Phoenix.HTML.safe_to_string()
      ~s(Managed by logflare-iac. Change it in code: <a href="https://github.com/acme/infra" target="_blank" rel="noopener noreferrer">https://github.com/acme/infra</a>)
  """
  @spec notice(lock()) :: Phoenix.HTML.safe()
  def notice(%{managed_by: managed_by} = lock) when is_binary(managed_by) do
    case Map.get(lock, :managed_by_url) do
      url when is_binary(url) ->
        Phoenix.HTML.html_escape([
          "Managed by ",
          managed_by,
          ". Change it in code: ",
          repo_link(url)
        ])

      nil ->
        Phoenix.HTML.html_escape(["Managed by ", managed_by, ". Change it in code, not here."])
    end
  end

  @spec repo_link(String.t()) :: Phoenix.HTML.safe()
  defp repo_link(url) do
    {:safe, escaped} = Phoenix.HTML.html_escape(url)

    {:safe,
     [
       ~s(<a href="),
       escaped,
       ~s(" target="_blank" rel="noopener noreferrer">),
       escaped,
       "</a>"
     ]}
  end

  @doc """
  Casts and validates `managed_by` and `managed_by_url` for the API changesets.

  The cast keeps an empty string, so `""` fails validation. Only `null` clears a field.
  `managed_by` has at most #{@max_length} characters: a letter or digit first, then letters,
  digits, `.`, `_` or `-`. `managed_by_url` is an absolute `https://` URL with a host, at
  most #{@max_url_length} characters.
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
  end

  @spec url_errors(:managed_by_url, String.t()) :: [{:managed_by_url, String.t()}]
  defp url_errors(:managed_by_url, url) do
    case URI.new(url) do
      {:ok, %URI{scheme: "https", host: host}} when is_binary(host) and host != "" -> []
      _ -> [managed_by_url: "must be an absolute https URL"]
    end
  end

  @doc """
  Removes `managed_by` and `managed_by_url` from UI form params, so the UI cannot set or
  clear them.

      iex> Logflare.ManagedBy.drop_params(%{"name" => "a", "managed_by" => "x", "managed_by_url" => "y"})
      %{"name" => "a"}
  """
  @spec drop_params(map()) :: map()
  def drop_params(params) when is_map(params),
    do: Map.drop(params, ["managed_by", "managed_by_url"])
end
