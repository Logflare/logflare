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

  alias Logflare.Repo

  @max_length 64
  @format ~r/\A[A-Za-z0-9][A-Za-z0-9._-]*\z/

  @type resource :: %{
          required(:__struct__) => module(),
          required(:id) => pos_integer() | nil,
          required(:managed_by) => String.t() | nil,
          optional(atom()) => any()
        }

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
