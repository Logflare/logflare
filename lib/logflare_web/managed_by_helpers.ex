defmodule LogflareWeb.ManagedByHelpers do
  @moduledoc """
  UI text, HTML and flash helpers for resources that an IaC tool manages. The data rules
  are in `Logflare.ManagedBy`.

  Every text that names the tool or links `managed_by_url` is safe HTML: the tool name and
  the URL are escaped, and the link opens in a new tab with `rel="noopener noreferrer"`.
  """

  alias Logflare.ManagedBy
  alias Phoenix.LiveView.Socket

  @doc """
  Returns the UI notice for a managed resource or a lock. It names the tool, and links to
  `managed_by_url` when it is set.

      iex> %{managed_by: "logflare-iac", managed_by_url: nil}
      ...> |> LogflareWeb.ManagedByHelpers.notice()
      ...> |> Phoenix.HTML.safe_to_string()
      "Managed by logflare-iac. Change it in code, not here."

      iex> %{managed_by: "logflare-iac", managed_by_url: "https://github.com/acme/infra"}
      ...> |> LogflareWeb.ManagedByHelpers.notice()
      ...> |> Phoenix.HTML.safe_to_string()
      ~s(Managed by logflare-iac. Change it in code: <a href="https://github.com/acme/infra" target="_blank" rel="noopener noreferrer">https://github.com/acme/infra</a>)
  """
  @spec notice(ManagedBy.lock()) :: Phoenix.HTML.safe()
  def notice(%{managed_by: managed_by} = lock) when is_binary(managed_by),
    do: notice_html(["Managed by ", managed_by, ". Change it in code"], lock)

  @spec notice_html([String.t()], ManagedBy.lock()) :: Phoenix.HTML.safe()
  defp notice_html(text, lock) do
    case Map.get(lock, :managed_by_url) do
      url when is_binary(url) -> Phoenix.HTML.html_escape([text, ": ", repo_link(url)])
      nil -> Phoenix.HTML.html_escape([text, ", not here."])
    end
  end

  @doc """
  Returns the UI notice for a managed account. It names the tool, and links to
  `managed_by_url` when it is set.

      iex> %{managed_by: "logflare-iac", managed_by_url: nil}
      ...> |> LogflareWeb.ManagedByHelpers.account_notice()
      ...> |> Phoenix.HTML.safe_to_string()
      "This account is managed by logflare-iac. Create sources, endpoints and alerts and change the account settings in code, not here."
  """
  @spec account_notice(ManagedBy.lock()) :: Phoenix.HTML.safe()
  def account_notice(%{managed_by: managed_by} = lock) when is_binary(managed_by) do
    notice_html(
      [
        "This account is managed by ",
        managed_by,
        ". Create sources, endpoints and alerts and change the account settings in code"
      ],
      lock
    )
  end

  @doc """
  Returns the UI notice for the team members of a managed account. It names the tool, and
  links to `managed_by_url` when it is set.

      iex> %{managed_by: "logflare-iac", managed_by_url: nil}
      ...> |> LogflareWeb.ManagedByHelpers.team_members_notice()
      ...> |> Phoenix.HTML.safe_to_string()
      "This account is managed by logflare-iac. Add and remove team members in code, not here."
  """
  @spec team_members_notice(ManagedBy.lock()) :: Phoenix.HTML.safe()
  def team_members_notice(%{managed_by: managed_by} = lock) when is_binary(managed_by) do
    notice_html(
      ["This account is managed by ", managed_by, ". Add and remove team members in code"],
      lock
    )
  end

  @doc """
  Returns the confirm text of the Unlock button.

      iex> LogflareWeb.ManagedByHelpers.unlock_confirm(%{managed_by: "logflare-iac"})
      "Unlock this resource? The web UI can then edit it. If logflare-iac still manages it, its next apply locks the resource again and replaces your changes."
  """
  @spec unlock_confirm(ManagedBy.lock()) :: String.t()
  def unlock_confirm(%{managed_by: managed_by}) when is_binary(managed_by) do
    "Unlock this resource? The web UI can then edit it. If #{managed_by} still manages it, its next apply locks the resource again and replaces your changes."
  end

  @doc """
  Returns the confirm text of the Unlock button of the account.

      iex> LogflareWeb.ManagedByHelpers.account_unlock_confirm(%{managed_by: "logflare-iac"})
      "Unlock this account? The web UI can then create sources, endpoints and alerts and change the account settings. If logflare-iac still manages the account, its next apply locks it again."
  """
  @spec account_unlock_confirm(ManagedBy.lock()) :: String.t()
  def account_unlock_confirm(%{managed_by: managed_by}) when is_binary(managed_by) do
    "Unlock this account? The web UI can then create sources, endpoints and alerts and change the account settings. If #{managed_by} still manages the account, its next apply locks it again."
  end

  @doc """
  Returns the UI message that explains why a backend or a source cannot be deleted. It names
  the listed managed dependents, links the `managed_by_url` of each one that has one, and
  counts the dependents that it does not list.

      iex> {[{:alert, "prod.errors", nil}, {:endpoint, "logs.all", nil}], 2}
      ...> |> LogflareWeb.ManagedByHelpers.dependents_notice("backend")
      ...> |> Phoenix.HTML.safe_to_string()
      "Managed resources depend on this backend: alert &quot;prod.errors&quot;, endpoint &quot;logs.all&quot;. Change them in code before you delete the backend."

      iex> {[{:source, "a", nil}], 3}
      ...> |> LogflareWeb.ManagedByHelpers.dependents_notice("source")
      ...> |> Phoenix.HTML.safe_to_string()
      "Managed resources depend on this source: source &quot;a&quot; and 2 more. Change them in code before you delete the source."
  """
  @spec dependents_notice(ManagedBy.dependents(), String.t()) :: Phoenix.HTML.safe()
  def dependents_notice({[_ | _] = dependents, total}, noun) when is_binary(noun) do
    Phoenix.HTML.html_escape([
      "Managed resources depend on this #{noun}: ",
      Enum.map_intersperse(dependents, ", ", &dependent_name/1),
      more(total - length(dependents)),
      ". Change them in code before you delete the #{noun}."
    ])
  end

  @spec more(non_neg_integer()) :: String.t()
  defp more(0), do: ""
  defp more(count), do: " and #{count} more"

  @spec dependent_name(ManagedBy.dependent()) :: [String.t() | Phoenix.HTML.safe()]
  defp dependent_name({type, name, nil}), do: [~s(#{type} "#{name}")]

  defp dependent_name({type, name, url}),
    do: [~s(#{type} "#{name}" \(), repo_link(url), ")"]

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
  Puts the notice of a managed resource as the error flash, on a LiveView socket or on a
  controller conn.
  """
  @spec put_managed_flash(Socket.t(), ManagedBy.lock()) :: Socket.t()
  @spec put_managed_flash(Plug.Conn.t(), ManagedBy.lock()) :: Plug.Conn.t()
  def put_managed_flash(%Socket{} = socket, lock),
    do: Phoenix.LiveView.put_flash(socket, :error, notice(lock))

  def put_managed_flash(%Plug.Conn{} = conn, lock),
    do: Phoenix.Controller.put_flash(conn, :error, notice(lock))

  @doc """
  Puts the notice of a managed account as the error flash, on a LiveView socket or on a
  controller conn.
  """
  @spec put_managed_account_flash(Socket.t(), ManagedBy.lock()) :: Socket.t()
  @spec put_managed_account_flash(Plug.Conn.t(), ManagedBy.lock()) :: Plug.Conn.t()
  def put_managed_account_flash(%Socket{} = socket, lock),
    do: Phoenix.LiveView.put_flash(socket, :error, account_notice(lock))

  def put_managed_account_flash(%Plug.Conn{} = conn, lock),
    do: Phoenix.Controller.put_flash(conn, :error, account_notice(lock))

  @doc """
  Removes `managed_by` and `managed_by_url` from UI form params, so the UI cannot set or
  clear them.

      iex> LogflareWeb.ManagedByHelpers.drop_params(%{"name" => "a", "managed_by" => "x", "managed_by_url" => "y"})
      %{"name" => "a"}
  """
  @spec drop_params(map()) :: map()
  def drop_params(params) when is_map(params),
    do: Map.drop(params, ["managed_by", "managed_by_url"])
end
