defmodule LogflareWeb.SourceChannel do
  @moduledoc false
  use LogflareWeb, :channel

  import Logflare.Utils.Guards, only: [is_non_empty_binary: 1]

  alias Logflare.Admin
  alias Logflare.Sources.Cache, as: SourcesCache
  alias Logflare.Sources.Source

  def join("source:" <> source_token, _payload, socket) do
    if authorized?(source_token, socket) do
      {:ok, socket}
    else
      {:error, %{reason: "Not authorized!"}}
    end
  end

  defp authorized?(source_token, socket) do
    cond do
      socket.assigns == %{} ->
        false

      socket.assigns[:public_token] ->
        with {:ok, ^source_token} <- Ecto.UUID.cast(source_token),
             %Source{public_token: pt} when is_non_empty_binary(pt) <-
               SourcesCache.get_by(token: source_token) do
          Plug.Crypto.secure_compare(pt, socket.assigns.public_token)
        else
          _ -> false
        end

      socket.assigns[:user] ->
        Enum.any?(socket.assigns[:user].sources, &(to_string(&1.token) == source_token)) or
          (socket.assigns[:admin?] == true and Admin.admin?(socket.assigns[:user].email))

      true ->
        false
    end
  end
end
