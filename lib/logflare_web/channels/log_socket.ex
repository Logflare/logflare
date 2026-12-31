defmodule LogflareWeb.LogSocket do
  use Phoenix.Socket

  alias Logflare.OauthAccessTokens.OauthAccessToken
  alias Logflare.User
  alias LogflareWeb.Plugs.VerifyApiAccess

  channel "logs:*", LogflareWeb.LogChannel
  channel "logs:erlang:*", LogflareWeb.LogChannel
  channel "logs:erlang:logger:*", LogflareWeb.LogChannel
  channel "logs:erlang:lager:*", LogflareWeb.LogChannel
  channel "logs:elixir:*", LogflareWeb.LogChannel
  channel "logs:elixir:logger:*", LogflareWeb.LogChannel
  channel "logs:javascript:node:*", LogflareWeb.LogChannel

  def connect(%{"access_token" => access_token}, socket) when is_binary(access_token),
    do: connect_with(access_token, socket)

  def connect(%{"api_key" => api_key}, socket) when is_binary(api_key),
    do: connect_with(api_key, socket)

  def connect(_params, _socket) do
    :error
  end

  @doc """
  Identifies the user again with the credential that opened the socket.

  A socket can stay open for a long time, so the credential may have been revoked since. The token
  is `nil` for an account API key.
  """
  @spec identify(Phoenix.Socket.t()) ::
          {:ok, OauthAccessToken.t() | nil, User.t()} | {:error, atom()}
  def identify(%{assigns: %{credential: credential}}),
    do: VerifyApiAccess.identify_requestor(credential.(), [])

  defp connect_with(credential, socket) do
    # Wrapped in a function so that a crash report of the channel does not print it.
    socket = assign(socket, :credential, fn -> credential end)

    case identify(socket) do
      {:ok, _token, user} -> {:ok, assign(socket, :user, user)}
      {:error, _reason} -> :error
    end
  end

  def id(socket), do: "log_socket:user:#{socket.assigns.user.id}"
end
