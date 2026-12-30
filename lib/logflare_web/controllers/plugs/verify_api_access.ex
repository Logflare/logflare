defmodule LogflareWeb.Plugs.VerifyApiAccess do
  @moduledoc """
  Verifies if a user has access to a requested resource.

  Assigns the token's associated user if the token is provided

  Authentication api key can either be through access tokens or legacy `user.api_key`.

  An `OPTIONS` request that carries no token is let through on routes that require a
  token, because browsers send CORS preflights without credentials. A token that is
  present is still verified.

  Access token usage is preferred and `user.api_key` is only used as a fallback.
  """
  import Plug.Conn
  alias Logflare.Auth
  alias Logflare.OauthAccessTokens.OauthAccessToken
  alias Logflare.RecordUsages
  alias Logflare.Users
  alias Logflare.User
  alias Logflare.Partners.Partner
  alias Logflare.Partners
  alias LogflareWeb.Api.FallbackController
  alias Logflare.Utils

  def init(args), do: args |> Enum.into(%{})

  def call(conn, opts) do
    # The plug may run before Plug.Parsers on ingest pipelines (so that
    # unauthenticated requests cannot reach the parsers), in which case
    # conn.params is unfetched. Make sure at least query params are available
    # so legacy `?api_key=` clients still authenticate.
    conn = fetch_query_params(conn)

    opts = Enum.into(opts, %{scopes: [], require_token: false})
    resource_type = Map.get(conn.assigns, :resource_type)

    impersonate_user_token = get_req_header(conn, "x-lf-partner-user") |> List.first()
    # generic access
    scopes_to_check =
      if impersonate_user_token != nil do
        ~w(partner)
      else
        opts.scopes
      end

    case identify_requestor(conn, scopes_to_check) do
      {:ok, %Partner{} = partner} when impersonate_user_token == nil ->
        conn
        |> assign(:partner, partner)

      {:ok, %Partner{} = partner} when impersonate_user_token != nil ->
        # maybe get the user target

        Partners.Cache.get_user_by_uuid(partner, impersonate_user_token)
        |> then(fn
          %User{id: user_id} ->
            conn
            |> assign(:partner, partner)
            |> assign(:user, Users.Cache.get(user_id))

          _ ->
            FallbackController.call(conn, {:error, :unauthorized})
        end)

      {:ok, token, %User{} = user} ->
        conn
        |> assign(:user, user)
        # either nil or %OauthAccessToken{}
        |> assign(:access_token, token)

      # Public-endpoint queries (enable_auth: false) reach VerifyResourceAccess
      # without a token; let those through. Ingest pipelines pass
      # require_token: true so the 401 happens here, before Plug.Parsers.
      {:error, :no_token} when resource_type != nil and not opts.require_token ->
        conn

      {:error, :no_token} when conn.method == "OPTIONS" and opts.require_token ->
        pass_preflight_without_token(conn)

      {:error, :database_unavailable} = err ->
        FallbackController.call(conn, err)

      _ ->
        FallbackController.call(conn, {:error, :unauthorized})
    end
  end

  def identify_requestor(%Plug.Conn{} = conn, scopes) do
    conn
    |> extract_token()
    |> identify_requestor(scopes)
  end

  def identify_requestor(str_token, scopes) when is_binary(str_token) do
    identify_requestor({:ok, str_token}, scopes)
  end

  def identify_requestor(extracted_token, scopes) when is_tuple(extracted_token) do
    is_private_route? = "private" in scopes

    with {:ok, access_token_or_api_key} <- extracted_token,
         {:ok, token, %User{id: user_id}} <-
           Auth.Cache.verify_access_token(access_token_or_api_key, scopes),
         %User{} = user <- Users.Cache.get(user_id) do
      RecordUsages.record(OauthAccessToken, token.id)
      {:ok, token, user}
    else
      # don't preload for partners
      {:ok, _token, %Partner{} = partner} ->
        {:ok, partner}

      {:error, :no_token} = err ->
        err

      {:error, _} = err ->
        handle_legacy_api_key(extracted_token, err, is_private_route?)

      nil ->
        {:error, :unauthorized}
    end
  end

  defp handle_legacy_api_key({:ok, api_key}, err, is_private_route?) do
    case Users.Cache.get_by(api_key: api_key) do
      %User{} = user when is_private_route? == false ->
        RecordUsages.record(User, user.id)
        {:ok, nil, user}

      {:error, :database_unavailable} = db_err ->
        db_err

      _ when is_private_route? == false ->
        {:error, :no_token}

      _ when is_private_route? == true ->
        {:error, :unauthorized}

      _ ->
        err
    end
  end

  defp extract_token(conn) do
    auth_header =
      conn
      |> Plug.Conn.get_req_header("authorization")
      |> List.first()

    bearer =
      case auth_header do
        "Bearer " <> token -> token
        _ -> nil
      end

    api_key =
      conn
      |> Plug.Conn.get_req_header("x-api-key")
      |> List.first(Utils.Map.get(conn.params, :api_key))

    cond do
      bearer != nil -> {:ok, bearer}
      api_key != nil -> {:ok, api_key}
      true -> {:error, :no_token}
    end
  end

  @spec pass_preflight_without_token(Plug.Conn.t()) :: Plug.Conn.t()
  defp pass_preflight_without_token(conn) do
    case extract_token(conn) do
      {:error, :no_token} -> conn
      _ -> FallbackController.call(conn, {:error, :unauthorized})
    end
  end
end
