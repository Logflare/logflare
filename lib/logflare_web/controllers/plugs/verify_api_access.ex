defmodule LogflareWeb.Plugs.VerifyApiAccess do
  @moduledoc """
  Verifies if a user has access to a requested resource.

  Assigns the token's associated user if the token is provided

  Authentication api key can either be through access tokens or legacy `user.api_key`.

  Access token usage is preferred and `user.api_key` is only used as a fallback, on routes that
  don't need the `private` or `partner` scope. Outside single-tenant mode it doesn't identify a user
  on endpoint query routes.
  """
  import Plug.Conn
  alias Logflare.Auth
  alias Logflare.OauthAccessTokens.OauthAccessToken
  alias Logflare.RecordUsages
  alias Logflare.SingleTenant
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
    single_tenant? = SingleTenant.single_tenant?()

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

      # Endpoint queries don't take the account API key, so the request continues without a user.
      {:ok, nil, %User{}} when resource_type == :endpoint and not single_tenant? ->
        conn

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
    legacy_key_route? = "private" not in scopes and "partner" not in scopes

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

      {:error, _reason} ->
        handle_legacy_api_key(extracted_token, legacy_key_route?)

      nil ->
        {:error, :unauthorized}
    end
  end

  defp handle_legacy_api_key({:ok, api_key}, legacy_key_route?) do
    case Users.Cache.get_by(api_key: api_key) do
      {:error, :database_unavailable} = db_err ->
        db_err

      _user_or_nil when not legacy_key_route? ->
        {:error, :unauthorized}

      %User{} = user ->
        RecordUsages.record(User, user.id)
        {:ok, nil, user}

      nil ->
        {:error, :no_token}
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
end
