defmodule LogflareWeb.ConnCase do
  @moduledoc """
  This module defines the test case to be used by
  tests that require setting up a connection.

  Such tests rely on `Phoenix.ConnTest` and also
  import other functionality to make it easier
  to build common datastructures and query the data layer.

  Finally, if the test case interacts with the database,
  it cannot be async. For this reason, every test runs
  inside a transaction which is reset at the beginning
  of the test unless the test case is marked as async.

  The HTTP request helpers imported from this module (`get/3`, `post/3`, and
  the other verbs) dispatch through `dispatch_and_assert_open_api_response/5`.
  Responses from documented `/api` routes are therefore checked against their
  OpenAPI operation and documented status. Tests that intentionally need to
  bypass this validation can call `Phoenix.ConnTest.dispatch/5` directly.
  """

  @session Plug.Session.init(
             store: :cookie,
             key: "_app",
             encryption_salt: "yadayada",
             signing_salt: "yadayada"
           )

  use ExUnit.CaseTemplate

  import ExUnit.Assertions

  alias Logflare.Partners.Partner
  alias LogflareWeb.Router
  alias OpenApiSpex.Plug.PutApiSpec

  @http_methods [:get, :post, :put, :patch, :delete, :options, :connect, :trace, :head]
  @conn_test_request_macros for method <- @http_methods, arity <- [2, 3], do: {method, arity}
  @open_api_methods Map.new(@http_methods, &{&1 |> Atom.to_string() |> String.upcase(), &1})

  using _opts do
    quote do
      use Mimic

      use Phoenix.VerifiedRoutes,
        endpoint: LogflareWeb.Endpoint,
        router: LogflareWeb.Router

      require Logflare.TestUtils

      import Logflare.Factory
      import LogflareWeb.Router.Helpers
      import Phoenix.ConnTest, except: unquote(@conn_test_request_macros)
      import Phoenix.LiveViewTest
      import PhoenixTest
      import Plug.Conn
      import unquote(__MODULE__)

      alias Logflare.Backends.Adaptor.ClickHouseAdaptor
      alias Logflare.Backends.IngestEventQueue
      alias Logflare.PubSubRates
      alias Logflare.TestUtils
      alias Logflare.TestUtilsGrpc
      alias Logflare.User
      alias LogflareWeb.Router.Helpers, as: Routes

      # The default endpoint for testing
      @router LogflareWeb.Router
      @endpoint LogflareWeb.Endpoint

      setup context do
        Mimic.verify_on_exit!(context)

        stub(ConfigCat, :get_value, fn _, _ -> true end)
        stub(Goth, :fetch, fn _mod -> {:ok, %Goth.Token{token: "auth-token"}} end)

        stub(Logflare.Cluster.Utils, :rpc_call, fn _node, func ->
          func.()
        end)

        stub(Logflare.Cluster.Utils, :rpc_multicast, fn mod, fun, args ->
          apply(mod, fun, args)
          :ok
        end)

        caches = Logflare.ContextCache.Supervisor.list_caches()
        Enum.each(caches, & &1.reset())
        Logflare.RecordUsages.Cache.reset()

        on_exit(fn ->
          IngestEventQueue.delete_all_mappings()
          PubSubRates.Cache.clear()
          ClickHouseAdaptor.QueryConnectionSup.terminate_all()
        end)

        :ok
      end
    end
  end

  setup tags do
    Logflare.DataCase.setup_sandbox(tags)
    Logflare.DataCase.setup_mocking(tags)

    {:ok,
     conn:
       Phoenix.ConnTest.build_conn()
       |> Plug.Session.call(@session)
       |> Plug.Conn.fetch_session()}
  end

  # for browser use
  def login_user(conn, user, team_user) do
    conn
    |> login_user(user)
    |> Plug.Conn.put_private(:logflare_test_team_id, team_user.team_id)
    |> Plug.Conn.assign(:team_user, team_user)
    |> Plug.Conn.put_session(:current_email, team_user.email)
  end

  def login_user(conn, user) do
    conn
    |> Plug.Conn.put_private(:logflare_test_team_id, loaded_team_id(user))
    |> Plug.Conn.put_private(:logflare_test_user_id, user.id)
    |> Plug.Test.init_test_session(%{current_email: user.email})
  end

  defp loaded_team_id(%{team: %Logflare.Teams.Team{id: id}}), do: id
  defp loaded_team_id(_user), do: nil

  # for api use
  def add_partner_access_token(conn, partner) do
    add_access_token(conn, partner, ~w(partner))
  end

  def add_access_token(conn, user, scopes \\ ~w(public))

  def add_access_token(conn, %Logflare.User{} = user, scopes) do
    scopes = if is_list(scopes), do: Enum.join(scopes, " "), else: scopes
    {:ok, access_token} = Logflare.Auth.create_access_token(user, %{scopes: scopes})

    Plug.Conn.put_req_header(conn, "authorization", "Bearer #{access_token.token}")
  end

  def add_access_token(conn, %Partner{} = partner, scopes) do
    scopes = if is_list(scopes), do: Enum.join(scopes, " "), else: scopes
    {:ok, access_token} = Logflare.Auth.create_access_token(partner, %{scopes: scopes})

    Plug.Conn.put_req_header(conn, "authorization", "Bearer #{access_token.token}")
  end

  # Preserve Phoenix.ConnTest's request helpers while adding OpenAPI response validation.
  for method <- @http_methods do
    defmacro unquote(method)(conn, path_or_action, params_or_body \\ nil) do
      method = unquote(method)

      quote do
        LogflareWeb.ConnCase.dispatch_and_assert_open_api_response(
          unquote(conn),
          @endpoint,
          unquote(method),
          unquote(path_or_action),
          unquote(params_or_body)
        )
      end
    end
  end

  @spec dispatch_and_assert_open_api_response(
          Plug.Conn.t(),
          module(),
          atom(),
          String.t() | atom(),
          term()
        ) :: Plug.Conn.t()
  def dispatch_and_assert_open_api_response(
        conn,
        endpoint,
        method,
        path_or_action,
        params_or_body
      ) do
    conn = Phoenix.ConnTest.dispatch(conn, endpoint, method, path_or_action, params_or_body)

    if String.starts_with?(conn.request_path, "/api") do
      assert_open_api_response(conn)
    else
      conn
    end
  end

  @spec assert_open_api_response(Plug.Conn.t()) :: Plug.Conn.t()
  def assert_open_api_response(conn) do
    with %{route: route} <-
           Phoenix.Router.route_info(Router, conn.method, conn.request_path, conn.host),
         {spec, _operation_lookup} <- PutApiSpec.get_spec_and_operation_lookup(conn),
         path_item when not is_nil(path_item) <- Map.get(spec.paths, open_api_path(route)),
         operation when not is_nil(operation) <-
           Map.get(path_item, Map.fetch!(@open_api_methods, conn.method)) do
      assert_documented_response!(operation, conn)
      OpenApiSpex.TestAssertions.assert_operation_response(conn, operation.operationId)
    end

    conn
  end

  defp assert_documented_response!(operation, conn) do
    if Map.has_key?(operation.responses, conn.status) ||
         Map.has_key?(operation.responses, :default) do
      :ok
    else
      flunk(
        "No OpenAPI response is documented for #{conn.method} #{conn.request_path} with status #{conn.status}"
      )
    end
  end

  defp open_api_path(path) do
    Regex.replace(~r|:([^/]+)|, path, fn _, parameter -> "{#{parameter}}" end)
  end

  @doc """
  Calls `live/3` with the signed-in user's selected team and follows the first
  application redirect when the resource belongs to another team.

  Supplying the common `t=` parameter up front avoids mounting the LiveView
  twice solely to discover the default team. Set `bypass_team_param: true` when
  the first mount must exercise team selection or authorization without it.
  """
  defmacro live_with_redirect(conn, path \\ nil, opts \\ []) do
    quote bind_quoted: [conn: conn, path: path, opts: opts] do
      {path, opts} = LogflareWeb.ConnCase.prepare_live_with_redirect(conn, path, opts)
      result = Phoenix.LiveViewTest.live(conn, path, opts)

      case result do
        {:ok, _view, _html} ->
          result

        {:error, {:live_redirect, %{to: to}}} ->
          if LogflareWeb.ConnCase.redirected_to_different_team?(path, to) do
            Phoenix.LiveViewTest.live(conn, to, opts)
          else
            result
          end

        {:error, {:redirect, %{to: to}}} ->
          {:ok, Phoenix.ConnTest.get(conn, to)}

        _ ->
          result
      end
    end
  end

  @doc false
  def prepare_live_with_redirect(conn, path, opts) do
    {bypass_team_param?, opts} = Keyword.pop(opts, :bypass_team_param, false)
    path = if bypass_team_param?, do: path, else: put_default_team_param(conn, path)

    {path, opts}
  end

  @doc false
  def redirected_to_different_team?(from, to) when is_binary(from) and is_binary(to) do
    from_team = from |> URI.parse() |> then(&URI.decode_query(&1.query || "")) |> Map.get("t")
    to_team = to |> URI.parse() |> then(&URI.decode_query(&1.query || "")) |> Map.get("t")

    not is_nil(to_team) and to_team != from_team
  end

  def redirected_to_different_team?(_from, _to), do: false

  @doc false
  def put_default_team_param(_conn, nil), do: nil

  def put_default_team_param(conn, path) when is_binary(path) do
    uri = URI.parse(path)
    query = URI.decode_query(uri.query || "")

    if Map.has_key?(query, "t") do
      path
    else
      case default_team_id(conn) do
        nil -> path
        team_id -> %{uri | query: URI.encode_query(Map.put(query, "t", team_id))} |> to_string()
      end
    end
  end

  defp default_team_id(conn) do
    conn.private[:logflare_test_team_id] || default_user_team_id(conn)
  end

  defp default_user_team_id(conn) do
    case conn.private[:logflare_test_user_id] do
      nil ->
        nil

      user_id ->
        case Logflare.Teams.get_team_by(user_id: user_id) do
          nil -> create_default_team(user_id)
          team -> team.id
        end
    end
  end

  defp create_default_team(user_id) do
    case Logflare.Users.get(user_id) do
      nil ->
        nil

      user ->
        {:ok, team} =
          Logflare.Teams.create_team(user, %{name: Logflare.Generators.team_name()})

        team.id
    end
  end
end
