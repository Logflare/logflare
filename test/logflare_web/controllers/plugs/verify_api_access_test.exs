defmodule LogflareWeb.Plugs.VerifyApiAccessTest do
  @moduledoc false
  use LogflareWeb.ConnCase
  alias Logflare.Auth
  alias Logflare.OauthAccessTokens.OauthAccessToken
  alias Logflare.RecordUsages
  alias Logflare.Repo
  alias Logflare.User
  alias Logflare.Users
  alias LogflareWeb.Plugs.VerifyApiAccess

  setup do
    insert(:plan)
    user = insert(:user)
    endpoint_auth = insert(:endpoint, user: user, enable_auth: true)
    endpoint_open = insert(:endpoint, user: user, enable_auth: false)
    source = insert(:source, user: user)
    {:ok, access_token} = Logflare.Auth.create_access_token(user)

    [
      user: user,
      endpoint_auth: endpoint_auth,
      endpoint_open: endpoint_open,
      source: source,
      access_token: access_token
    ]
  end

  describe "access token usage" do
    test "usage cache and writer outages do not change authentication", %{
      access_token: token,
      user: user
    } do
      for child <- [RecordUsages.Cache, RecordUsages.Writer] do
        assert :ok = Supervisor.terminate_child(Logflare.ContextCache.Supervisor, child)

        on_exit(fn ->
          Supervisor.restart_child(Logflare.ContextCache.Supervisor, child)
        end)

        for credential <- [token.token, user.api_key] do
          build_conn(:post, "/logs")
          |> put_req_header("x-api-key", credential)
          |> VerifyApiAccess.call(%{})
          |> assert_authorized(user)
        end

        build_conn(:post, "/logs")
        |> put_req_header("x-api-key", "invalid-token")
        |> VerifyApiAccess.call(%{})
        |> assert_unauthorized()

        {:ok, _} = Supervisor.restart_child(Logflare.ContextCache.Supervisor, child)
      end
    end

    test "a suspended usage writer bounds its backlog without delaying authentication", %{
      access_token: token,
      user: user
    } do
      RecordUsages.Cache.record({OauthAccessToken, token.id}, 1)
      RecordUsages.Cache.snapshot()
      writer = Process.whereis(RecordUsages.Writer)

      on_exit(fn ->
        if Process.alive?(writer), do: :sys.resume(writer)
        RecordUsages.Cache.reset()
      end)

      :sys.suspend(writer)
      before_request = System.system_time(:second)

      for credential <- [token.token, user.api_key] do
        request =
          Task.async(fn ->
            build_conn(:post, "/logs")
            |> put_req_header("x-api-key", credential)
            |> VerifyApiAccess.call(%{})
          end)

        request |> Task.await(1_000) |> assert_authorized(user)
      end

      concurrency = 32

      1..concurrency
      |> Task.async_stream(
        fn _ ->
          for _ <- 1..100 do
            build_conn(:post, "/logs")
            |> put_req_header("x-api-key", token.token)
            |> VerifyApiAccess.call(%{})
            |> assert_authorized(user)
          end

          :ok
        end,
        max_concurrency: concurrency,
        timeout: 5_000
      )
      |> Enum.each(fn result -> assert result == {:ok, :ok} end)

      {:message_queue_len, backlog} = Process.info(writer, :message_queue_len)
      assert backlog in 1_000..(1_000 + concurrency + 1)

      :sys.resume(writer)
      snapshot = Map.new(RecordUsages.Cache.snapshot())
      assert Map.fetch!(snapshot, {OauthAccessToken, token.id}) >= before_request
      assert Map.fetch!(snapshot, {User, user.id}) >= before_request

      next_timestamp = System.system_time(:second) + 1
      RecordUsages.Cache.record({OauthAccessToken, token.id}, next_timestamp)

      assert Map.fetch!(Map.new(RecordUsages.Cache.snapshot()), {OauthAccessToken, token.id}) ==
               next_timestamp
    end

    test "records requests on both cache misses and hits", %{access_token: token, user: user} do
      before_request = System.system_time(:second)

      build_conn(:post, "/logs")
      |> put_req_header("authorization", "Bearer #{token.token}")
      |> VerifyApiAccess.call(%{})
      |> assert_authorized(user)

      first_use =
        RecordUsages.Cache.snapshot() |> Map.new() |> Map.fetch!({OauthAccessToken, token.id})

      assert is_integer(first_use)
      assert first_use >= before_request

      RecordUsages.Cache.acknowledge([{{OauthAccessToken, token.id}, first_use}])
      assert RecordUsages.Cache.snapshot() == []

      reject(&Auth.verify_access_token/2)

      build_conn(:post, "/logs")
      |> put_req_header("x-api-key", token.token)
      |> VerifyApiAccess.call(%{})
      |> assert_authorized(user)

      last_use =
        RecordUsages.Cache.snapshot() |> Map.new() |> Map.fetch!({OauthAccessToken, token.id})

      assert is_integer(last_use)
      assert last_use >= first_use
    end

    test "rejects a missing token owner without recording usage", %{access_token: token} do
      assert {:ok, _token, _user} = Auth.Cache.verify_access_token(token.token, [])
      stub(Users.Cache, :get, fn _id -> nil end)

      build_conn(:post, "/logs")
      |> put_req_header("authorization", "Bearer #{token.token}")
      |> VerifyApiAccess.call(%{})
      |> assert_unauthorized()

      assert RecordUsages.Cache.snapshot() == []
    end

    test "returns database outages without recording token or legacy key usage", %{
      access_token: token,
      user: user
    } do
      assert {:ok, _token, _user} = Auth.Cache.verify_access_token(token.token, [])
      stub(Users.Cache, :get, fn _id -> {:error, :database_unavailable} end)
      stub(Users.Cache, :get_by, fn _params -> {:error, :database_unavailable} end)

      for credential <- [token.token, user.api_key], scopes <- [[], ["private"]] do
        conn =
          build_conn(:post, "/logs")
          |> put_req_header("x-api-key", credential)
          |> VerifyApiAccess.call(%{scopes: scopes})

        assert conn.halted
        assert conn.status == 503
      end

      assert RecordUsages.Cache.snapshot() == []
    end

    test "authenticates partners without recording usage", %{conn: conn} do
      partner = insert(:partner)
      {:ok, token} = Auth.create_access_token(partner)

      conn =
        conn
        |> put_req_header("authorization", "Bearer #{token.token}")
        |> VerifyApiAccess.call(%{scopes: ["partner"]})

      assert conn.assigns.partner.id == partner.id
      assert RecordUsages.Cache.snapshot() == []
    end

    test "records legacy key usage on cache misses and hits", %{user: user} do
      before_request = System.system_time(:second)

      for {header, value} <- [
            {"authorization", "Bearer #{user.api_key}"},
            {"x-api-key", user.api_key}
          ] do
        RecordUsages.Cache.record({User, user.id}, 0)

        build_conn(:post, "/logs")
        |> put_req_header(header, value)
        |> VerifyApiAccess.call(%{})
        |> assert_authorized(user)

        assert [{{User, id}, timestamp}] = RecordUsages.Cache.snapshot()
        assert id == user.id
        assert timestamp >= before_request
        assert timestamp <= System.system_time(:second)

        RecordUsages.Cache.acknowledge([{{User, user.id}, timestamp}])
        reject(&Users.get_by/1)
      end
    end

    test "does not record rejected credentials", %{access_token: token, user: user} do
      expired_token =
        insert(:access_token,
          resource_owner: user,
          expires_in: 1,
          inserted_at: ~N[2000-01-01 00:00:00]
        )

      {:ok, revoked_token} = Auth.create_access_token(user)
      :ok = Auth.revoke_access_token(revoked_token)

      reject(&RecordUsages.record/2)

      for {value, scopes} <- [
            {token.token, ["private"]},
            {user.api_key, ["private"]},
            {expired_token.token, []},
            {revoked_token.token, []},
            {"invalid-token", []}
          ] do
        build_conn(:post, "/logs")
        |> put_req_header("x-api-key", value)
        |> VerifyApiAccess.call(%{scopes: scopes})
        |> assert_unauthorized()
      end

      for unused_token <- [token, expired_token, revoked_token] do
        assert Repo.preload(unused_token, :usage).usage == nil
      end

      assert RecordUsages.Cache.snapshot() == []
    end
  end

  describe "partner impersonation" do
    setup do
      conn = build_conn(:post, "/api/sources", %{"name" => "some name"})

      {:ok, conn: conn}
    end

    test "can impersonate partner-provisioned user", %{conn: conn} do
      partner = insert(:partner)
      user = insert(:user, partner: partner)

      conn
      |> put_req_header("x-lf-partner-user", user.token)
      |> add_partner_access_token(partner)
      |> VerifyApiAccess.call(%{})
      |> assert_authorized(user)

      partner = insert(:partner)

      conn
      |> put_req_header("x-lf-partner-user", user.token)
      |> add_partner_access_token(partner)
      |> VerifyApiAccess.call(%{})
      |> assert_unauthorized()
    end
  end

  describe "credential types per route" do
    test "legacy keys are used on routes without a private or partner scope", %{user: user} do
      partner_user = insert(:user, partner: insert(:partner))

      for legacy_user <- [user, partner_user], scopes <- [[], ["private"], ["partner"]] do
        conn =
          build_conn(:get, "/any")
          |> put_req_header("x-api-key", legacy_user.api_key)

        if scopes == [] do
          conn |> VerifyApiAccess.call(%{scopes: scopes}) |> assert_authorized(legacy_user)
        else
          conn |> VerifyApiAccess.call(%{scopes: scopes}) |> assert_unauthorized()
        end

        for header <- [legacy_user.token, "some-value", ""] do
          conn
          |> put_req_header("x-lf-partner-user", header)
          |> VerifyApiAccess.call(%{scopes: scopes})
          |> assert_unauthorized()
        end
      end
    end

    test "user tokens and partner tokens each identify their own kind of account", %{user: user} do
      partner = insert(:partner, id: user.id)
      partner_user = insert(:user, partner: partner)
      {:ok, user_token} = Auth.create_access_token(user, %{scopes: "private"})
      {:ok, partner_token} = Auth.create_access_token(partner)

      request = fn token -> put_req_header(build_conn(:get, "/any"), "x-api-key", token.token) end

      for scopes <- [[], ["private"]] do
        user_token
        |> request.()
        |> VerifyApiAccess.call(%{scopes: scopes})
        |> assert_authorized(user)

        partner_token
        |> request.()
        |> VerifyApiAccess.call(%{scopes: scopes})
        |> assert_unauthorized()

        partner_token
        |> request.()
        |> put_req_header("x-lf-partner-user", partner_user.token)
        |> VerifyApiAccess.call(%{scopes: scopes})
        |> assert_authorized(partner_user)

        user_token
        |> request.()
        |> put_req_header("x-lf-partner-user", partner_user.token)
        |> VerifyApiAccess.call(%{scopes: scopes})
        |> assert_unauthorized()
      end

      user_token
      |> request.()
      |> VerifyApiAccess.call(%{scopes: ["partner"]})
      |> assert_unauthorized()

      conn = partner_token |> request.() |> VerifyApiAccess.call(%{scopes: ["partner"]})
      assert conn.assigns.partner.id == partner.id
    end
  end

  describe "source ingestion auth" do
    setup %{source: source} do
      conn =
        build_conn(:post, "/logs", %{"source" => Atom.to_string(source.token)})
        |> assign(:source, source)

      {:ok, conn: conn}
    end

    test "x-api-key verifies correctly", %{conn: conn, user: user, access_token: access_token} do
      conn
      |> put_req_header("x-api-key", access_token.token)
      |> VerifyApiAccess.call(%{})
      |> assert_authorized(user)

      conn
      |> put_req_header("x-api-key", user.api_key)
      |> VerifyApiAccess.call(%{})
      |> assert_authorized(user)
    end

    test "Authorization header verifies correctly", %{conn: conn, user: user, access_token: token} do
      conn
      |> put_req_header("authorization", "Bearer #{token.token}")
      |> VerifyApiAccess.call(%{})
      |> assert_authorized(user)

      conn
      |> put_req_header("authorization", "Bearer #{user.api_key}")
      |> VerifyApiAccess.call(%{})
      |> assert_authorized(user)
    end

    test "query params verifies correctly", %{conn: conn, user: user, access_token: access_token} do
      new_params = Map.merge(conn.params, %{"api_key" => access_token.token})

      conn
      |> Map.put(:params, new_params)
      |> VerifyApiAccess.call(%{})
      |> assert_authorized(user)

      new_params = Map.merge(conn.params, %{"api_key" => user.api_key})

      conn
      |> Map.put(:params, new_params)
      |> VerifyApiAccess.call(%{})
      |> assert_authorized(user)
    end

    test "halts request with bad api key", %{conn: conn} do
      conn
      |> put_req_header("x-api-key", "123")
      |> VerifyApiAccess.call(%{})
      |> assert_unauthorized()
    end
  end

  describe "endpoint.enable_auth=true" do
    setup %{endpoint_auth: endpoint} do
      conn =
        build_conn(:post, "/endpoints/query/#{endpoint.token}", %{"token" => endpoint.token})
        |> assign(:endpoint, endpoint)

      {:ok, conn: conn}
    end

    test "x-api-key verifies correctly", %{conn: conn, user: user, access_token: access_token} do
      conn
      |> put_req_header("x-api-key", access_token.token)
      |> VerifyApiAccess.call(%{})
      |> assert_authorized(user)

      conn
      |> put_req_header("x-api-key", user.api_key)
      |> assert_account_key_has_no_user()
    end

    test "Authorization header verifies correctly", %{conn: conn, user: user, access_token: token} do
      conn
      |> put_req_header("authorization", "Bearer #{token.token}")
      |> VerifyApiAccess.call(%{})
      |> assert_authorized(user)

      conn
      |> put_req_header("authorization", "Bearer #{user.api_key}")
      |> assert_account_key_has_no_user()
    end

    test "query params verifies correctly", %{conn: conn, user: user, access_token: access_token} do
      new_params = Map.merge(conn.params, %{"api_key" => access_token.token})

      conn
      |> Map.put(:params, new_params)
      |> VerifyApiAccess.call(%{})
      |> assert_authorized(user)

      new_params = Map.merge(conn.params, %{"api_key" => user.api_key})

      conn
      |> Map.put(:params, new_params)
      |> assert_account_key_has_no_user()
    end

    test "halts request with bad api key", %{conn: conn} do
      conn
      |> put_req_header("x-api-key", "123")
      |> VerifyApiAccess.call(%{})
      |> assert_unauthorized()
    end

    defp assert_account_key_has_no_user(conn) do
      conn = conn |> assign(:resource_type, :endpoint) |> VerifyApiAccess.call(%{})

      refute conn.halted
      refute is_map_key(conn.assigns, :user)
    end
  end

  describe "endpoint.enable_auth=false" do
    setup %{endpoint_open: endpoint} do
      conn =
        build_conn(:get, "/endpoints/query/#{endpoint.token}", %{"token" => endpoint.token})
        |> assign(:resource_type, :endpoint)

      {:ok, conn: conn}
    end

    test "does not halt request if resource type is specified", %{conn: conn} do
      conn = VerifyApiAccess.call(conn, %{})
      assert conn.halted == false
      assert Map.get(conn.assigns, :user) == nil
    end
  end

  describe "require_token option" do
    setup do
      conn =
        build_conn(:post, "/logs", %{})
        |> assign(:resource_type, :source)

      {:ok, conn: conn}
    end

    test "default opts pass through with resource_type and no token (preserves public endpoints)",
         %{conn: conn} do
      conn = VerifyApiAccess.call(conn, %{})
      assert conn.halted == false
      assert Map.get(conn.assigns, :user) == nil
    end

    test "require_token: true halts with 401 when no token is present", %{conn: conn} do
      conn
      |> VerifyApiAccess.call(%{require_token: true})
      |> assert_unauthorized()
    end

    test "require_token: true still accepts ?api_key= query auth", %{conn: conn, user: user} do
      new_params = Map.merge(conn.params, %{"api_key" => user.api_key})

      conn
      |> Map.put(:params, new_params)
      |> VerifyApiAccess.call(%{require_token: true})
      |> assert_authorized(user)
    end
  end

  test "private scope", %{user: user} do
    {:ok, access_token} = Logflare.Auth.create_access_token(user, %{scopes: "private"})

    build_conn(:get, "/any", %{})
    |> put_req_header("x-api-key", access_token.token)
    |> VerifyApiAccess.call(%{scopes: ~w(private)})
    |> assert_authorized(user)

    build_conn(:get, "/any", %{})
    |> put_req_header("x-api-key", access_token.token)
    |> VerifyApiAccess.call(%{scopes: ~w(private)})
    |> assert_authorized(user)

    # no scope set
    {:ok, access_token_empty} = Logflare.Auth.create_access_token(user)

    build_conn(:get, "/any", %{})
    |> put_req_header("x-api-key", access_token_empty.token)
    |> VerifyApiAccess.call(%{scopes: ~w(private)})
    |> assert_unauthorized()

    # user.api_key
    build_conn(:get, "/any", %{})
    |> put_req_header("x-api-key", user.api_key)
    |> VerifyApiAccess.call(%{scopes: ~w(private)})
    |> assert_unauthorized()
  end

  defp assert_authorized(conn, user) do
    assert conn.halted == false
    assert conn.assigns.user.id == user.id
  end

  defp assert_unauthorized(conn) do
    assert conn.halted == true
    assert conn.resp_body |> inspect() |> String.downcase() =~ "error"
    assert conn.resp_body |> inspect() |> String.downcase() =~ "unauthorized"
    assert conn.status == 401
  end
end
