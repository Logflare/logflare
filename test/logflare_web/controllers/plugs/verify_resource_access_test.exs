defmodule LogflareWeb.Plugs.VerifyResourceAccessTest do
  @moduledoc false
  use LogflareWeb.ConnCase
  alias Logflare.SingleTenant
  alias LogflareWeb.Plugs.VerifyResourceAccess

  setup do
    user = insert(:user)
    endpoint = insert(:endpoint, user: user, enable_auth: true)
    source = insert(:source, user: user)
    {:ok, user: user, source: source, endpoint: endpoint}
  end

  describe "source" do
    setup %{source: source, user: user} do
      conn =
        build_conn(:post, "/logs", %{"source" => Atom.to_string(source.token)})
        |> assign(:user, user)
        |> assign(:source, source)
        |> assign(:resource_type, :source)

      [conn: conn]
    end

    test "valid - ingest into any", %{conn: initial, user: user} do
      for scopes <- [
            "",
            "public",
            "ingest"
          ] do
        {:ok, access_token} = Logflare.Auth.create_access_token(user, %{scopes: scopes})

        conn =
          initial
          |> assign(:access_token, access_token)
          |> VerifyResourceAccess.call(%{})

        refute conn.halted
      end
    end

    test "valid - ingest into one source", %{conn: conn, source: source, user: user} do
      {:ok, access_token} =
        Logflare.Auth.create_access_token(user, %{scopes: "ingest:source:#{source.id}"})

      conn =
        conn
        |> assign(:access_token, access_token)
        |> VerifyResourceAccess.call(%{})

      refute conn.halted
    end

    test "invalid - no access token", %{conn: initial_conn, source: source, user: user} do
      # no access token
      conn =
        initial_conn
        |> assign(:user, insert(:user))
        |> VerifyResourceAccess.call(%{})

      assert conn.halted
      assert conn.status == 401

      # invalid scope check
      access_token =
        insert(:access_token, resource_owner: user, scopes: "ingest:source:#{source.id + 4}")

      conn =
        initial_conn
        |> assign(:access_token, access_token)
        |> VerifyResourceAccess.call(%{})

      assert conn.halted
      assert conn.status == 401
    end

    test "invalid - specific source", %{conn: initial_conn, source: source, user: user} do
      access_token =
        insert(:access_token, resource_owner: user, scopes: "ingest:source:#{source.id + 4}")

      conn =
        initial_conn
        |> assign(:access_token, access_token)
        |> VerifyResourceAccess.call(%{})

      assert conn.halted and conn.status == 401
    end
  end

  describe "endpoints" do
    setup %{endpoint: endpoint, user: user} do
      conn =
        build_conn(:get, "/endpoints/query/#{endpoint.token}", %{"token" => endpoint.token})
        |> assign(:user, user)
        |> assign(:resource_type, :endpoint)
        |> assign(:endpoint, endpoint)

      [conn: conn]
    end

    test "valid - query one", %{conn: conn, user: user, endpoint: endpoint} do
      {:ok, access_token} =
        Logflare.Auth.create_access_token(user, %{scopes: "query:endpoint:#{endpoint.id}"})

      conn =
        conn
        |> assign(:access_token, access_token)
        |> VerifyResourceAccess.call(%{})

      refute conn.halted
    end

    test "valid - query any", %{conn: conn, user: user} do
      {:ok, access_token} = Logflare.Auth.create_access_token(user, %{scopes: "query"})

      conn =
        conn
        |> assign(:access_token, access_token)
        |> VerifyResourceAccess.call(%{})

      refute conn.halted
    end

    test "invalid - wrong scope action", %{conn: conn, user: user} do
      {:ok, access_token} = Logflare.Auth.create_access_token(user, %{scopes: "ingest"})

      conn =
        conn
        |> assign(:access_token, access_token)
        |> VerifyResourceAccess.call(%{})

      assert conn.halted and conn.status == 401
    end

    test "invalid - wrong resource scope", %{conn: conn, user: user, endpoint: endpoint} do
      access_token =
        insert(:access_token, resource_owner: user, scopes: "query:endpoint:#{endpoint.id + 4}")

      conn =
        conn
        |> assign(:access_token, access_token)
        |> VerifyResourceAccess.call(%{})

      assert conn.halted and conn.status == 401
    end

    test "invalid - no scope", %{conn: conn, user: user} do
      {:ok, access_token} = Logflare.Auth.create_access_token(user, %{scopes: ""})

      conn =
        conn
        |> assign(:access_token, access_token)
        |> VerifyResourceAccess.call(%{})

      assert conn.halted and conn.status == 401
    end

    test "invalid - account key on an endpoint with auth", %{conn: conn} do
      conn =
        conn
        |> assign(:access_token, nil)
        |> VerifyResourceAccess.call(%{})

      assert conn.halted and conn.status == 401
    end

    test "valid - account key on an endpoint without auth", %{conn: conn, user: user} do
      conn =
        conn
        |> assign(:endpoint, insert(:endpoint, user: user, enable_auth: false))
        |> assign(:access_token, nil)
        |> VerifyResourceAccess.call(%{})

      refute conn.halted
    end

    test "valid - account key in single tenant mode", %{conn: conn} do
      stub(SingleTenant, :single_tenant?, fn -> true end)

      conn =
        conn
        |> assign(:access_token, nil)
        |> VerifyResourceAccess.call(%{})

      refute conn.halted
    end

    test "valid - partner acting for the endpoint's user", %{conn: conn} do
      conn =
        conn
        |> assign(:partner, insert(:partner))
        |> VerifyResourceAccess.call(%{})

      refute conn.halted
    end
  end

  test "no resource provided", %{user: user} do
    conn =
      build_conn(:get, "/any", %{})
      |> assign(:user, user)

    refute conn.halted
  end

  test "source resource_type with nil source and declared_sources passes through",
       %{user: user, source: source} do
    conn =
      build_conn(:post, "/logs", %{})
      |> assign(:user, user)
      |> assign(:resource_type, :source)
      |> assign(:source, nil)
      |> assign(:declared_sources, %{Atom.to_string(source.token) => source})
      |> VerifyResourceAccess.call(%{})

    refute conn.halted
  end

  test "halts with 401 when resource_type is set but no resource resolves", %{user: user} do
    for {label, conn} <- [
          {"source resource_type with nil source and no declared_sources",
           build_conn(:post, "/logs", %{})
           |> assign(:user, user)
           |> assign(:resource_type, :source)
           |> assign(:source, nil)},
          {"source resource_type with nil source and empty declared_sources",
           build_conn(:post, "/logs", %{})
           |> assign(:user, user)
           |> assign(:resource_type, :source)
           |> assign(:source, nil)
           |> assign(:declared_sources, %{})},
          {"non-source resource_type with no resource",
           build_conn(:get, "/endpoints/x", %{})
           |> assign(:user, user)
           |> assign(:resource_type, :endpoint)}
        ] do
      conn = VerifyResourceAccess.call(conn, %{})

      assert conn.halted, "expected halt for: #{label}"
      assert conn.status == 401, "expected 401 for: #{label}"
    end
  end

  test "no user/resource provided" do
    conn = build_conn(:get, "/any", %{})
    refute conn.halted
  end

  test "no user provided", %{endpoint: endpoint} do
    conn =
      build_conn(:get, "/any", %{})
      |> assign(:endpoint, endpoint)

    refute conn.halted
  end
end
