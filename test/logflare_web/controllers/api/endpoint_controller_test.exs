defmodule LogflareWeb.Api.EndpointControllerTest do
  use LogflareWeb.ConnCase
  alias Logflare.Endpoints
  alias LogflareWeb.OpenApiSchemas.EndpointApiParams
  alias LogflareWeb.OpenApiSchemas.EndpointApiSchema
  alias LogflareWeb.OpenApiSchemas.ManagedBy
  alias LogflareWeb.OpenApiSchemas.ManagedByUrl

  setup do
    insert(:plan)
    endpoints = insert_list(2, :endpoint)
    user = insert(:user, endpoint_queries: endpoints)
    insert(:source, name: "logs", user: user)

    {:ok, user: user, endpoints: endpoints}
  end

  describe "index/2" do
    test "returns list of endpoint queries for given user", %{
      conn: conn,
      user: user,
      endpoints: endpoints
    } do
      response =
        conn
        |> add_access_token(user, ~w(private))
        |> get(~p"/api/endpoints")
        |> json_response(200)

      response = response |> Enum.map(& &1["token"]) |> Enum.sort()
      expected = endpoints |> Enum.map(& &1.token) |> Enum.sort()

      assert response == expected
    end
  end

  describe "team access" do
    test "a key does not reach the endpoints or backends of a team its account is a member of",
         %{conn: conn} do
      member = insert(:user, endpoints_beta: true)
      team_user = insert(:team_user, email: member.email)
      owner = team_user.team.user
      own_endpoint = insert(:endpoint, user: member, name: "own")
      team_endpoint = insert(:endpoint, user: owner, name: "initial")
      team_backend = insert(:backend, user: owner)
      conn = add_access_token(conn, member, "private")

      assert [%{"token" => own_token}] =
               conn
               |> get(~p"/api/endpoints")
               |> json_response(200)

      assert own_token == own_endpoint.token

      assert conn
             |> get(~p"/api/endpoints/#{team_endpoint.token}")
             |> response(404)

      assert conn
             |> patch(~p"/api/endpoints/#{team_endpoint.token}", %{name: "updated"})
             |> response(404)

      assert conn
             |> patch(~p"/api/endpoints/#{own_endpoint.token}", %{backend_id: team_backend.id})
             |> response(404)

      assert conn
             |> delete(~p"/api/endpoints/#{team_endpoint.token}")
             |> response(404)

      assert %{name: "initial"} = Endpoints.get_endpoint_query(team_endpoint.id)
      assert %{backend_id: nil, name: "own"} = Endpoints.get_endpoint_query(own_endpoint.id)

      assert conn
             |> patch(~p"/api/endpoints/#{own_endpoint.token}", %{name: "own updated"})
             |> text_response(204) == ""

      assert %{name: "own updated"} = Endpoints.get_endpoint_query(own_endpoint.id)
    end

    test "a key cannot create an endpoint with a backend of a team its account is a member of",
         %{conn: conn} do
      member = insert(:user, endpoints_beta: true)
      team_user = insert(:team_user, email: member.email)
      team_backend = insert(:backend, user: team_user.team.user)

      assert conn
             |> add_access_token(member, "private")
             |> post(~p"/api/endpoints", %{
               name: "linked",
               language: "bq_sql",
               query: "select a from logs",
               backend_id: team_backend.id
             })
             |> response(404)

      assert Endpoints.list_endpoints_by(user_id: member.id) == []
    end

    test "a key cannot send another account's backend on update, even when the endpoint already links to it",
         %{conn: conn} do
      member = insert(:user, endpoints_beta: true)
      team_user = insert(:team_user, email: member.email)
      team_backend = insert(:backend, user: team_user.team.user)
      endpoint = insert(:endpoint, user: member, backend: team_backend, name: "linked")
      conn = add_access_token(conn, member, "private")

      assert conn
             |> patch(~p"/api/endpoints/#{endpoint.token}", %{
               name: "renamed",
               backend_id: team_backend.id
             })
             |> response(404)

      assert %{name: "linked"} = Endpoints.get_endpoint_query(endpoint.id)
    end

    test "returns not found for a backend_id that is not an id", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user, name: "plain")
      conn = add_access_token(conn, user, "private")

      for invalid_id <- [
            %{"a" => 1},
            0,
            -1,
            9_223_372_036_854_775_808,
            "9223372036854775808"
          ] do
        assert conn
               |> patch(~p"/api/endpoints/#{endpoint.token}", %{backend_id: invalid_id})
               |> response(404)
      end

      assert conn
             |> post(~p"/api/endpoints", %{
               name: "big",
               language: "bq_sql",
               query: "select a from logs",
               backend_id: 9_223_372_036_854_775_808
             })
             |> response(404)

      assert %{name: "plain", backend_id: nil} = Endpoints.get_endpoint_query(endpoint.id)
    end
  end

  describe "show/2" do
    test "returns single endpoint query for given user", %{
      conn: conn,
      user: user,
      endpoints: [endpoint | _]
    } do
      response =
        conn
        |> add_access_token(user, ~w(private))
        |> get(~p"/api/endpoints/#{endpoint.token}")
        |> json_response(200)

      assert response["token"] == endpoint.token
    end

    test "returns not found if doesn't own the endpoint query", %{
      conn: conn,
      endpoints: [endpoint | _]
    } do
      invalid_user = insert(:user)

      conn
      |> add_access_token(invalid_user, ~w(private))
      |> get(~p"/api/endpoints/#{endpoint.token}")
      |> json_response(404)
    end
  end

  describe "create/2" do
    test "persists explicitly null cache settings", %{conn: conn, user: user} do
      payload =
        Jason.encode!(%{
          name: TestUtils.random_string(),
          language: "bq_sql",
          query: "select a from logs",
          cache_duration_seconds: nil,
          proactive_requerying_seconds: nil
        })

      response =
        conn
        |> add_access_token(user, ~w(private))
        |> put_req_header("content-type", "application/json")
        |> post(~p"/api/endpoints", payload)
        |> json_response(201)

      assert %{"cache_duration_seconds" => nil, "proactive_requerying_seconds" => nil} = response

      assert %{cache_duration_seconds: nil, proactive_requerying_seconds: nil} =
               Endpoints.get_endpoint_query(response["id"])
    end

    test "creates a new endpoint query for an authenticated user", %{
      conn: conn,
      user: user
    } do
      name = TestUtils.random_string()
      query = "select a from logs"

      response =
        conn
        |> add_access_token(user, ~w(private))
        |> post(~p"/api/endpoints", %{name: name, language: "bq_sql", query: query})
        |> json_response(201)

      assert response["name"] == name
      assert response["query"] == query
      assert response["cache_duration_seconds"] == 3_600
      assert response["proactive_requerying_seconds"] == 1_800

      assert [version] = PaperTrail.get_versions(Endpoints.EndpointQuery, response["id"])
      assert version.origin =~ "API: id"
    end

    test "returns 422 on missing arguments", %{conn: conn, user: user} do
      response =
        conn
        |> add_access_token(user, ~w(private))
        |> post(~p"/api/endpoints")
        |> json_response(422)

      assert %{"errors" => %{"name" => _, "query" => _}} = response
    end

    test "returns 422 on bad arguments", %{conn: conn, user: user} do
      response =
        conn
        |> add_access_token(user, ~w(private))
        |> post(~p"/api/endpoints", %{name: 123})
        |> json_response(422)

      assert %{"errors" => %{"name" => _, "query" => _}} = response
    end

    test "returns 422 when the language cannot run on the backend", %{conn: conn, user: user} do
      backend = insert(:backend, user: user, type: :clickhouse)

      response =
        conn
        |> add_access_token(user, ~w(private))
        |> post(~p"/api/endpoints", %{
          name: TestUtils.random_string(),
          language: "bq_sql",
          query: "select 1 as a",
          backend_id: backend.id
        })
        |> json_response(422)

      assert %{
               "errors" => %{
                 "language" => ["Only ClickHouse SQL can run on a ClickHouse backend"]
               }
             } =
               response

      refute Enum.any?(
               Endpoints.list_endpoints_by(user_id: user.id),
               &(&1.backend_id == backend.id)
             )
    end

    test "attacker cannot create an endpoint with another user's backend", %{conn: conn} do
      attacker = insert(:user, endpoints_beta: true)
      victim = insert(:user)

      victim_backend =
        insert(:backend,
          user: victim,
          type: :postgres,
          config: %{url: "postgresql://victim.local/logflare"}
        )

      assert conn
             |> add_access_token(attacker, "private")
             |> post(~p"/api/endpoints", %{
               name: "test",
               language: "pg_sql",
               query: "select 1",
               backend_id: victim_backend.id
             })
             |> json_response(404)
    end
  end

  describe "update/2" do
    for method <- [:put, :patch] do
      @tag method: method
      test "#{method} reports saved changes when cache invalidation fails", context do
        endpoint = hd(context.endpoints)

        expect(Endpoints, :update_query, fn actor, query, params, origin ->
          {:ok, updated} =
            Mimic.call_original(Endpoints, :update_query, [actor, query, params, origin])

          {:error, {:saved, updated, :cache_invalidation_failed}}
        end)

        conn = add_access_token(context.conn, context.user, ~w(private))
        path = ~p"/api/endpoints/#{endpoint.token}"
        params = %{name: "saved despite invalidation failure"}

        response =
          case context.method do
            :put -> put(conn, path, params)
            :patch -> patch(conn, path, params)
          end
          |> json_response(503)

        assert response["saved"] == true
        assert response["endpoint"]["name"] == params.name
        assert response["error"] =~ "Changes saved"
        assert Endpoints.get_endpoint_query(endpoint.id).name == params.name
      end
    end

    test "updates an existing endpoint query from a user", %{
      conn: conn,
      user: user,
      endpoints: [endpoint | _]
    } do
      name = TestUtils.random_string()
      token = endpoint.token

      initial_versions = PaperTrail.get_versions(Endpoints.EndpointQuery, endpoint.id)

      response =
        conn
        |> add_access_token(user, ~w(private))
        |> patch(~p"/api/endpoints/#{token}", %{name: name})
        |> text_response(204)

      assert response == ""

      another_name = TestUtils.random_string()

      response =
        conn
        |> add_access_token(user, ~w(private))
        |> put(~p"/api/endpoints/#{token}", %{name: another_name})
        |> json_response(200)

      assert %{"name" => ^another_name, "token" => ^token} = response

      assert_in_delta length(initial_versions),
                      length(PaperTrail.get_versions(Endpoints.EndpointQuery, endpoint.id)),
                      2
    end

    test "returns 422 for a language endpoints cannot run", %{
      conn: conn,
      user: user,
      endpoints: [endpoint | _]
    } do
      for params <- [%{language: "lql"}, %{language: "lql", query: "select 2 as b"}] do
        response =
          conn
          |> add_access_token(user, ~w(private))
          |> patch(~p"/api/endpoints/#{endpoint.token}", params)
          |> json_response(422)

        assert %{"errors" => %{"language" => [_message]}} = response
      end

      assert %{language: :bq_sql} = Endpoints.get_endpoint_query(endpoint.id)

      response =
        conn
        |> add_access_token(user, ~w(private))
        |> post(~p"/api/endpoints", %{
          name: TestUtils.random_string(),
          language: "lql",
          query: "select 1 as a"
        })
        |> json_response(422)

      assert %{"errors" => %{"language" => [_message]}} = response
    end

    test "returns not found if doesn't own the endpoint query", %{
      conn: conn,
      endpoints: [endpoint | _]
    } do
      invalid_user = insert(:user)

      conn
      |> add_access_token(invalid_user, ~w(private))
      |> patch(~p"/api/endpoints/#{endpoint.token}", %{name: TestUtils.random_string()})
      |> json_response(404)
    end

    test "returns 422 on bad arguments", %{
      conn: conn,
      user: user,
      endpoints: [endpoint | _]
    } do
      response =
        conn
        |> add_access_token(user, ~w(private))
        |> patch(~p"/api/endpoints/#{endpoint.token}", %{name: 123})
        |> json_response(422)

      assert %{"errors" => %{"name" => ["is invalid"]}} = response
    end

    test "attacker cannot update their endpoint to use another user's backend", %{conn: conn} do
      attacker = insert(:user, endpoints_beta: true)
      victim = insert(:user)
      endpoint = insert(:endpoint, user: attacker)

      victim_backend =
        insert(:backend,
          user: victim,
          type: :postgres,
          config: %{url: "postgresql://victim.local/logflare"}
        )

      conn
      |> add_access_token(attacker, "private")
      |> patch(~p"/api/endpoints/#{endpoint.token}", %{backend_id: victim_backend.id})

      assert %{backend_id: backend_id} = Logflare.Endpoints.get_endpoint_query(endpoint.id)
      refute backend_id == victim_backend.id
    end
  end

  describe "delete/2" do
    test "deletes an existing endpoint query from a user", %{
      conn: conn,
      user: user,
      endpoints: [endpoint | _]
    } do
      name = TestUtils.random_string()

      conn
      |> add_access_token(user, ~w(private))
      |> delete(~p"/api/endpoints/#{endpoint.token}", %{name: name})
      |> text_response(204)

      conn
      |> add_access_token(user, ~w(private))
      |> get(~p"/api/endpoints/#{endpoint.token}")
      |> json_response(404)

      assert [%_{meta: meta, event: "delete"}] =
               PaperTrail.get_versions(Endpoints.EndpointQuery, endpoint.id)

      assert meta["endpoint_snapshot"]["query"] == endpoint.query
    end

    test "returns not found if doesn't own the endpoint query", %{
      conn: conn,
      endpoints: [endpoint | _]
    } do
      invalid_user = insert(:user)

      conn
      |> add_access_token(invalid_user, ~w(private))
      |> delete(~p"/api/endpoints/#{endpoint.token}", %{name: TestUtils.random_string()})
      |> json_response(404)
    end
  end

  describe "managed_by" do
    test "is documented on the params and response schemas" do
      for schema <- [EndpointApiParams, EndpointApiSchema] do
        assert schema.schema().properties.managed_by == ManagedBy
        assert schema.schema().properties.managed_by_url == ManagedByUrl
      end
    end

    test "create sets it and read returns it", %{conn: conn, user: user} do
      response =
        conn
        |> add_access_token(user, ~w(private))
        |> post(~p"/api/endpoints", %{
          name: TestUtils.random_string(),
          query: "select a from logs",
          managed_by: "logflare-iac"
        })
        |> json_response(201)

      assert response["managed_by"] == "logflare-iac"

      assert %{"managed_by" => "logflare-iac"} =
               conn
               |> add_access_token(user, ~w(private))
               |> get(~p"/api/endpoints/#{response["token"]}")
               |> json_response(200)
    end

    test "update of a managed endpoint succeeds and null clears it", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user, managed_by: "logflare-iac")
      name = TestUtils.random_string()

      assert %{"name" => ^name, "managed_by" => "logflare-iac"} =
               conn
               |> add_access_token(user, ~w(private))
               |> put(~p"/api/endpoints/#{endpoint.token}", %{name: name})
               |> json_response(200)

      assert %{"managed_by" => nil} =
               conn
               |> add_access_token(user, ~w(private))
               |> put(~p"/api/endpoints/#{endpoint.token}", %{managed_by: nil})
               |> json_response(200)

      assert Endpoints.get_endpoint_query(endpoint.id).managed_by == nil
    end

    test "rejects an invalid value", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user)

      assert %{"errors" => %{"managed_by" => [_ | _]}} =
               conn
               |> add_access_token(user, ~w(private))
               |> put(~p"/api/endpoints/#{endpoint.token}", %{
                 managed_by: String.duplicate("a", 65)
               })
               |> json_response(422)
    end

    test "managed_by_url is set on create, read, updated and cleared with null", %{
      conn: conn,
      user: user
    } do
      response =
        conn
        |> add_access_token(user, ~w(private))
        |> post(~p"/api/endpoints", %{
          name: TestUtils.random_string(),
          query: "select a from logs",
          managed_by: "logflare-iac",
          managed_by_url: "https://github.com/acme/infra"
        })
        |> json_response(201)

      assert response["managed_by_url"] == "https://github.com/acme/infra"

      assert %{"managed_by_url" => "https://github.com/acme/infra"} =
               conn
               |> add_access_token(user, ~w(private))
               |> get(~p"/api/endpoints/#{response["token"]}")
               |> json_response(200)

      assert %{"managed_by_url" => "https://github.com/acme/other"} =
               conn
               |> add_access_token(user, ~w(private))
               |> put(~p"/api/endpoints/#{response["token"]}", %{
                 managed_by_url: "https://github.com/acme/other"
               })
               |> json_response(200)

      assert %{"managed_by" => "logflare-iac", "managed_by_url" => nil} =
               conn
               |> add_access_token(user, ~w(private))
               |> put(~p"/api/endpoints/#{response["token"]}", %{managed_by_url: nil})
               |> json_response(200)
    end

    test "an empty string returns 422 and keeps the stored values", %{conn: conn, user: user} do
      endpoint =
        insert(:endpoint,
          user: user,
          managed_by: "logflare-iac",
          managed_by_url: "https://github.com/acme/infra"
        )

      for field <- [:managed_by, :managed_by_url] do
        assert %{"errors" => %{} = errors} =
                 conn
                 |> add_access_token(user, ~w(private))
                 |> put(~p"/api/endpoints/#{endpoint.token}", %{field => ""})
                 |> json_response(422)

        assert Map.has_key?(errors, Atom.to_string(field))
      end

      assert %{managed_by: "logflare-iac", managed_by_url: "https://github.com/acme/infra"} =
               Endpoints.get_endpoint_query(endpoint.id)
    end

    test "managed_by_url without managed_by returns 422", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user)

      assert %{"errors" => %{"managed_by" => [_ | _]}} =
               conn
               |> add_access_token(user, ~w(private))
               |> put(~p"/api/endpoints/#{endpoint.token}", %{
                 managed_by_url: "https://github.com/acme/infra"
               })
               |> json_response(422)

      assert Endpoints.get_endpoint_query(endpoint.id).managed_by_url == nil
    end

    test "rejects a managed_by_url that is not http or https", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user)

      assert %{"errors" => %{"managed_by_url" => [_ | _]}} =
               conn
               |> add_access_token(user, ~w(private))
               |> put(~p"/api/endpoints/#{endpoint.token}", %{
                 managed_by_url: "javascript:alert(1)"
               })
               |> json_response(422)
    end

    test "delete of a managed endpoint succeeds", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user, managed_by: "logflare-iac")

      conn
      |> add_access_token(user, ~w(private))
      |> delete(~p"/api/endpoints/#{endpoint.token}")
      |> text_response(204)

      refute Endpoints.get_endpoint_query(endpoint.id)
    end
  end
end
