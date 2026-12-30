defmodule LogflareWeb.EndpointsLiveTest do
  @moduledoc false

  use LogflareWeb.ConnCase

  import Logflare.ClickHouseMappedEvents, only: [build_mapped_log_event: 1]
  import Logflare.DataCase, only: [setup_clickhouse_test: 1]

  alias GoogleApi.BigQuery.V2.Model
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Endpoints
  alias Logflare.Repo

  setup %{conn: conn} do
    insert(:plan)
    user = insert(:user)
    team = insert(:team, user: user)
    conn = login_user(conn, user)
    {:ok, user: user, team: team, conn: conn}
  end

  describe "unauthorized" do
    test "attacker cannot delete another user's endpoint", %{conn: conn} do
      attacker = insert(:user, endpoints_beta: true)
      victim = insert(:user, endpoints_beta: true)
      endpoint = insert(:endpoint, user: victim)

      {:ok, view, _html} =
        conn
        |> login_user(attacker)
        |> live_with_redirect(~p"/endpoints")

      render_hook(view, "delete-endpoint", %{"endpoint_id" => to_string(endpoint.id)})

      assert Logflare.Endpoints.get_endpoint_query(endpoint.id)
    end

    test "attacker cannot attach another user's backend to an endpoint", %{conn: conn} do
      attacker = insert(:user, endpoints_beta: true)
      victim = insert(:user, endpoints_beta: true)
      backend = insert(:postgres_backend, user: victim, name: "Victim Postgres")

      {:ok, view, _html} =
        conn
        |> login_user(attacker)
        |> live_with_redirect(~p"/endpoints/new")

      view
      |> element("form#endpoint")
      |> render_submit(%{
        endpoint: %{
          backend_id: backend.id,
          name: "forged endpoint",
          query: "select 1"
        }
      })

      assert render(view) =~ "Backend not found"

      endpoints = Logflare.Endpoints.list_endpoints_by(user_id: attacker.id)
      refute Enum.any?(endpoints, &(&1.backend_id == backend.id))
    end

    test "attacker cannot preview query another user's backend", %{conn: conn} do
      attacker = insert(:user, endpoints_beta: true)
      victim = insert(:user, endpoints_beta: true)
      backend = insert(:postgres_backend, user: victim, config: postgres_backend_config())

      {:ok, view, _html} =
        conn
        |> login_user(attacker)
        |> live_with_redirect(~p"/endpoints/new")

      view
      |> element("form#endpoint")
      |> render_change(%{
        endpoint: %{
          backend_id: backend.id,
          name: "forged endpoint",
          query: "SELECT 1 as testing"
        }
      })

      html =
        view
        |> element("form[phx-submit='run-query']")
        |> render_submit(%{
          run: %{
            query: "SELECT 1 as testing",
            params: %{}
          }
        })

      assert html =~ "Backend not found"
    end
  end

  describe "team member access" do
    setup %{conn: conn} do
      owner = insert(:user, endpoints_beta: true)
      team = insert(:team, user: owner)
      member = insert(:team_user, team: team)

      member_team = insert(:team, user: insert(:user, endpoints_beta: true))
      insert(:team_user, team: member_team, email: member.email)

      member_conn = login_user(conn, owner, member)
      {:ok, view, _html} = live(member_conn, ~p"/endpoints/new?t=#{team.id}")

      [view: view, owner: owner, member_team: member_team]
    end

    test "can save a team endpoint on a team backend", %{view: view, owner: owner} do
      team_backend = insert(:postgres_backend, user: owner)

      save_endpoint(view, team_backend)

      assert [%{backend_id: backend_id}] = Endpoints.list_endpoints_by(user_id: owner.id)
      assert backend_id == team_backend.id
    end

    test "can save a team endpoint on a backend from another team the member belongs to", %{
      view: view,
      owner: owner,
      member_team: member_team
    } do
      member_team_backend = insert(:postgres_backend, user: member_team.user)

      save_endpoint(view, member_team_backend)

      assert [%{backend_id: backend_id}] = Endpoints.list_endpoints_by(user_id: owner.id)
      assert backend_id == member_team_backend.id
    end

    test "cannot save a team endpoint on a backend only the team owner can access", %{
      view: view,
      owner: owner
    } do
      invited_backend = insert(:postgres_backend, user: invited_team(owner).user)

      assert save_endpoint(view, invited_backend) =~ "Backend not found"
      assert Endpoints.list_endpoints_by(user_id: owner.id) == []
    end

    test "cannot preview a query on a backend only the team owner can access", %{
      view: view,
      owner: owner
    } do
      invited_backend =
        insert(:postgres_backend,
          user: invited_team(owner).user,
          config: postgres_backend_config()
        )

      assert preview_query(view, invited_backend) =~ "Backend not found"
    end

    test "can preview a query on a backend from another team the member belongs to", %{
      view: view,
      member_team: member_team
    } do
      member_team_backend =
        insert(:postgres_backend, user: member_team.user, config: postgres_backend_config())

      backend_id = member_team_backend.id

      Mimic.expect(Endpoints, :run_query_string, fn _user, _query, opts ->
        assert opts[:backend_id] == backend_id
        {:ok, %{rows: [%{"testing" => "preview-ok"}]}}
      end)

      assert preview_query(view, member_team_backend) =~ "preview-ok"
    end

    test "an owner viewing a team they were invited to can save on its backends", %{
      conn: conn,
      owner: owner
    } do
      invited_team = invited_team(owner)
      invited_backend = insert(:postgres_backend, user: invited_team.user)

      {:ok, view, _html} =
        conn
        |> login_user(owner)
        |> live(~p"/endpoints/new?t=#{invited_team.id}")

      save_endpoint(view, invited_backend)

      assert [%{backend_id: backend_id}] =
               Endpoints.list_endpoints_by(user_id: invited_team.user.id)

      assert backend_id == invited_backend.id
    end

    test "an owner on their home team can save on a backend from a team they were invited to",
         %{conn: conn, owner: owner} do
      invited_backend = insert(:postgres_backend, user: invited_team(owner).user)

      {:ok, view, _html} =
        conn
        |> login_user(owner)
        |> live_with_redirect(~p"/endpoints/new")

      save_endpoint(view, invited_backend)

      assert [%{backend_id: backend_id}] = Endpoints.list_endpoints_by(user_id: owner.id)
      assert backend_id == invited_backend.id
    end

    defp invited_team(owner) do
      invited_team = insert(:team, user: insert(:user, endpoints_beta: true))
      insert(:team_user, team: invited_team, email: owner.email)
      invited_team
    end

    defp preview_query(view, backend) do
      view
      |> element("form#endpoint")
      |> render_change(%{
        endpoint: %{
          backend_id: backend.id,
          name: "preview endpoint",
          query: "SELECT 1 as testing"
        }
      })

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{run: %{query: "SELECT 1 as testing", params: %{}}})
    end

    defp save_endpoint(view, backend) do
      render_hook(view, "save-endpoint", %{
        "endpoint" => %{
          "backend_id" => to_string(backend.id),
          "name" => "team endpoint #{System.unique_integer([:positive])}",
          "query" => "select 1"
        }
      })
    end
  end

  describe "enforced ClickHouse settings" do
    for sandbox? <- [false, true] do
      @tag sandbox?: sandbox?
      test "open endpoint test views use current limits (sandbox: #{sandbox?})", %{
        conn: conn,
        user: user,
        sandbox?: sandbox?
      } do
        admin = insert(:user, admin: true)
        backend = insert(:backend, user: user, type: :clickhouse)

        endpoint =
          insert(:endpoint,
            user: user,
            backend: backend,
            language: :ch_sql,
            sandboxable: true,
            query: "WITH data AS (SELECT 1 AS n) SELECT n FROM data"
          )

        {:ok, view, _} = live_with_redirect(conn, ~p"/endpoints/#{endpoint.id}")

        for settings <- [%{"max_execution_time" => 5}, %{"max_execution_time" => 3}, %{}] do
          assert {:ok, current} =
                   Logflare.Endpoints.configure_enforced_clickhouse_settings(
                     admin,
                     endpoint,
                     settings
                   )

          request_timeout? = not sandbox? and settings != %{}

          expect(ClickHouseAdaptor, :execute_query, fn backend, {sql, _, _, query}, opts ->
            assert query.enforced_clickhouse_settings == current.enforced_clickhouse_settings
            assert {:ok, sql} = ClickHouseAdaptor.prepare_query(backend, sql, opts)

            if settings == %{} do
              refute sql =~ "max_execution_time"
            else
              timeout = if request_timeout?, do: 2, else: settings["max_execution_time"]
              assert sql =~ "max_execution_time = #{timeout}"
            end

            assert sql =~ if(sandbox?, do: "SELECT n FROM data", else: "SELECT 2 AS n")

            {:ok, QueryResult.new([%{"n" => 2}], %{total_bytes_processed: 0})}
          end)

          payload =
            cond do
              sandbox? ->
                %{params: %{}, sandbox_query: "SELECT n FROM data", query_mode: "sql"}

              request_timeout? ->
                %{params: %{}, query: "SELECT 2 AS n SETTINGS max_execution_time = 2"}

              true ->
                %{params: %{}, query: "SELECT 2 AS n"}
            end

          view |> element("#endpoint-test-form") |> render_submit(%{run: payload})

          assert render(view) =~
                   "Ran #{if sandbox?, do: "sandbox query", else: "query"} successfully"
        end
      end
    end

    test "only admins see and can save settings, including for another user's endpoint", %{
      conn: conn
    } do
      admin = insert(:user, admin: true, endpoints_beta: true)
      owner = insert(:user, endpoints_beta: true)
      backend = insert(:backend, user: owner, type: :clickhouse)
      endpoint = insert(:endpoint, user: owner, backend: backend, language: :ch_sql)

      {:ok, view, _html} =
        conn
        |> login_user(admin)
        |> live_with_redirect(~p"/endpoints/#{endpoint.id}/edit")

      assert has_element?(view, "#enforced-settings-form")
      refute has_element?(view, "form#endpoint")

      view
      |> element("#enforced-settings-form")
      |> render_submit(%{settings: %{max_rows_to_read: "100", max_execution_time: "5"}})

      assert Logflare.Endpoints.get_endpoint_query(endpoint.id).enforced_clickhouse_settings == %{
               "max_rows_to_read" => 100,
               "max_execution_time" => 5,
               "read_overflow_mode" => "throw",
               "timeout_overflow_mode" => "throw"
             }

      html =
        view
        |> element("#enforced-settings-form")
        |> render_submit(%{settings: %{max_rows_to_read: "0"}})

      assert html =~ "Invalid enforced ClickHouse setting"

      assert Logflare.Endpoints.get_endpoint_query(endpoint.id).enforced_clickhouse_settings[
               "max_rows_to_read"
             ] == 100

      view
      |> element("#enforced-settings-form")
      |> render_submit(%{settings: %{max_rows_to_read: "", max_execution_time: ""}})

      assert Logflare.Endpoints.get_endpoint_query(endpoint.id).enforced_clickhouse_settings ==
               %{}
    end

    test "incomplete invalidation reports that settings were saved without crashing", %{
      conn: conn
    } do
      admin = insert(:user, admin: true, endpoints_beta: true)
      backend = insert(:backend, user: admin, type: :clickhouse)

      endpoint =
        insert(:endpoint,
          user: admin,
          backend: backend,
          language: :ch_sql,
          cache_duration_seconds: 60,
          proactive_requerying_seconds: 60
        )

      cache = start_supervised!({Logflare.Endpoints.ResultsCache, {endpoint, %{}, []}})

      {:ok, view, _} =
        conn |> login_user(admin) |> live_with_redirect(~p"/endpoints/#{endpoint.id}/edit")

      :ok = :sys.suspend(cache)

      try do
        html =
          view
          |> element("#enforced-settings-form")
          |> render_submit(%{settings: %{max_execution_time: "5"}})

        assert html =~ "Settings saved, but cache invalidation is incomplete"

        assert Logflare.Endpoints.get_endpoint_query(endpoint.id).enforced_clickhouse_settings[
                 "max_execution_time"
               ] == 5

        assert render(view) =~ "enforced-settings-form"
      after
        :sys.resume(cache)
      end
    end

    test "admin endpoint owners can edit the endpoint and its protected limits", %{conn: conn} do
      admin = insert(:user, admin: true, endpoints_beta: true)
      backend = insert(:backend, user: admin, type: :clickhouse)
      endpoint = insert(:endpoint, user: admin, backend: backend, language: :ch_sql)

      {:ok, view, _html} =
        conn
        |> login_user(admin)
        |> live_with_redirect(~p"/endpoints/#{endpoint.id}/edit")

      assert has_element?(view, "form#endpoint")
      assert has_element?(view, "#enforced-settings-form")
    end

    test "revoking admin access prevents saves even in an open edit view", %{conn: conn} do
      admin = insert(:user, admin: true, endpoints_beta: true)
      backend = insert(:backend, user: admin, type: :clickhouse)
      endpoint = insert(:endpoint, user: admin, backend: backend, language: :ch_sql)

      {:ok, view, _html} =
        conn
        |> login_user(admin)
        |> live_with_redirect(~p"/endpoints/#{endpoint.id}/edit")

      assert has_element?(view, "#enforced-settings-form")
      admin |> Ecto.Changeset.change(admin: false) |> Logflare.Repo.update!()

      html =
        render_hook(view, "save-enforced-settings", %{
          "settings" => %{"max_rows_to_read" => "100"}
        })

      assert html =~ "Not authorized to configure ClickHouse settings"

      assert Logflare.Endpoints.get_endpoint_query(endpoint.id).enforced_clickhouse_settings ==
               %{}
    end

    test "ordinary endpoint owners cannot see or forge changes to enforced settings", %{
      conn: conn,
      user: user
    } do
      backend = insert(:backend, user: user, type: :clickhouse)
      endpoint = insert(:endpoint, user: user, backend: backend, language: :ch_sql)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/endpoints/#{endpoint.id}/edit")

      refute has_element?(view, "#enforced-settings-form")

      html =
        render_hook(view, "save-enforced-settings", %{
          "settings" => %{"max_rows_to_read" => "100"}
        })

      assert html =~ "Not authorized to configure ClickHouse settings"

      assert Logflare.Endpoints.get_endpoint_query(endpoint.id).enforced_clickhouse_settings ==
               %{}

      view
      |> element("form#endpoint")
      |> render_submit(%{endpoint: %{enforced_clickhouse_settings: %{"max_rows_to_read" => 100}}})

      assert Logflare.Endpoints.get_endpoint_query(endpoint.id).enforced_clickhouse_settings ==
               %{}
    end

    test "admin settings form is absent for non-ClickHouse endpoints", %{conn: conn, user: user} do
      admin = insert(:user, admin: true, endpoints_beta: true)
      endpoint = insert(:endpoint, user: user)

      {:ok, view, _html} =
        conn
        |> login_user(admin)
        |> live_with_redirect(~p"/endpoints/#{endpoint.id}/edit")

      refute has_element?(view, "#enforced-settings-form")
    end
  end

  describe "with existing endpoint" do
    setup %{user: user} do
      {:ok, endpoint: insert(:endpoint, user: user)}
    end

    test "list endpoints", %{conn: conn, endpoint: endpoint, team: team, user: user} do
      backend = insert(:postgres_backend, user: user, name: "Test Postgres")

      postgres_endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :pg_sql,
          name: "postgres endpoint"
        )

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints")

      # intro message and link to docs
      assert has_element?(view, "p", "are GET JSON API endpoints")
      # link to docs
      assert has_element?(view, ".subhead a", "docs")
      # link to access tokens
      assert has_element?(view, ".subhead a", "access tokens")

      # description
      assert has_element?(view, "ul li p", endpoint.description)
      assert has_element?(view, "ul li *[title='Auth enabled']")
      assert has_element?(view, "ul li span", "BigQuery SQL")

      postgres_endpoint_html = view |> element("ul li", postgres_endpoint.name) |> render()
      assert postgres_endpoint_html =~ "Postgres SQL"
      assert postgres_endpoint_html =~ backend.name

      # link to show
      view
      |> element("ul li a", endpoint.name)
      |> render_click()

      assert_patched(view, "/endpoints/#{endpoint.id}?t=#{team.id}")
      assert_query_displayed(view, endpoint.query)
    end

    test "show endpoint", %{conn: conn, endpoint: endpoint, team: team} do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")
      assert has_element?(view, "h1,h2,h3,h4,h5", endpoint.name)
      assert_query_displayed(view, endpoint.query)
      assert has_element?(view, "p", endpoint.description)
      refute has_element?(view, "#endpoint-call-examples details")
      refute render(view) =~ "LF-ENDPOINT-REDACT-PII"
      refute render(view) =~ "LF-ENDPOINT-BIGQUERY-RESERVATION"

      # link to edit
      assert element(view, ".subhead a", "edit") |> render_click() =~ "/edit"
      assert_patched(view, "/endpoints/#{endpoint.id}/edit?t=#{team.id}")
    end

    test "shows a negative refresh interval as disabled while caching stays enabled", %{
      conn: conn,
      endpoint: endpoint
    } do
      endpoint
      |> Ecto.Changeset.change(cache_duration_seconds: 60, proactive_requerying_seconds: -1)
      |> Repo.update!()

      {:ok, _view, html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")
      text = html |> Floki.parse_document!() |> Floki.text()

      assert text =~ ~r/Caching:\s*60 seconds/
      assert text =~ ~r/Cache warming:\s*disabled/
    end

    test "includes enabled endpoint headers in UUID and name curl examples", %{
      conn: conn,
      user: user
    } do
      endpoint =
        insert(:endpoint,
          user: user,
          enable_auth: true,
          redact_pii: true,
          enable_dynamic_reservation: true
        )

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      commands =
        view
        |> render()
        |> Floki.parse_document!()
        |> Floki.find("#endpoint-call-examples pre code")
        |> Enum.map(&Floki.text/1)

      assert length(commands) == 2

      assert Enum.all?(commands, fn command ->
               command =~ "LF-ENDPOINT-REDACT-PII: true" and
                 command =~ "LF-ENDPOINT-BIGQUERY-RESERVATION: projects/PROJECT"
             end)

      reservations = [
        {"projects/1234/locations/au/reservations/5678",
         "projects/1234/locations/au/reservations/5678"},
        {"projects/1234/locations/au/reservations/5678'; echo exploited #\"",
         "projects/1234/locations/au/reservations/5678; echo exploited #"}
      ]

      Enum.each(reservations, fn {reservation, expected_reservation} ->
        assert view
               |> element("#endpoint-test-form")
               |> render_change(%{run: %{reservation: reservation}})
               |> Floki.parse_fragment!()
               |> Floki.find("#endpoint-call-examples pre code")
               |> Enum.count(fn command ->
                 Floki.text(command) =~
                   "LF-ENDPOINT-BIGQUERY-RESERVATION: #{expected_reservation}'"
               end) == 2
      end)
    end

    test "hides expanded query when it matches the endpoint query", %{conn: conn, user: user} do
      {:ok, query} = Logflare.Sql.format("select 75 as version_number")
      endpoint = insert(:endpoint, user: user, query: query)

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      refute has_element?(view, "#endpoint-query-nav")
      refute has_element?(view, "#expanded-endpoint-query")
      assert has_element?(view, "#endpoint-query-nav-panels #endpoint-query", "75")
    end

    test "show endpoint -> edit endpoint", %{conn: conn, endpoint: endpoint} do
      {:ok, view, html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}/edit")
      assert html =~ "/edit"
      assert has_element?(view, "h1,h2,h3,h4,h5", endpoint.name)

      refute has_element?(view, "#endpoint-call-examples")

      new_query = "select current_timestamp() as my_time"

      view
      |> element("form#endpoint")
      |> render_submit(%{
        endpoint: %{
          query: new_query
        }
      })

      # show the endpoint
      assert_query_displayed(view, new_query)
    end

    test "edit endpoint with redact_pii checkbox", %{conn: conn, endpoint: endpoint} do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}/edit")

      # Check that the redact_pii checkbox is present
      assert has_element?(view, "input[type=checkbox][name=\"endpoint[redact_pii]\"]")

      # Submit form with redact_pii enabled
      view
      |> element("form#endpoint")
      |> render_submit(%{
        endpoint: %{
          redact_pii: true
        }
      })

      assert render(view) =~ ~r/Redact PII:.*enabled/
    end

    test "delete endpoint from edit", %{conn: conn, endpoint: endpoint, team: team} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/endpoints/#{endpoint.id}/edit")

      assert {:error, {:live_redirect, %{to: "/endpoints?t=" <> _}}} =
               view |> element("button", "Delete") |> render_click()

      # link back to list, removed from endpoints list
      {:ok, view, _html} = live_with_redirect(conn, ~p"/endpoints?t=#{team.id}")
      refute has_element?(view, "*", endpoint.name)

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")
      assert has_element?(view, "*", "Endpoint Not Found")
    end
  end

  test "editing an endpoint preserves unset cache settings unless values are entered", %{
    conn: conn,
    user: user
  } do
    endpoint =
      build(:endpoint, user: user)
      |> Ecto.Changeset.change(cache_duration_seconds: nil, proactive_requerying_seconds: nil)
      |> Repo.insert!()

    edit_path = "/endpoints/#{endpoint.id}/edit"
    {:ok, view, _html} = live_with_redirect(conn, edit_path)

    view
    |> form("#endpoint", endpoint: %{name: "Renamed endpoint"})
    |> render_submit()

    updated = Endpoints.get_endpoint_query(endpoint.id)
    assert updated.name == "Renamed endpoint"
    assert is_nil(updated.cache_duration_seconds)
    assert is_nil(updated.proactive_requerying_seconds)

    {:ok, view, _html} = live_with_redirect(conn, edit_path)

    view
    |> form("#endpoint",
      endpoint: %{cache_duration_seconds: "60", proactive_requerying_seconds: "0"}
    )
    |> render_submit()

    updated = Endpoints.get_endpoint_query(endpoint.id)
    assert updated.cache_duration_seconds == 60
    assert updated.proactive_requerying_seconds == 0
  end

  describe "endpoint versions" do
    setup %{user: user} do
      [endpoint: insert(:endpoint, user: user)]
    end

    test "show page versions link navigates with team param", %{
      conn: conn,
      endpoint: endpoint,
      team: team
    } do
      {:ok, view, _html} = live(conn, ~p"/endpoints/#{endpoint.id}?t=#{team}")

      assert {:error, {:live_redirect, %{to: to}}} =
               view
               |> element(".subhead a", "versions")
               |> render_click()

      assert to == "/endpoints/#{endpoint.id}/versions?t=#{team.id}"
    end
  end

  test "index -> new endpoint", %{conn: conn, team: team} do
    {:ok, view, _html} = live_with_redirect(conn, "/endpoints")

    assert view
           |> element("a", "New endpoint")
           |> render_click() =~ ~r/\~\/.+endpoints.+\/new/

    assert_patch(view, "/endpoints/new?t=#{team.id}")
  end

  test "index - show cache count", %{conn: conn, user: user} do
    endpoint = insert(:endpoint, user: user)
    _pid = start_supervised!({Logflare.Endpoints.ResultsCache, {endpoint, %{}, []}})

    {:ok, view, _html} = live_with_redirect(conn, "/endpoints")

    assert render(view) =~ ~r/caches:.+1/
  end

  test "new endpoint", %{conn: conn, team: team} do
    {:ok, view, _html} = live_with_redirect(conn, "/endpoints/new")
    assert view |> has_element?("form#endpoint")

    new_query = "select current_timestamp() as my_time"

    view
    |> element("form#endpoint")
    |> render_submit(%{
      endpoint: %{
        description: "some description",
        name: "some query",
        query: new_query,
        language: "bq_sql"
      }
    }) =~ "created successfully"

    assert has_element?(view, "h1,h2,h3,h4,h5", "some query")
    assert_query_displayed(view, new_query)
    path = assert_patch(view)
    assert path =~ ~r/\/endpoints\/\S+\?t=#{team.id}/
    assert render(view) =~ "some description"
  end

  test "new endpoint displays validation messages", %{conn: conn} do
    {:ok, view, _html} = live_with_redirect(conn, "/endpoints/new")

    params = %{
      name: "",
      query: "",
      max_limit: 0,
      language: "bq_sql"
    }

    html =
      view
      |> element("form#endpoint")
      |> render_submit(%{endpoint: params})

    assert has_element?(view, "#endpoint_name + .help-block", "can't be blank")
    assert has_element?(view, "#endpoint_query_editor > .help-block", "can't be blank")
    assert html =~ "must be greater than 0"

    html =
      view
      |> element("form#endpoint")
      |> render_submit(%{endpoint: %{params | max_limit: 10_001}})

    assert html =~ "must be less than 10001"
  end

  test "new endpoint with redact_pii enabled", %{conn: conn} do
    {:ok, view, _html} = live_with_redirect(conn, "/endpoints/new")
    assert view |> has_element?("form#endpoint")

    new_query = "select 'test' as test"

    view
    |> element("form#endpoint")
    |> render_submit(%{
      endpoint: %{
        description: "some description with PII redaction",
        name: "some query with pii",
        query: new_query,
        redact_pii: true,
        language: "bq_sql"
      }
    }) =~ "created successfully"

    assert render(view) =~ ~r/Redact PII:.*enabled/
  end

  describe "parse queries on change" do
    setup do
      [valid_query: "select current_timestamp() as my_time", invalid_query: "bad_query"]
    end

    test "new endpoint", %{
      conn: conn,
      valid_query: valid_query,
      invalid_query: invalid_query,
      team: team
    } do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/new")

      # triggering event handler directly since Monaco does this via JavaScript
      assert view
             |> with_target("#endpoint_query_editor")
             |> render_hook("parse-query", %{"value" => invalid_query}) =~ "SQL Parse error!"

      refute view
             |> with_target("#endpoint_query_editor")
             |> render_hook("parse-query", %{"value" => valid_query}) =~ "SQL Parse error!"

      # Run form is updated with query and declared params
      assert view
             |> with_target("#endpoint_query_editor")
             |> render_hook("parse-query", %{"value" => valid_query <> " where id = @id"})

      assert view |> element(~s|input#run_query[value="#{valid_query}]"|)

      assert has_element?(view, "input[name='run[params][id]']")
      refute has_element?(view, "input[name='run[params][id]'][value]")

      # saves the change
      assert view
             |> element("form", "Save")
             |> render_submit(%{
               endpoint: %{
                 name: "new-endpoint",
                 query: "select @my_param as valid",
                 language: "bq_sql"
               }
             }) =~ "select @my_param as valid"

      path = assert_patch(view)
      assert path =~ ~r/\/endpoints\/\S+\?t=#{team.id}/
    end

    test "edit endpoint", %{conn: conn, user: user, team: team} do
      endpoint = insert(:endpoint, user: user, query: "select @other as initial")
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}/edit")

      # saves the change
      assert view
             |> element("form#endpoint")
             |> render_submit(%{
               endpoint: %{
                 query: "select @my_param as valid"
               }
             })

      assert_query_displayed(view, "select @my_param as valid")

      assert_patched(view, "/endpoints/#{endpoint.id}?t=#{team.id}")
      # no longer has the initail query string
      refute render(view) =~ endpoint.query
      refute render(view) =~ "@other"
      refute render(view) =~ "initial"
    end

    test "editing an existing endpoint tolerates incomplete SQL and recovers", %{
      conn: conn,
      user: user,
      team: team
    } do
      insert(:endpoint, user: user, query: "select 1")
      endpoint = insert(:endpoint, user: user, query: "select @other as initial")
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}/edit")

      for query <- ["select", "select * from", "select '"] do
        change_editor_query(view, query)

        assert has_element?(view, ~s|#endpoint_query[value="#{query}"]|)
        assert has_element?(view, "#endpoint_query_editor > .help-block", "sql parser error")
        assert render(view) =~ "SQL Parse error!"
      end

      assert Logflare.Endpoints.get_endpoint_query(endpoint.id).query == endpoint.query

      query = "select @my_param as valid"
      change_editor_query(view, query)

      assert has_element?(view, ~s|#endpoint_query[value="#{query}"]|)
      refute has_element?(view, "#endpoint_query_editor > .help-block")
      refute render(view) =~ "SQL Parse error!"
      assert has_element?(view, "input[name='run[params][my_param]']")
      refute has_element?(view, "input[name='run[params][other]']")

      view
      |> form("#endpoint")
      |> render_submit()

      assert_patched(view, "/endpoints/#{endpoint.id}?t=#{team.id}")
      assert Logflare.Endpoints.get_endpoint_query(endpoint.id).query == query
    end

    test "saving an existing endpoint with invalid SQL returns validation errors", %{
      conn: conn,
      user: user
    } do
      insert(:endpoint, user: user, query: "select 1")
      endpoint = insert(:endpoint, user: user, query: "select 1")
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}/edit")

      view
      |> element("form#endpoint")
      |> render_submit(%{endpoint: %{query: "select * from"}})

      assert has_element?(view, "#endpoint_query_editor > .help-block", "sql parser error")
      assert Logflare.Endpoints.get_endpoint_query(endpoint.id).query == endpoint.query
    end

    test "bug: edit query with validation errors do not affect saved values", %{
      conn: conn,
      user: user
    } do
      endpoint = insert(:endpoint, user: user, query: "select @other as initial")
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}/edit")

      view
      |> change_editor_query("select @test as changed")

      assert view |> element("#endpoint_query") |> render() =~ "select @test as changed"

      view
      |> element("form#endpoint")
      |> render_change(%{
        endpoint: %{
          name: "changed"
        }
      })

      # should not reset the hidden input
      assert view |> element("#endpoint_query") |> render() =~ "select @test as changed"

      assert view
             |> form("#endpoint")
             |> render_submit(%{
               endpoint: %{
                 name: "changed",
                 query: "select @test as changed_again"
               }
             })

      assert_query_displayed(view, "select @test as changed_again")
      assert render(view) =~ "changed"
    end
  end

  test "show endpoint, auth disabled", %{conn: conn, user: user} do
    endpoint = insert(:endpoint, user: user, query: "select 'id' as id", enable_auth: false)
    {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")
    assert render(view) =~ "Authentication not enabled"
  end

  test "show endpoint, auth enabled", %{conn: conn, user: user} do
    endpoint = insert(:endpoint, user: user, query: "select 'id' as id", enable_auth: true)
    {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")
    refute render(view) =~ "Authentication not enabled"
  end

  describe "run queries" do
    setup do
      pid = self()

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, opts ->
        assert [body: %_{useQueryCache: false}] = opts

        send(
          pid,
          {:opts,
           %{
             useQueryCache: opts[:body].useQueryCache,
             labels: opts[:body].labels,
             max_limit: opts[:body].maxResults
           }}
        )

        {:ok, TestUtils.gen_bq_response([%{"testing" => "results-123"}])}
      end)

      :ok
    end

    test "new endpoint", %{conn: conn, team: team} do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/new")

      refute render(view) =~ "results-123"
      refute has_element?(view, "#endpoint-test-form legend", "Parameters")

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{
        run: %{
          query: "select current_datetime() as new",
          params: %{}
        }
      }) =~ "results-123"

      assert_received {:opts,
                       %{
                         useQueryCache: false,
                         max_limit: 1_000,
                         labels: %{"endpoint_id" => "nil", "managed_by" => "logflare"}
                       }}

      assert has_element?(view, "label", "Description")
      assert has_element?(view, "h3", "Caching")
      assert has_element?(view, "label", "Cache TTL")
      assert has_element?(view, "label", "Proactive Re-querying")
      assert has_element?(view, "label", "Enable query sandboxing")
      assert has_element?(view, "label", "Max rows")
      assert has_element?(view, "label", "Enable authentication")
      assert has_element?(view, "#endpoint-test-plan-tab", "Execution details")

      assert view |> render() =~ ~r/1 .+ processed/

      assert view
             |> element("form#endpoint")
             |> render_submit(%{
               endpoint: %{
                 name: "some name",
                 query: "select current_datetime() as saved"
               }
             }) =~ "saved"

      path = assert_patch(view)
      assert path =~ ~r/\/endpoints\/\S+\?t=#{team.id}/
    end

    test "edit endpoint", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user, max_limit: 2_000)
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}/edit")
      refute render(view) =~ "results-123"

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{}) =~ "results-123"

      assert_received {:opts, %{max_limit: 2_000}}

      assert view
             |> element("form#endpoint")
             |> render_submit(%{
               endpoint: %{
                 description: "different description",
                 query: "select current_datetime() as updated"
               }
             }) =~ "updated"

      assert render(view) =~ "different description"
    end

    test "show endpoint, with params", %{conn: conn, user: user} do
      endpoint =
        insert(:endpoint,
          user: user,
          query: "select 'id' as id, @test_param as param;\n\n",
          labels: "session_id,test=@test_param"
        )

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")
      refute render(view) =~ "results-123"
      assert has_element?(view, "#endpoint-test-form legend", "Parameters")
      assert has_element?(view, "#endpoint-test-form input[name='run[params][test_param]']")
      html = render(view)
      assert html =~ endpoint.token
      assert html =~ inspect(endpoint.max_limit)
      assert html =~ ~r/Caching\:.+#{endpoint.cache_duration_seconds} seconds/
      assert html =~ ~r/Cache warming\:.+#{endpoint.proactive_requerying_seconds} seconds/
      assert html =~ ~r/Query sandboxing\:.+disabled/

      # test the query
      assert view
             |> element("form[phx-submit='run-query']")
             |> render_submit(%{
               run: %{
                 query: endpoint.query,
                 params: %{"test_param" => "my_param_value"}
               }
             }) =~ "results-123"

      assert has_element?(view, "input[value='my_param_value']")

      assert_received {:opts, %{labels: labels}}
      assert labels["endpoint_id"] == endpoint.id |> to_string()
    end
  end

  describe "run query errors" do
    test "backend errors display a generic message", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user, query: "select current_datetime() as ts")

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:error, TestUtils.gen_bq_error("raw backend detail", reason: "backendError")}
      end)

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      html =
        view
        |> element("form[phx-submit='run-query']")
        |> render_submit(%{
          run: %{
            query: endpoint.query,
            params: %{}
          }
        })

      assert html =~ LogflareWeb.QueryErrorHelpers.generic_query_error_message()
      refute html =~ "raw backend detail"
    end
  end

  describe "query plans" do
    test "BigQuery details load the same test job lazily and refresh per run", %{
      conn: conn,
      user: user
    } do
      endpoint =
        insert(:endpoint,
          user: user,
          language: :bq_sql,
          query: "SELECT @value AS value",
          redact_pii: true
        )

      test_pid = self()

      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _, _, opts ->
        request = opts[:body]
        [param] = request.queryParameters
        value = param.parameterValue.value
        send(test_pid, {:executed, value, request})

        response = TestUtils.gen_bq_response([%{"value" => value}])

        {:ok,
         %{
           response
           | cacheHit: false,
             jobReference: %Model.JobReference{
               projectId: "billing-project",
               jobId: "test-#{value}",
               location: "australia-southeast1"
             },
             totalBytesBilled: "10485760",
             totalSlotMs: "73"
         }}
      end)

      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_get, fn _, _, job, _ ->
        send(test_pid, {:loaded, job})

        {:ok,
         %Model.Job{
           statistics: %Model.JobStatistics{
             query: %Model.JobStatistics2{
               queryPlan: [
                 %Model.ExplainQueryStage{
                   name: "#{job}: Filter 203.0.113.5",
                   recordsRead: "19"
                 }
               ]
             }
           }
         }}
      end)

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")
      form = element(view, "#endpoint-test-form")
      render_submit(form, %{run: %{query: endpoint.query, params: %{value: "11"}}})
      assert_receive {:executed, "11", request}
      assert request.jobCreationMode == "JOB_CREATION_REQUIRED"
      refute request.useQueryCache
      refute_receive {:loaded, _}
      assert has_element?(view, "#endpoint-test-results", ~s("value": "11"))

      render_change(form, %{run: %{params: %{value: "99"}}})
      view |> element("#endpoint-test-plan-tab") |> render_click()
      render_async(view)
      assert_receive {:loaded, "test-11"}
      refute_received {:executed, _, _}

      raw_details =
        view
        |> render()
        |> Floki.parse_fragment!()
        |> Floki.find("#endpoint-test-plan pre code")
        |> Floki.text()
        |> Jason.decode!()

      assert raw_details["summary"]["total_bytes_billed"] == "10485760"

      assert [%{"name" => "test-11: Filter REDACTED", "recordsRead" => "19"}] =
               raw_details["stages"]

      refute render(view) =~ "partition_key"
      refute render(view) =~ "203.0.113.5"

      view |> element("#endpoint-test-plan-tab") |> render_click()
      render_async(view)
      refute_received {:loaded, _}

      render_submit(form, %{run: %{query: endpoint.query, params: %{value: "17"}}})
      render_async(view)
      assert_receive {:executed, "17", rerun_request}
      assert rerun_request.jobCreationMode == "JOB_CREATION_REQUIRED"
      refute rerun_request.useQueryCache
      refute_received {:loaded, _}
      refute has_element?(view, "#endpoint-test-plan pre")

      view |> element("#endpoint-test-plan-tab") |> render_click()
      render_async(view)
      assert_receive {:loaded, "test-17"}
      assert has_element?(view, "#endpoint-test-plan pre code", "test-17")
      refute has_element?(view, "#endpoint-test-plan pre code", "test-11")
    end

    test "BigQuery jobs without statistics show metadata and empty stages", %{
      conn: conn,
      user: user
    } do
      endpoint = insert(:endpoint, user: user, query: "SELECT 12 AS difference")
      response = TestUtils.gen_bq_response([%{"difference" => "12"}])

      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _, _, _ ->
        {:ok, %{response | cacheHit: false, totalBytesBilled: "4096"}}
      end)

      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_get, fn _, _, _, _ ->
        {:ok, %Model.Job{}}
      end)

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")
      view |> element("#endpoint-test-form") |> render_submit(%{run: %{query: endpoint.query}})
      view |> element("#endpoint-test-plan-tab") |> render_click()
      render_async(view)

      details =
        view
        |> render()
        |> Floki.parse_fragment!()
        |> Floki.find("#endpoint-test-plan pre code")
        |> Floki.text()
        |> Jason.decode!()

      assert %{
               "summary" => %{"total_bytes_billed" => "4096"},
               "stages" => [],
               "timeline" => []
             } = details

      refute Map.has_key?(details, "note")
    end

    test "BigQuery details errors preserve query results", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user, query: "SELECT 12 AS difference")

      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _, _, _ ->
        response = TestUtils.gen_bq_response([%{"difference" => "12"}])
        {:ok, %{response | cacheHit: false}}
      end)

      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_get, fn _, _, _, _ ->
        {:error, %Tesla.Env{status: 403, body: ~s({"error":{"message":"private credentials"}})}}
      end)

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      view
      |> element("#endpoint-test-form")
      |> render_submit(%{run: %{query: endpoint.query}})

      view |> element("#endpoint-test-plan-tab") |> render_click()
      render_async(view)

      assert has_element?(
               view,
               "#endpoint-test-plan .alert-warning",
               "Could not load execution details"
             )

      assert has_element?(view, "#endpoint-test-results", ~s("difference": "12"))
    end

    test "PostgreSQL test runs show results and a plain-text estimated plan", %{
      conn: conn,
      user: user
    } do
      backend =
        insert(:backend, user: user, type: :postgres, config: postgres_backend_config())

      endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :pg_sql,
          query: "SELECT 19 - 7 AS difference"
        )

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{run: %{query: endpoint.query, params: %{}}})

      assert has_element?(view, "#endpoint-test-results", ~s("difference": 12))
      assert has_element?(view, "#endpoint-test-results-tab[aria-selected='true']")
      assert has_element?(view, "#endpoint-test-plan-tab", "Query plan")

      html = view |> render() |> Floki.parse_fragment!()

      assert [copy] =
               Floki.find(
                 html,
                 ~s(#endpoint-test-output-copy[title="Copy results to clipboard"][aria-label="Copy results to clipboard"])
               )

      commands = copy |> Floki.attribute("phx-click") |> hd() |> Jason.decode!()

      assert Enum.any?(commands, fn command ->
               match?(
                 [
                   "dispatch",
                   %{
                     "event" => "logflare:copy-to-clipboard",
                     "to" => "#endpoint-test-output-tabs-panels > .tab-pane.active code"
                   }
                 ],
                 command
               )
             end)

      view |> element("#endpoint-test-plan-tab") |> render_click()
      render_async(view)

      assert has_element?(view, "#endpoint-test-plan pre code", "Result")
    end

    test "ClickHouse test runs show a query plan", %{conn: conn, user: user} do
      {_source, backend} = setup_clickhouse_test(user: user)
      start_supervised!({ClickHouseAdaptor, backend})

      endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :ch_sql,
          query: "SELECT @value AS value"
        )

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}/edit")

      view
      |> element("#endpoint-test-form")
      |> render_submit(%{run: %{query: endpoint.query, params: %{value: "7"}}})

      view |> element("#endpoint-test-plan-tab") |> render_click()
      render_async(view)
      assert has_element?(view, "#endpoint-test-plan pre code", "ReadFromSystemOne")
    end
  end

  defp change_editor_query(view, query) do
    result =
      view
      |> with_target("#endpoint_query_editor")
      |> render_hook("parse-query", %{"value" => query})

    result
  end

  describe "backend selection" do
    setup tags do
      original_env = Application.get_env(:logflare, :env)
      original_overrides = Application.get_env(:logflare, :feature_flag_override)

      Application.put_env(:logflare, :env, tags[:env] || :test)

      if tags[:feature_overrides] do
        Application.put_env(:logflare, :feature_flag_override, tags[:feature_overrides])
      end

      on_exit(fn ->
        Application.put_env(:logflare, :env, original_env)

        if original_overrides do
          Application.put_env(:logflare, :feature_flag_override, original_overrides)
        else
          Application.delete_env(:logflare, :feature_flag_override)
        end
      end)

      :ok
    end

    setup %{user: user} do
      backend = insert(:backend, user: user, type: :clickhouse, name: "Test ClickHouse")
      {:ok, backend: backend}
    end

    test "shows backend selection when backends exist (flag enabled in test)", %{
      conn: conn,
      backend: _backend
    } do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/new")

      html = render(view)
      assert html =~ "Backend (optional)"
      assert html =~ "(clickhouse)"
      assert html =~ "Default BigQuery backend"
    end

    @tag env: :prod, feature_overrides: %{"endpointBackendSelection" => "false"}
    test "hides backend selection when flag is disabled", %{conn: conn, backend: _backend} do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/new")

      html = render(view)
      refute html =~ "Backend (optional)"
      refute html =~ "Test ClickHouse"
    end

    test "hides backend selection when flag is enabled but no backends exist", %{
      conn: conn,
      backend: backend
    } do
      Logflare.Repo.delete(backend)

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/new")

      html = render(view)
      refute html =~ "Backend (optional)"
    end

    test "language determination works correctly with backend selection", %{
      conn: conn,
      backend: backend
    } do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/new")

      view
      |> element("form#endpoint")
      |> render_change(%{
        endpoint: %{
          backend_id: backend.id,
          name: "test endpoint",
          query: "SELECT 1"
        }
      })

      assert has_element?(view, "#query-language", "ClickHouse SQL")
    end

    test "switching backends twice saves the language of the last backend", %{
      conn: conn,
      user: user,
      backend: backend
    } do
      postgres = insert(:postgres_backend, user: user)
      endpoint = insert(:endpoint, user: user, language: :bq_sql, query: "select 1 as a")
      {:ok, view, _html} = live_with_redirect(conn, ~p"/endpoints/#{endpoint.id}/edit")

      view |> element("form#endpoint") |> render_change(%{endpoint: %{backend_id: backend.id}})
      view |> element("form#endpoint") |> render_change(%{endpoint: %{backend_id: postgres.id}})
      view |> element("form#endpoint") |> render_submit(%{})

      assert %{backend_id: backend_id, language: :pg_sql} = Repo.reload!(endpoint)
      assert backend_id == postgres.id
    end

    test "switching back to the default backend saves the default language", %{
      conn: conn,
      user: user,
      backend: backend
    } do
      endpoint = insert(:endpoint, user: user, language: :bq_sql, query: "select 1 as a")
      {:ok, view, _html} = live_with_redirect(conn, ~p"/endpoints/#{endpoint.id}/edit")

      view |> element("form#endpoint") |> render_change(%{endpoint: %{backend_id: backend.id}})
      view |> element("form#endpoint") |> render_change(%{endpoint: %{backend_id: ""}})
      view |> element("form#endpoint") |> render_submit(%{})

      assert %{backend_id: nil, language: :bq_sql} = Repo.reload!(endpoint)
    end
  end

  describe "backend selection in supabase mode with postgres default backend" do
    TestUtils.setup_single_tenant(backend_type: :postgres, supabase_mode: true)

    setup %{user: user} do
      backend = insert(:backend, user: user, type: :clickhouse, name: "Test ClickHouse")
      {:ok, backend: backend}
    end

    test "keeps the default backend language as BigQuery SQL", %{conn: conn, user: user} do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/new")

      assert render(view) =~ "Default PostgreSQL backend"

      view
      |> element("form#endpoint")
      |> render_submit(%{endpoint: %{name: "default-backend", query: "select 1 as a"}})

      assert [%{backend_id: nil, language: :bq_sql}] =
               Endpoints.list_endpoints_by(user_id: user.id)
    end
  end

  describe "PII redaction" do
    test "PII redaction only affects query results, not query display", %{conn: conn, user: user} do
      endpoint =
        insert(:endpoint,
          user: user,
          query: "select '192.168.1.1' as ip, 'User from 10.0.0.1' as message",
          redact_pii: true
        )

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      assert render(view) =~ ~r/Redact PII:.*enabled/
      visible_code = view |> element("#endpoint-query pre code.sql") |> render()
      assert visible_code =~ "192.168.1.1"
      assert visible_code =~ "10.0.0.1"
      refute has_element?(view, "#expanded-endpoint-query")
    end

    test "PII redaction in query results", %{conn: conn, user: user} do
      endpoint =
        insert(:endpoint,
          user: user,
          query: "select 'test' as message",
          redact_pii: true
        )

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}/edit")

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok,
         TestUtils.gen_bq_response([%{"ip" => "192.168.1.1", "message" => "User from 10.0.0.1"}])}
      end)

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{run: %{query: endpoint.query, params: %{}}})

      assert render(view) =~ "REDACTED"
    end
  end

  test "saving endpoint clears test results", %{conn: conn, user: user} do
    endpoint = insert(:endpoint, user: user, query: "select 'test' as message")
    {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}/edit")

    # Simulate having test results by setting up mock and running query
    GoogleApi.BigQuery.V2.Api.Jobs
    |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
      {:ok, TestUtils.gen_bq_response([%{"testing" => "results-123"}])}
    end)

    view
    |> element("form[phx-submit='run-query']")
    |> render_submit(%{run: %{query: endpoint.query, params: %{}}})

    # Verify test results are shown
    assert render(view) =~ "results-123"

    # Save endpoint
    view |> element("form#endpoint") |> render_submit(%{endpoint: %{description: "updated"}})

    # Verify test results are cleared
    refute render(view) =~ "results-123"
  end

  test "navigating from show to edit clears test results", %{conn: conn, user: user} do
    endpoint = insert(:endpoint, user: user)
    {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

    GoogleApi.BigQuery.V2.Api.Jobs
    |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
      {:ok, TestUtils.gen_bq_response([%{"testing" => "results-123"}])}
    end)

    view
    |> element("form[phx-submit='run-query']")
    |> render_submit(%{run: %{query: endpoint.query, params: %{}}})

    assert render(view) =~ "results-123"

    view |> element(".subhead a", "edit") |> render_click()
    refute render(view) =~ "results-123"
  end

  describe "sandbox query testing UI" do
    setup %{user: user} do
      endpoint =
        insert(:endpoint,
          user: user,
          sandboxable: true,
          query: """
          WITH errors AS (
            SELECT 'test error' as err, 500 as code
          )
          SELECT err, code FROM errors
          """
        )

      {:ok, endpoint: endpoint}
    end

    test "shows sandbox query form when sandboxable is true", %{conn: conn, endpoint: endpoint} do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      assert has_element?(view, "#endpoint-test legend", "Sandbox query (optional)")
      assert has_element?(view, "input[type=radio][value=sql]")
      assert has_element?(view, "input[type=radio][value=lql]")
      assert has_element?(view, "textarea[name='run[sandbox_query]']")
      assert has_element?(view, "input[type=checkbox][name='run[show_transformed]']")
      assert has_element?(view, "button", "Test endpoint")
    end

    test "hides sandbox query form when sandboxable is false", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user, sandboxable: false)
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      refute has_element?(view, "#endpoint-test legend", "Sandbox query (optional)")
      refute has_element?(view, "textarea[name='run[sandbox_query]']")
    end

    test "executes SQL sandbox query successfully", %{conn: conn, endpoint: endpoint} do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response([%{"err" => "test error", "code" => "500"}])}
      end)

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{
        run: %{
          query_mode: "sql",
          sandbox_query: "SELECT err, code FROM errors",
          params: %{},
          show_transformed: "false"
        }
      })

      assert render(view) =~ "Ran sandbox query successfully"
      assert has_element?(view, "h5", "Sandbox Query Results")
      assert render(view) =~ "test error"
      assert render(view) =~ "500"
    end

    test "executes LQL sandbox query successfully", %{conn: conn, endpoint: endpoint} do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response([%{"err" => "test error"}])}
      end)

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{
        run: %{
          query_mode: "lql",
          sandbox_query: "s:err",
          params: %{},
          show_transformed: "false"
        }
      })

      assert render(view) =~ "Ran sandbox query successfully"
      assert has_element?(view, "h5", "Sandbox Query Results")
      assert render(view) =~ "test error"
    end

    test "displays error for invalid table reference in sandbox query", %{
      conn: conn,
      endpoint: endpoint
    } do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{
        run: %{
          query_mode: "sql",
          sandbox_query: "SELECT * FROM unauthorized_table",
          params: %{},
          show_transformed: "false"
        }
      })

      html = render(view)

      assert html =~ "Error occurred when running sandbox query"
      assert has_element?(view, ".alert-danger")
    end

    test "shows transformed query when checkbox is enabled", %{conn: conn, endpoint: endpoint} do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response([%{"err" => "test error"}])}
      end)

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{
        run: %{
          query_mode: "sql",
          sandbox_query: "SELECT err FROM errors",
          params: %{},
          show_transformed: "true"
        }
      })

      assert render(view) =~ "Ran sandbox query successfully"
      assert has_element?(view, "summary", "Show Transformed Query")
      assert render(view) =~ "WITH errors AS"
    end

    test "sandbox query works with parameters", %{conn: conn, user: user} do
      endpoint =
        insert(:endpoint,
          user: user,
          sandboxable: true,
          enable_dynamic_reservation: true,
          query: """
          WITH filtered AS (
            SELECT @test_param as value
          )
          SELECT value FROM filtered
          """
        )

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")
      pid = self()
      reservation = "projects/my-proj/locations/us/reservations/sandbox-test"

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, opts ->
        send(pid, {:reservation, opts[:body].reservation})
        {:ok, TestUtils.gen_bq_response([%{"value" => "test"}])}
      end)

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{
        run: %{
          query_mode: "lql",
          sandbox_query: "s:value",
          params: %{"test_param" => "keep this value"},
          reservation: reservation,
          show_transformed: "true"
        }
      })

      assert_received {:reservation, ^reservation}
      assert render(view) =~ "Ran sandbox query successfully"
      assert render(view) =~ "test"

      assert has_element?(
               view,
               "input[name='run[params][test_param]'][value='keep this value']"
             )

      assert has_element?(view, "input[name='run[reservation]'][value='#{reservation}']")
      assert has_element?(view, "input[name='run[query_mode]'][value='lql'][checked]")
      assert has_element?(view, "textarea[name='run[sandbox_query]']", "s:value")
      assert has_element?(view, "input[name='run[show_transformed]'][checked]")
    end

    test "sandbox query displays query cost for BigQuery", %{conn: conn, endpoint: endpoint} do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        response = TestUtils.gen_bq_response([%{"err" => "test"}])
        # Override totalBytesProcessed to a larger value for testing cost display
        {:ok, %{response | totalBytesProcessed: "1048576"}}
      end)

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{
        run: %{
          query_mode: "sql",
          sandbox_query: "SELECT err FROM errors",
          params: %{},
          show_transformed: "false"
        }
      })

      assert render(view) =~ "Ran sandbox query successfully"
      assert render(view) =~ "processed"
    end

    test "sandbox query handles LQL parsing errors gracefully", %{conn: conn, endpoint: endpoint} do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      # Submit invalid LQL that will fail parsing
      assert view
             |> element("form[phx-submit='run-query']")
             |> render_submit(%{
               run: %{
                 query_mode: "lql",
                 sandbox_query: "m.invalid:field:with:colons",
                 params: %{},
                 show_transformed: "false"
               }
             })

      html = render(view)

      assert html =~ "Error occurred when running sandbox query" or
               has_element?(view, "h5", "Sandbox Query Error")
    end

    test "sandbox query section preserves inputs on error", %{conn: conn, user: user} do
      endpoint =
        insert(:endpoint,
          user: user,
          sandboxable: true,
          enable_dynamic_reservation: true,
          query: """
          WITH filtered AS (
            SELECT @test_param as value
          )
          SELECT value FROM filtered
          """
        )

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")
      reservation = "projects/my-proj/locations/us/reservations/sandbox-error"

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{
        run: %{
          query_mode: "sql",
          sandbox_query: "SELECT * FROM invalid_table",
          params: %{"test_param" => "keep this value"},
          reservation: reservation,
          show_transformed: "true"
        }
      })

      assert render(view) =~ "Error occurred when running sandbox query"

      assert has_element?(
               view,
               "input[name='run[params][test_param]'][value='keep this value']"
             )

      assert has_element?(view, "input[name='run[reservation]'][value='#{reservation}']")
      assert has_element?(view, "input[name='run[query_mode]'][value='sql'][checked]")

      assert has_element?(
               view,
               "textarea[name='run[sandbox_query]']",
               "SELECT * FROM invalid_table"
             )

      assert has_element?(view, "input[name='run[show_transformed]'][checked]")
    end

    test "sandbox query UI shows help text about CTE restrictions", %{
      conn: conn,
      endpoint: endpoint
    } do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      html = render(view)
      assert html =~ "Test how consumers can query your endpoint"
      assert html =~ "?sql="
      assert html =~ "?lql="
      assert html =~ "restricted to the CTE tables"
    end

    test "sandbox query errors do not expose Ecto query internals", %{conn: conn, user: user} do
      endpoint =
        insert(:endpoint,
          user: user,
          sandboxable: true,
          query: """
          WITH event_logs AS (
            SELECT timestamp, event_message FROM YourApp.SourceName
          )
          SELECT * FROM event_logs
          """
        )

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{
        run: %{
          query_mode: "lql",
          sandbox_query: "c:avg(timestamp)",
          params: %{},
          show_transformed: "false"
        }
      })

      # Should show error without exposing Ecto query internals
      assert has_element?(view, ".alert-danger") or
               has_element?(view, "h5", "Sandbox Query Error")

      html = render(view)
      refute html =~ "field(e0"
      refute html =~ "from e0 in"
      refute html =~ "%Ecto.Query{"
    end
  end

  describe "LQL sandbox query with ClickHouse backend" do
    @describetag :integration

    setup %{user: user} do
      edge_source = insert(:source, user: user, name: "edge_function_logs")
      other_source = insert(:source, user: user, name: "postgres_logs")

      {edge_source, backend} = setup_clickhouse_test(source: edge_source, user: user)

      start_supervised!({ClickHouseAdaptor, backend})
      assert :ok = ClickHouseAdaptor.provision_ingest_tables(backend)

      log_events = [
        build_mapped_log_event(
          source: edge_source,
          message: "edge error event",
          body: %{
            "metadata" => %{
              "level" => "error",
              "response_time" => "500",
              "http.status_code" => "500",
              "is_error" => "true",
              "ratio" => "1.5"
            }
          }
        ),
        build_mapped_log_event(
          source: edge_source,
          message: "edge info event",
          body: %{
            "metadata" => %{
              "level" => "info",
              "response_time" => "150",
              "http.status_code" => "200",
              "is_error" => "false",
              "ratio" => "0.75"
            }
          }
        ),
        build_mapped_log_event(
          source: edge_source,
          message: "edge debug event",
          body: %{
            "metadata" => %{
              "level" => "debug",
              "response_time" => "50",
              "http.status_code" => "200",
              "is_error" => "false",
              "ratio" => "0.1"
            }
          }
        ),
        build_mapped_log_event(
          source: other_source,
          message: "postgres error event",
          body: %{
            "metadata" => %{
              "level" => "error",
              "response_time" => "400",
              "http.status_code" => "500",
              "is_error" => "true",
              "ratio" => "0.5"
            }
          }
        ),
        build_mapped_log_event(
          source: other_source,
          message: "postgres info event",
          body: %{
            "metadata" => %{
              "level" => "info",
              "response_time" => "100",
              "http.status_code" => "200",
              "is_error" => "false",
              "ratio" => "0.25"
            }
          }
        )
      ]

      :ok = ClickHouseAdaptor.insert_log_events(backend, log_events, :log)
      Process.sleep(200)

      table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

      endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :ch_sql,
          sandboxable: true,
          query: """
          WITH src AS (
            SELECT timestamp, event_message, severity_text, source_name, log_attributes
            FROM #{table_name}
          )
          SELECT timestamp, event_message, severity_text, source_name, log_attributes FROM src
          """
        )

      # Guard against silent misrouting: the endpoint and backend must be wired
      # to :ch_sql / :clickhouse, otherwise the LiveView could dispatch the
      # sandbox query to BigQuery/Postgres without us noticing.
      assert endpoint.language == :ch_sql
      assert endpoint.backend_id == backend.id
      assert backend.type == :clickhouse
      assert String.starts_with?(table_name, "otel_logs_")

      [endpoint: endpoint, backend: backend, table_name: table_name]
    end

    test "severity_text LQL filter runs against live ClickHouse without syntax error", %{
      conn: conn,
      endpoint: endpoint,
      table_name: table_name
    } do
      {:ok, view, initial_html} =
        live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      # Confirm the LiveView is serving the ClickHouse-language endpoint, not
      # falling back to BigQuery SQL somewhere in the render path.
      assert initial_html =~ "ClickHouse SQL"

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{
        run: %{
          query_mode: "lql",
          sandbox_query: "severity_text:ERROR",
          params: %{},
          show_transformed: "true"
        }
      })

      html = render(view)

      refute html =~ "Error occurred when running sandbox query",
             "Expected severity_text:ERROR LQL filter to succeed against live ClickHouse"

      assert html =~ "Ran sandbox query successfully"
      assert has_element?(view, "h5", "Sandbox Query Results")

      assert html =~ table_name
      assert html =~ ~r/&quot;severity_text&quot;/

      # Fixture inserted 5 events across two sources; exactly 2 have
      # severity_text=ERROR (edge + postgres). Filter must discriminate.
      error_matches = Regex.scan(~r/&quot;severity_text&quot;:\s*&quot;ERROR&quot;/, html)

      assert length(error_matches) == 2,
             "Expected 2 rows for severity_text:ERROR, got #{length(error_matches)}"

      refute html =~ ~r/&quot;severity_text&quot;:\s*&quot;INFO&quot;/,
             "INFO-level rows leaked through severity_text:ERROR filter"

      refute html =~ ~r/&quot;severity_text&quot;:\s*&quot;DEBUG&quot;/,
             "DEBUG-level rows leaked through severity_text:ERROR filter"
    end

    test "source_name LQL filter runs against live ClickHouse without syntax error", %{
      conn: conn,
      endpoint: endpoint,
      table_name: table_name
    } do
      {:ok, view, initial_html} =
        live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      assert initial_html =~ "ClickHouse SQL"

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{
        run: %{
          query_mode: "lql",
          sandbox_query: "source_name:edge_function_logs",
          params: %{},
          show_transformed: "true"
        }
      })

      html = render(view)

      refute html =~ "Error occurred when running sandbox query",
             "Expected source_name:edge_function_logs LQL filter to succeed against live ClickHouse"

      assert html =~ "Ran sandbox query successfully"
      assert has_element?(view, "h5", "Sandbox Query Results")

      assert html =~ table_name
      assert html =~ ~r/&quot;source_name&quot;/

      # Fixture inserted 5 events across two sources; exactly 3 have
      # source_name=edge_function_logs. Postgres-sourced rows must not leak.
      edge_matches =
        Regex.scan(~r/&quot;source_name&quot;:\s*&quot;edge_function_logs&quot;/, html)

      assert length(edge_matches) == 3,
             "Expected 3 rows for source_name:edge_function_logs, got #{length(edge_matches)}"

      refute html =~ ~r/&quot;source_name&quot;:\s*&quot;postgres_logs&quot;/,
             "postgres_logs rows leaked through source_name:edge_function_logs filter"
    end

    test "Map column LQL filters coerce values and run against live ClickHouse", %{
      conn: conn,
      endpoint: endpoint
    } do
      cases = [
        {"numeric >", "log_attributes.response_time:>200",
         ["edge error event", "postgres error event"],
         ["edge info event", "edge debug event", "postgres info event"]},
        {"numeric range", "log_attributes.response_time:100..300",
         ["edge info event", "postgres info event"],
         ["edge error event", "edge debug event", "postgres error event"]},
        {"dotted numeric >=", "log_attributes.http.status_code:>=500",
         ["edge error event", "postgres error event"],
         ["edge info event", "edge debug event", "postgres info event"]},
        {"float >", "log_attributes.ratio:>1.0", ["edge error event"],
         ["edge info event", "edge debug event", "postgres error event", "postgres info event"]},
        {"float range", "log_attributes.ratio:0.1..0.5",
         ["edge debug event", "postgres error event", "postgres info event"],
         ["edge error event", "edge info event"]},
        {"boolean true", "log_attributes.is_error:true",
         ["edge error event", "postgres error event"],
         ["edge info event", "edge debug event", "postgres info event"]},
        {"boolean false", "log_attributes.is_error:false",
         ["edge info event", "edge debug event", "postgres info event"],
         ["edge error event", "postgres error event"]}
      ]

      for {label, lql, expected, refuted} <- cases do
        html = submit_sandbox_lql(conn, endpoint, lql)

        refute html =~ "Error occurred when running sandbox query",
               "[#{label}] expected `#{lql}` to succeed against live ClickHouse"

        assert html =~ "Ran sandbox query successfully"

        for msg <- expected do
          assert html =~ msg, "[#{label}] missing `#{msg}` for `#{lql}`"
        end

        for msg <- refuted do
          refute html =~ msg, "[#{label}] `#{msg}` leaked through `#{lql}`"
        end
      end
    end
  end

  describe "run query with dynamic reservation" do
    setup %{user: user} do
      [
        endpoint:
          insert(:endpoint, user: user, query: "select 1 as n", enable_dynamic_reservation: true)
      ]
    end

    test "shows reservation input when enabled", %{conn: conn, endpoint: endpoint} do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")
      assert has_element?(view, "input[name='run[reservation]'][phx-debounce='300']")
    end

    test "does not show reservation input when disabled", %{conn: conn, user: user} do
      endpoint =
        insert(:endpoint, user: user, query: "select 1 as n", enable_dynamic_reservation: false)

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")
      refute has_element?(view, "input[name='run[reservation]']")
    end

    test "shows reservation input on edit page", %{conn: conn, endpoint: endpoint} do
      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}/edit")
      assert has_element?(view, "input[name='run[reservation]']")
    end

    test "passes reservation to BigQuery and retains input value after submit", %{
      conn: conn,
      endpoint: endpoint
    } do
      pid = self()
      reservation = "projects/my-proj/locations/us/reservations/my-reservation"

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn _conn, _proj_id, opts ->
        send(pid, {:reservation, opts[:body].reservation})
        {:ok, TestUtils.gen_bq_response([%{"n" => "1"}])}
      end)

      {:ok, view, _html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")

      view
      |> element("form[phx-submit='run-query']")
      |> render_submit(%{run: %{query: endpoint.query, params: %{}, reservation: reservation}})

      assert_received {:reservation, ^reservation}

      assert view |> element("input[name='run[reservation]']") |> render() =~
               ~s(value="#{reservation}")
    end
  end

  describe "resolving team context" do
    setup %{user: user, team: team} do
      team_user = insert(:team_user, team: team)
      endpoint = insert(:endpoint, user: user)

      [user: user, team: team, team_user: team_user, endpoint: endpoint]
    end

    test "team user can list endpoints", %{
      conn: conn,
      user: user,
      team_user: team_user,
      endpoint: endpoint
    } do
      {:ok, _view, html} =
        conn
        |> login_user(user, team_user)
        |> live_with_redirect(~p"/endpoints", bypass_team_param: true)

      assert html =~ endpoint.name
    end

    test "team user can view endpoint", %{
      conn: conn,
      user: user,
      team_user: team_user,
      endpoint: endpoint
    } do
      {:ok, _view, html} =
        conn
        |> login_user(user, team_user)
        |> live_with_redirect(~p"/endpoints/#{endpoint.id}", bypass_team_param: true)

      assert html =~ endpoint.name
    end

    test "endpoint show assigns team context and preserves it in links", %{
      conn: conn,
      user: user,
      team_user: team_user,
      endpoint: endpoint
    } do
      {:ok, view, html} =
        conn
        |> login_user(user, team_user)
        |> live_with_redirect(~p"/endpoints/#{endpoint.id}", bypass_team_param: true)

      assert html =~ endpoint.name
      assert view |> has_element?(~s|a[href="/access-tokens?t=#{team_user.team.id}"]|)
    end

    test "endpoints links preserve team param", %{
      conn: conn,
      user: user,
      team_user: team_user,
      endpoint: endpoint
    } do
      backend = insert(:postgres_backend, user: user)
      insert(:endpoint, user: user, backend: backend)

      {:ok, view, _html} =
        conn
        |> login_user(user, team_user)
        |> live_with_redirect(~p"/endpoints", bypass_team_param: true)

      html = render(view)

      for path <- ["endpoints/new", "endpoints/#{endpoint.id}", "backends/#{backend.id}"] do
        assert html =~ ~r/#{path}[^"<]*t=#{team_user.team_id}/
      end
    end

    test "endpoint show links preserve team param", %{
      conn: conn,
      user: user,
      team_user: team_user,
      endpoint: endpoint
    } do
      {:ok, _view, html} =
        conn
        |> login_user(user, team_user)
        |> live_with_redirect(~p"/endpoints/#{endpoint}", bypass_team_param: true)

      for path <- ["endpoints/#{endpoint.id}/edit", "access-tokens"] do
        assert html =~ ~r/#{path}[^"<]*t=#{team_user.team_id}/
      end
    end

    test "updates team param to endpoint team", %{
      conn: conn,
      user: user
    } do
      home_team = insert(:team)
      insert(:team_user, team: home_team, email: user.email)
      other_team = insert(:team)
      insert(:team_user, team: other_team, email: user.email)
      endpoint = insert(:endpoint, user: other_team.user)

      assert {:error, {:live_redirect, %{to: path}}} =
               Phoenix.LiveViewTest.live(conn, ~p"/endpoints/#{endpoint.id}?t=#{home_team.id}")

      assert path == ~p"/endpoints/#{endpoint.id}?t=#{other_team.id}"
    end
  end

  defp assert_query_displayed(view, query) do
    {:ok, formatted_query} = Logflare.Sql.format(query)
    normalized_query = formatted_query |> String.replace(~r/\s+/, " ") |> String.trim()

    assert has_element?(view, "code", normalized_query)
  end

  @spec submit_sandbox_lql(Plug.Conn.t(), struct(), String.t()) :: String.t()
  defp submit_sandbox_lql(conn, endpoint, lql) do
    {:ok, view, initial_html} = live_with_redirect(conn, "/endpoints/#{endpoint.id}")
    assert initial_html =~ "ClickHouse SQL"

    view
    |> element("form[phx-submit='run-query']")
    |> render_submit(%{
      run: %{
        query_mode: "lql",
        sandbox_query: "#{lql} s:event_message s:log_attributes",
        params: %{},
        show_transformed: "true"
      }
    })

    render(view)
  end

  describe "managed by IaC" do
    @notice "Managed by logflare-iac. Change it in code, not here."

    setup %{user: user} do
      {:ok, endpoint: insert(:endpoint, user: user, managed_by: "logflare-iac")}
    end

    test "index shows who manages the endpoint", %{conn: conn} do
      {:ok, _view, html} = live_with_redirect(conn, ~p"/endpoints")

      assert html =~ "managed by logflare-iac"
    end

    test "show page has the notice, no edit link, and keeps the test form", %{
      conn: conn,
      endpoint: endpoint
    } do
      {:ok, view, html} = live_with_redirect(conn, ~p"/endpoints/#{endpoint.id}")

      assert html =~ @notice
      refute has_element?(view, "a", "edit")
      assert has_element?(view, "form[phx-submit='run-query']")
    end

    test "edit page has the notice and no form or delete button", %{
      conn: conn,
      endpoint: endpoint
    } do
      {:ok, view, html} = live_with_redirect(conn, ~p"/endpoints/#{endpoint.id}/edit")

      assert html =~ @notice
      refute has_element?(view, "form#endpoint")
      refute has_element?(view, "button", "Delete")
    end

    test "mutating events are refused and change nothing", %{conn: conn, endpoint: endpoint} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/endpoints/#{endpoint.id}/edit")

      assert render_hook(view, "save-endpoint", %{"endpoint" => %{"name" => "changed"}}) =~
               @notice

      assert render_hook(view, "delete-endpoint", %{"endpoint_id" => to_string(endpoint.id)}) =~
               @notice

      reloaded = Endpoints.get_endpoint_query(endpoint.id)
      assert reloaded.name == endpoint.name
      assert reloaded.managed_by == "logflare-iac"
    end

    test "a page loaded before the lock cannot save", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/endpoints/#{endpoint.id}/edit")

      {:ok, _endpoint} =
        Endpoints.update_query(user, endpoint, %{"managed_by" => "logflare-iac"}, user)

      assert view
             |> element("form#endpoint")
             |> render_submit(%{endpoint: %{name: "changed"}}) =~ @notice

      assert Endpoints.get_endpoint_query(endpoint.id).name == endpoint.name
    end

    test "unlock clears the fields, then the endpoint can be edited", %{conn: conn, user: user} do
      endpoint =
        insert(:endpoint,
          user: user,
          managed_by: "logflare-iac",
          managed_by_url: "https://github.com/acme/infra"
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/endpoints/#{endpoint.id}/edit")

      assert has_element?(view, "#managed-notice a[href='https://github.com/acme/infra']")

      [confirm] =
        view
        |> element("#managed-unlock")
        |> render()
        |> Floki.parse_fragment!()
        |> Floki.attribute("data-confirm")

      assert confirm =~
               "If logflare-iac still manages it, its next apply locks the resource again"

      view |> element("#managed-unlock") |> render_click()

      assert %{managed_by: nil, managed_by_url: nil} = Endpoints.get_endpoint_query(endpoint.id)
      refute has_element?(view, "#managed-notice")

      view
      |> element("form#endpoint")
      |> render_submit(%{endpoint: %{name: "renamed"}})

      assert Endpoints.get_endpoint_query(endpoint.id).name == "renamed"
    end

    test "unlock reloads the endpoint, so a save keeps a query that IaC changed", %{
      conn: conn,
      user: user
    } do
      endpoint =
        insert(:endpoint,
          user: user,
          query: "select 'old' as v",
          managed_by: "logflare-iac"
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/endpoints/#{endpoint.id}/edit")

      Repo.update!(Ecto.Changeset.change(endpoint, query: "select 'from-iac' as v"))

      view |> element("#managed-unlock") |> render_click()

      view
      |> element("form#endpoint")
      |> render_submit(%{endpoint: %{name: "renamed"}})

      assert %{name: "renamed", query: "select 'from-iac' as v"} =
               Endpoints.get_endpoint_query(endpoint.id)
    end

    test "an IaC apply after the pre-check is refused inside the delete transaction", %{
      conn: conn,
      user: user
    } do
      endpoint = insert(:endpoint, user: user)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/endpoints/#{endpoint.id}")

      expect(Endpoints, :delete_query, fn query, origin, opts ->
        Repo.update!(Ecto.Changeset.change(endpoint, managed_by: "logflare-iac"))
        Mimic.call_original(Endpoints, :delete_query, [query, origin, opts])
      end)

      assert render_hook(view, "delete-endpoint", %{"endpoint_id" => to_string(endpoint.id)}) =~
               @notice

      assert Endpoints.get_endpoint_query(endpoint.id)
    end

    test "delete_query guard_managed checks the locked row; the API path stays unguarded", %{
      user: user,
      endpoint: endpoint
    } do
      assert {:error, {:managed, %{managed_by: "logflare-iac", managed_by_url: nil}}} =
               Endpoints.delete_query(endpoint, user, guard_managed: true)

      assert Endpoints.get_endpoint_query(endpoint.id)
      assert {:ok, _deleted} = Endpoints.delete_query(endpoint, user)
      refute Endpoints.get_endpoint_query(endpoint.id)
    end

    test "an unmanaged endpoint has no Unlock button", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/endpoints/#{endpoint.id}")

      refute has_element?(view, "#managed-notice")
      refute has_element?(view, "#managed-unlock")
    end

    test "an admin gets a settings-only link on a managed endpoint and can save limits", %{
      conn: conn
    } do
      admin = insert(:user, admin: true, endpoints_beta: true)
      backend = insert(:backend, user: admin, type: :clickhouse)

      endpoint =
        insert(:endpoint,
          user: admin,
          backend: backend,
          language: :ch_sql,
          managed_by: "logflare-iac"
        )

      {:ok, view, _html} =
        conn |> login_user(admin) |> live_with_redirect(~p"/endpoints/#{endpoint.id}")

      refute has_element?(view, "a", "edit")

      view |> element("a", "enforced settings") |> render_click()
      assert assert_patch(view) =~ "/endpoints/#{endpoint.id}/edit"

      refute has_element?(view, "form#endpoint")

      view
      |> element("#enforced-settings-form")
      |> render_submit(%{settings: %{max_rows_to_read: "100"}})

      saved = Endpoints.get_endpoint_query(endpoint.id)
      assert saved.enforced_clickhouse_settings["max_rows_to_read"] == 100
      assert saved.managed_by == "logflare-iac"
    end

    test "a non-admin gets no settings link on a managed endpoint", %{conn: conn, user: user} do
      backend = insert(:backend, user: user, type: :clickhouse)

      endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :ch_sql,
          managed_by: "logflare-iac"
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/endpoints/#{endpoint.id}")

      refute has_element?(view, "a", "enforced settings")
    end

    test "the UI form cannot set managed_by", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/endpoints/#{endpoint.id}/edit")

      view
      |> element("form#endpoint")
      |> render_submit(%{
        endpoint: %{
          name: "renamed",
          managed_by: "someone",
          managed_by_url: "https://example.com"
        }
      })

      reloaded = Endpoints.get_endpoint_query(endpoint.id)
      assert reloaded.name == "renamed"
      assert reloaded.managed_by == nil
      assert reloaded.managed_by_url == nil
    end
  end

  defp postgres_backend_config do
    repo = Application.fetch_env!(:logflare, Logflare.Repo)

    %{
      url:
        "postgresql://#{repo[:username]}:#{repo[:password]}@#{repo[:hostname]}/#{repo[:database]}",
      schema: nil
    }
  end
end
