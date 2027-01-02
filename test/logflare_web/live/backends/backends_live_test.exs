defmodule LogflareWeb.BackendsLiveTest do
  use LogflareWeb.ConnCase

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.Pipeline, as: ClickHousePipeline
  alias Logflare.Backends.DynamicPipeline
  alias Logflare.Cluster.Utils, as: ClusterUtils
  alias Logflare.Repo
  alias Logflare.Rules
  alias Logflare.Sources

  setup do
    insert(:plan)

    :ok
  end

  defp log_in_user_with_source(%{conn: conn}) do
    user = insert(:user)
    team = insert(:team, user: user)
    source = insert(:source, user_id: user.id)

    %{conn: login_user(conn, user), source: source, team: team, user: user}
  end

  describe "unauthorized" do
    test "returns 404 for backend that doesn't belong to user", %{conn: conn} do
      user = insert(:user)
      other_user = insert(:user)
      backend = insert(:backend, user: other_user)

      assert_raise LogflareWeb.ErrorsLive.InvalidResourceError, fn ->
        conn
        |> login_user(user)
        |> get(~p"/backends/#{backend.id}")
        |> response(404)
      end
    end

    test "attacker cannot delete another user's backend", %{conn: conn} do
      attacker = insert(:user, endpoints_beta: true)
      victim = insert(:user)
      backend = insert(:backend, user: victim)

      {:ok, view, _html} =
        conn
        |> login_user(attacker)
        |> live_with_redirect(~p"/backends")

      render_hook(view, "delete", %{"backend_id" => to_string(backend.id)})

      assert Backends.get_backend(backend.id)
    end

    test "attacker cannot toggle another user's backend", %{conn: conn} do
      attacker = insert(:user)
      victim = insert(:user)
      backend = insert(:backend, user: victim)

      {:ok, view, _html} =
        conn
        |> login_user(attacker)
        |> live_with_redirect(~p"/backends")

      render_hook(view, "toggle_backend", %{
        "backend_id" => to_string(backend.id),
        "enabled" => "false"
      })

      assert Backends.get_backend(backend.id).enabled
    end

    test "team member cannot toggle a backend accessible only to the selected team owner", %{
      conn: conn
    } do
      selected_team_owner = insert(:user)
      selected_team = insert(:team, user: selected_team_owner)
      acting_team_user = insert(:team_user, team: selected_team)

      other_team_owner = insert(:user)
      other_team = insert(:team, user: other_team_owner)
      insert(:team_user, team: other_team, email: selected_team_owner.email)
      backend = insert(:backend, user: other_team_owner)

      {:ok, view, _html} =
        conn
        |> login_user(selected_team_owner, acting_team_user)
        |> live(~p"/backends?t=#{selected_team.id}")

      render_hook(view, "toggle_backend", %{
        "backend_id" => to_string(backend.id),
        "enabled" => "false"
      })

      assert Backends.get_backend(backend.id).enabled
    end

    test "attacker cannot create a rule for another user's source from backends liveview",
         %{conn: conn} do
      attacker = insert(:user, endpoints_beta: true)
      victim = insert(:user)

      attacker_backend = insert(:backend, user: attacker)
      victim_source = insert(:source, user: victim)

      {:ok, view, _html} =
        conn
        |> login_user(attacker)
        |> live_with_redirect(~p"/backends/#{attacker_backend.id}")

      render_hook(view, "save_rule", %{
        "rule" => %{
          "source_id" => to_string(victim_source.id),
          "backend_id" => to_string(attacker_backend.id),
          "lql_string" => "level:error"
        }
      })

      assert Rules.list_by_source_id(victim_source.id) == []
    end

    test "attacker cannot attach another user's alert to their own backend", %{conn: conn} do
      attacker = insert(:user, endpoints_beta: true)
      victim = insert(:user)

      attacker_backend = insert(:backend, user: attacker, type: :incidentio)
      victim_alert = insert(:alert, user: victim)

      {:ok, view, _html} =
        conn
        |> login_user(attacker)
        |> live_with_redirect(~p"/backends/#{attacker_backend.id}")

      render_hook(view, "add_alert", %{
        "alert" => %{"alert_id" => to_string(victim_alert.id)}
      })

      backend =
        attacker_backend.id
        |> Backends.get_backend()
        |> Backends.preload_alerts()

      refute Enum.any?(backend.alert_queries, &(&1.id == victim_alert.id))
      assert backend.alert_queries == []
    end

    test "default ingest events act only on the viewed backend's account", %{conn: conn} do
      stub(ClusterUtils, :rpc_multicast, fn mod, fun, args ->
        apply(mod, fun, args)
        :ok
      end)

      clickhouse_config = %{url: "http://localhost", database: "test", port: 8123}
      attacker = insert(:user, endpoints_beta: true)
      victim = insert(:user)

      attacker_backend =
        insert(:backend,
          user: attacker,
          type: :clickhouse,
          config: clickhouse_config,
          default_ingest?: true
        )

      victim_backend =
        insert(:backend,
          user: victim,
          type: :clickhouse,
          config: clickhouse_config,
          default_ingest?: true
        )

      attacker_source = insert(:source, user: attacker, default_ingest_backend_enabled?: true)
      victim_source = insert(:source, user: victim, default_ingest_backend_enabled?: true)

      {:ok, view, _html} =
        conn
        |> login_user(attacker)
        |> live_with_redirect(~p"/backends/#{attacker_backend.id}")

      params = %{"backend_id" => to_string(victim_backend.id)}
      render_hook(view, "opt_out_all_sources", params)
      render_hook(view, "disable_default_ingest", params)

      assert Sources.get(attacker_source.id).default_ingest_backend_enabled? == false
      assert Backends.get_backend(attacker_backend.id).default_ingest? == false
      assert Sources.get(victim_source.id).default_ingest_backend_enabled? == true
      assert Backends.get_backend(victim_backend.id).default_ingest? == true
    end
  end

  describe "team member access" do
    setup %{conn: conn} do
      owner = insert(:user, endpoints_beta: true)
      team = insert(:team, user: owner)
      member = insert(:team_user, team: team)
      team_backend = insert(:backend, user: owner, type: :incidentio)
      team_source = insert(:source, user: owner)

      invited_team = insert(:team)
      insert(:team_user, team: invited_team, email: owner.email)
      invited_owner = invited_team.user

      member_conn = login_user(conn, owner, member)
      {:ok, view, _html} = live(member_conn, ~p"/backends/#{team_backend.id}?t=#{team.id}")

      [
        member_conn: member_conn,
        team: team,
        view: view,
        owner: owner,
        member: member,
        invited_team: invited_team,
        team_backend: team_backend,
        team_source: team_source,
        invited_source: insert(:source, user: invited_owner),
        invited_backend: insert(:backend, user: invited_owner, type: :incidentio),
        invited_alert: insert(:alert, user: invited_owner)
      ]
    end

    test "can route a team source to a team backend", %{
      view: view,
      team_backend: team_backend,
      team_source: team_source
    } do
      save_rule(view, team_source, team_backend)

      assert [%{backend_id: backend_id}] = Rules.list_by_source_id(team_source.id)
      assert backend_id == team_backend.id
    end

    test "cannot route a source only the team owner can access", %{
      view: view,
      team_backend: team_backend,
      invited_source: invited_source
    } do
      assert save_rule(view, invited_source, team_backend) =~
               "You do not have access to that source."

      assert Rules.list_by_source_id(invited_source.id) == []
    end

    test "cannot route to a backend only the team owner can access", %{
      view: view,
      team_source: team_source,
      invited_backend: invited_backend
    } do
      assert save_rule(view, team_source, invited_backend) =~
               "You do not have access to that backend."

      assert Rules.list_by_source_id(team_source.id) == []
    end

    test "can delete a team backend", %{view: view, owner: owner} do
      second_backend = insert(:backend, user: owner)

      render_hook(view, "delete", %{"backend_id" => to_string(second_backend.id)})

      refute Backends.get_backend(second_backend.id)
    end

    test "cannot delete a backend only the team owner can access", %{
      view: view,
      invited_backend: invited_backend
    } do
      assert render_hook(view, "delete", %{"backend_id" => to_string(invited_backend.id)}) =~
               "You do not have access to that backend."

      assert Backends.get_backend(invited_backend.id)
    end

    test "can attach a team alert", %{view: view, owner: owner, team_backend: team_backend} do
      team_alert = insert(:alert, user: owner)

      render_hook(view, "add_alert", %{"alert" => %{"alert_id" => to_string(team_alert.id)}})

      assert backend_alert_ids(team_backend) == [team_alert.id]
    end

    test "cannot attach an alert only the team owner can access", %{
      view: view,
      team_backend: team_backend,
      invited_alert: invited_alert
    } do
      assert render_hook(view, "add_alert", %{
               "alert" => %{"alert_id" => to_string(invited_alert.id)}
             }) =~ "You do not have access to that alert."

      assert backend_alert_ids(team_backend) == []
    end

    test "submitting the alert form without choosing an alert asks for one", %{
      view: view,
      team_backend: team_backend
    } do
      assert render_hook(view, "add_alert", %{"alert" => %{"alert_id" => ""}}) =~
               "Choose an alert."

      assert backend_alert_ids(team_backend) == []
    end

    test "submitting the rule form without choosing a source asks for one", %{
      view: view,
      team_backend: team_backend
    } do
      assert render_hook(view, "save_rule", %{
               "rule" => %{
                 "source_id" => "",
                 "backend_id" => to_string(team_backend.id),
                 "lql_string" => "test"
               }
             }) =~ "Choose a source."
    end

    test "can remove any alert attached to the team backend", %{
      member_conn: member_conn,
      team: team,
      team_backend: team_backend,
      invited_alert: invited_alert
    } do
      :ok = Backends.add_alert_query(team_backend, invited_alert)
      {:ok, view, _html} = live(member_conn, ~p"/backends/#{team_backend.id}?t=#{team.id}")

      render_hook(view, "remove_alert", %{"alert_id" => to_string(invited_alert.id)})

      assert backend_alert_ids(team_backend) == []
    end

    test "cannot remove an alert that is not attached to the team backend", %{
      view: view,
      invited_backend: invited_backend,
      invited_alert: invited_alert
    } do
      :ok = Backends.add_alert_query(invited_backend, invited_alert)

      assert render_hook(view, "remove_alert", %{"alert_id" => to_string(invited_alert.id)}) =~
               "Alert not found on this backend"

      assert backend_alert_ids(invited_backend) == [invited_alert.id]
    end

    test "can route a source from another team the member belongs to", %{
      view: view,
      member: member,
      team_backend: team_backend
    } do
      member_team_source = insert(:source, user: member_team(member).user)

      save_rule(view, member_team_source, team_backend)

      assert [%{backend_id: backend_id}] = Rules.list_by_source_id(member_team_source.id)
      assert backend_id == team_backend.id
    end

    test "can attach an alert from another team the member belongs to", %{
      view: view,
      member: member,
      team_backend: team_backend
    } do
      member_team_alert = insert(:alert, user: member_team(member).user)

      render_hook(view, "add_alert", %{
        "alert" => %{"alert_id" => to_string(member_team_alert.id)}
      })

      assert backend_alert_ids(team_backend) == [member_team_alert.id]
    end

    test "can delete a backend from another team the member belongs to", %{
      view: view,
      member: member
    } do
      member_team_backend = insert(:backend, user: member_team(member).user)

      render_hook(view, "delete", %{"backend_id" => to_string(member_team_backend.id)})

      refute Backends.get_backend(member_team_backend.id)
    end

    test "an owner on their home team can route a source from a team they were invited to", %{
      conn: conn,
      owner: owner,
      team_backend: team_backend,
      invited_source: invited_source
    } do
      {:ok, view, _html} =
        conn
        |> login_user(owner)
        |> live_with_redirect(~p"/backends/#{team_backend.id}")

      save_rule(view, invited_source, team_backend)

      assert [%{backend_id: backend_id}] = Rules.list_by_source_id(invited_source.id)
      assert backend_id == team_backend.id
    end

    test "an owner viewing a team they were invited to can route its resources", %{
      conn: conn,
      owner: owner,
      invited_team: invited_team,
      invited_source: invited_source,
      invited_backend: invited_backend
    } do
      {:ok, view, _html} =
        conn
        |> login_user(owner)
        |> live(~p"/backends/#{invited_backend.id}?t=#{invited_team.id}")

      save_rule(view, invited_source, invited_backend)

      assert [%{backend_id: backend_id}] = Rules.list_by_source_id(invited_source.id)
      assert backend_id == invited_backend.id
    end

    defp save_rule(view, source, backend) do
      render_hook(view, "save_rule", %{
        "rule" => %{
          "source_id" => to_string(source.id),
          "backend_id" => to_string(backend.id),
          "lql_string" => "test"
        }
      })
    end

    defp member_team(member) do
      member_team = insert(:team)
      insert(:team_user, team: member_team, email: member.email)
      member_team
    end
  end

  describe "index" do
    setup :log_in_user_with_source

    test "render backends successfully", %{conn: conn, source: source, user: user} do
      backend = insert(:backend, sources: [source], user: user)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends")

      html = render(view)
      assert html =~ "rules: 0"
      assert html =~ backend.name
      assert html =~ Atom.to_string(backend.type)
    end

    test "toggles a destination", %{conn: conn, source: source, user: user} do
      backend = insert(:backend, sources: [source], user: user)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends")

      assert view |> element("#backend-status-#{backend.id}") |> render() =~ "Enabled"

      view
      |> element("#toggle-backend-#{backend.id}")
      |> render_click()

      refute Backends.get_backend(backend.id).enabled
      assert view |> element("#backend-status-#{backend.id}") |> render() =~ "Disabled"

      view
      |> element("#toggle-backend-#{backend.id}")
      |> render_click()

      assert Backends.get_backend(backend.id).enabled
    end

    test "applies the state shown by a stale toggle", %{conn: conn, source: source, user: user} do
      backend = insert(:backend, sources: [source], user: user)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends")

      assert view |> element("#toggle-backend-#{backend.id}") |> render() =~ "Disable"
      assert {:ok, _backend} = Backends.update_backend(backend, %{enabled: false})

      view
      |> element("#toggle-backend-#{backend.id}")
      |> render_click()

      refute Backends.get_backend(backend.id).enabled
    end

    test "render backends with metadata", %{conn: conn, source: source, user: user} do
      insert(:backend, sources: [source], user: user, metadata: %{some: "custom-metadata"})
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends")

      html = render(view)
      assert html =~ "some: custom-metadata"
    end

    test "able to view number of source rules attached", %{
      conn: conn,
      user: user,
      source: source
    } do
      rule = insert(:rule, source: source)
      backend = insert(:backend, rules: [rule], user: user)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends")

      assert render(view) =~ "rules: 1"

      html =
        view
        |> element("a", backend.name)
        |> render_click()

      assert html =~ rule.lql_string
      assert html =~ rule.source.name
    end

    test "bug: string user_id on session for team users", %{conn: conn, user: user} do
      conn = put_session(conn, :user_id, inspect(user.id))
      assert {:ok, _view, _html} = live_with_redirect(conn, ~p"/backends")
    end
  end

  describe "show" do
    setup :log_in_user_with_source

    test "render backend details", %{conn: conn, source: source, user: user} do
      backend = insert(:backend, sources: [source], user: user)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")

      html = render(view)
      assert html =~ backend.name
      assert html =~ "#{backend.type}"
      assert html =~ "Enabled"
    end

    test "toggles a destination", %{conn: conn, source: source, user: user} do
      backend = insert(:backend, sources: [source], user: user)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")

      assert view |> element("#backend-status") |> render() =~ "Enabled"

      view
      |> element("#toggle-backend")
      |> render_click()

      refute Backends.get_backend(backend.id).enabled
      assert view |> element("#backend-status") |> render() =~ "Disabled"
    end

    test "redacts certain config attributes from display", %{
      conn: conn,
      user: user,
      source: source
    } do
      backend =
        insert(:backend,
          type: :datadog,
          sources: [source],
          user: user,
          config: %{api_key: "some-secret-key", region: "US1"}
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")
      html = render(view)
      assert html =~ "&quot;api_key&quot;: &quot;**********&quot;"
      assert html =~ "&quot;region&quot;: &quot;US1&quot;"
      refute html =~ "some-secret-key"
    end

    test "render backend with metadata", %{conn: conn, source: source, user: user} do
      backend =
        insert(:backend, sources: [source], user: user, metadata: %{some: "custom-metadata"})

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")

      html = render(view)
      assert html =~ "some: custom-metadata"
    end

    test "displays clickhouse read cluster config without redaction", %{
      conn: conn,
      source: source,
      user: user
    } do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :clickhouse,
          config: %{
            url: "http://localhost:8123",
            database: "test_db",
            port: 8123,
            read_only_urls: %{"api" => "http://api-read.local:8123"},
            default_read_cluster: "api"
          }
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")
      html = render(view)

      assert html =~ "api-read.local"
      assert html =~ "default_read_cluster"
      refute html =~ "&quot;read_only_urls&quot;: &quot;**********&quot;"
    end

    test "masks the clickhouse query credentials", %{
      conn: conn,
      source: source,
      user: user
    } do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :clickhouse,
          config: %{
            url: "http://localhost:8123",
            database: "test_db",
            port: 8123,
            username: "ingest_user",
            password: "ingest_pa55",
            query_user: "ch_reader",
            query_password: "reader_pa55"
          }
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")
      html = render(view)

      assert html =~ "query_password"
      refute html =~ "reader_pa55"
      refute html =~ "ch_reader"
    end

    test "add/delete a rule", %{
      conn: conn,
      user: user,
      source: source
    } do
      backend = insert(:backend, rules: [], user: user)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")

      assert view
             |> element("button", "Add a drain rule")
             |> render_click() =~ "Source"

      html =
        view
        |> element("form#rule")
        |> render_submit(%{
          rule: %{
            lql_string: "my:value",
            source_id: source.id,
            backend_id: backend.id
          }
        })

      assert html =~ "Successfully created rule for #{backend.name}"
      assert html =~ "my:value"
      assert html =~ source.name

      html =
        view
        |> element("ul li button", "Delete rule")
        |> render_click()

      refute html =~ "my:value"
      refute html =~ source.name
    end

    test "add/delete an alert", %{conn: conn, user: user} do
      alert_query = insert(:alert, user: user)
      backend = insert(:backend, user: user, type: :incidentio)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")

      view
      |> element("button", "Add an alert")
      |> render_click()

      assert view
             |> element("form#alert")
             |> render_submit(%{
               alert: %{
                 alert_id: alert_query.id
               }
             }) =~
               "Alert successfully added"

      assert view
             |> element("button", "Remove alert")
             |> render_click() =~ "Alert successfully removed from backend"

      refute render(view) =~ alert_query.name
    end
  end

  describe "new" do
    setup %{conn: conn} do
      user = insert(:user)
      team = insert(:team, user: user)

      %{conn: login_user(conn, user), team: team, user: user}
    end

    test "can create a new backend", %{conn: conn} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends")

      assert view
             |> element("a", "New backend")
             |> render_click() =~ ~r/\/new/

      assert view
             |> element("select#type")
             |> render_change(%{backend: %{type: "webhook"}}) =~ "Websocket URL"

      assert view
             |> form("form", %{
               backend: %{
                 name: "my webhook",
                 type: "webhook",
                 config: %{
                   url: "https://example.com"
                 }
               }
             })
             |> render_submit() =~ "example"

      refute render(view) =~ "URL"

      assert render(view) =~ "my webhook"
      assert render(view) =~ "Successfully created backend"
    end

    test "bug: can create a new incidentio backend with metadata", %{conn: conn} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends")

      assert view
             |> element("a", "New backend")
             |> render_click() =~ ~r/\/new/

      assert view
             |> element("select#type")
             |> render_change(%{backend: %{type: "incidentio"}}) =~
               "Alert Source Configuration ID"

      assert view
             |> form("form", %{
               backend: %{
                 name: "my incidentio",
                 type: "incidentio",
                 config: %{
                   api_token: "http://localhost:1234",
                   alert_source_config_id: "123",
                   metadata: "team=example"
                 }
               }
             })
             |> render_submit()

      assert render(view) =~ "Successfully created backend"
    end

    test "on backend type switch, will change the inputs", %{conn: conn} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      refute render(view) =~ "Postgres URL"

      assert view
             |> element("select#type")
             |> render_change(%{backend: %{type: "postgres"}}) =~ "Postgres URL"

      refute has_element?(view, "#datadog-region option", "US1-FED")

      view
      |> element("select#type")
      |> render_change(%{backend: %{type: "datadog"}})

      for region <- ["US1", "US3", "US5", "EU", "AP1", "AP2", "UK1", "US1-FED", "US2-FED"] do
        assert has_element?(view, "#datadog-region option", region)
      end
    end

    test "change type will change inputs", %{conn: conn} do
      assert {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      assert view
             |> element("select#type")
             |> render_change(%{backend: %{type: :postgres}}) =~ "Username"

      refute render(view) =~ "Project ID"

      assert view
             |> element("select#type")
             |> render_change(%{backend: %{type: :bigquery}}) =~ "Project ID"

      refute render(view) =~ "Username"
    end

    test "elastic transport switch will change the inputs", %{conn: conn} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      html =
        view
        |> element("select#type")
        |> render_change(%{backend: %{type: "elastic"}})

      assert html =~ "Filebeat URL"
      refute html =~ "Logstash URL"

      html =
        view
        |> element("select#elastic-transport")
        |> render_change(%{backend: %{config: %{transport: "logstash"}}})

      assert html =~ "Logstash URL"
      refute html =~ "Filebeat URL"
      refute html =~ "Elasticsearch OTLP Endpoint"

      html =
        view
        |> element("select#elastic-transport")
        |> render_change(%{backend: %{config: %{transport: "otlp"}}})

      assert html =~ "Elasticsearch OTLP Endpoint"
      refute html =~ "Logstash URL"
    end

    test "can create an elastic backend with the logstash transport", %{conn: conn} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      view
      |> element("select#type")
      |> render_change(%{backend: %{type: "elastic"}})

      view
      |> element("select#elastic-transport")
      |> render_change(%{backend: %{config: %{transport: "logstash"}}})

      view
      |> form("form", %{
        backend: %{
          name: "my logstash",
          type: "elastic",
          config: %{
            transport: "logstash",
            url: "http://localhost:8080"
          }
        }
      })
      |> render_submit()

      assert render(view) =~ "Successfully created backend"

      assert {:ok, backend} = Logflare.Backends.fetch_backend_by(name: "my logstash")
      assert backend.type == :elastic
      assert backend.config.transport == "logstash"
      assert backend.config.url == "http://localhost:8080"
    end

    test "cancel will nav back to index", %{conn: conn} do
      assert {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      view
      |> element("a", "Cancel")
      |> render_click()

      assert_redirect(view, ~p"/backends")
    end

    test "can create clickhouse backend", %{conn: conn} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      view
      |> element("select#type")
      |> render_change(%{backend: %{type: "clickhouse"}})

      html =
        view
        |> form("form", %{
          backend: %{
            name: "my clickhouse",
            type: "clickhouse",
            config: %{
              url: "http://localhost",
              database: "test_db",
              port: 8123,
              username: "user",
              password: "pass"
            }
          }
        })
        |> render_submit()

      assert html =~ "Successfully created backend"
      assert html =~ "my clickhouse"
    end

    test "can create otlp backend with flatten_to_attributes enabled", %{conn: conn, user: user} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      view
      |> element("select#type")
      |> render_change(%{backend: %{type: "otlp"}})

      html =
        view
        |> form("form", %{
          backend: %{
            name: "my otlp",
            type: "otlp",
            config: %{
              endpoint: "https://otlp.example.com/v1/logs",
              flatten_to_attributes: "true"
            }
          }
        })
        |> render_submit()

      assert html =~ "Successfully created backend"
      assert html =~ "my otlp"

      [backend] = Backends.list_backends_by_user_access(user, type: :otlp)
      assert backend.config.endpoint == "https://otlp.example.com/v1/logs"
      assert backend.config.flatten_to_attributes == true
    end

    test "can create signoz backend", %{conn: conn, user: user} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      assert view
             |> element("select#type")
             |> render_change(%{backend: %{type: "signoz"}}) =~ "Ingestion URL"

      html =
        view
        |> form("form", %{
          backend: %{
            name: "my signoz",
            type: "signoz",
            config: %{
              endpoint: "https://ingest.us.signoz.cloud:443",
              ingestion_key: "some-key"
            }
          }
        })
        |> render_submit()

      assert html =~ "Successfully created backend"
      assert html =~ "my signoz"

      [backend] = Backends.list_backends_by_user_access(user, type: :signoz)
      assert backend.config.endpoint == "https://ingest.us.signoz.cloud:443"
      assert backend.config.ingestion_key == "some-key"
    end

    test "can create a clickhouse backend with a read cluster URL", %{conn: conn, user: user} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      view
      |> element("select#type")
      |> render_change(%{backend: %{type: "clickhouse"}})

      html =
        view
        |> form("form", %{
          backend: %{
            name: "ch read clusters",
            type: "clickhouse",
            config: %{
              url: "http://localhost",
              database: "test_db",
              port: 8123,
              username: "user",
              password: "pass",
              read_cluster_label_0: "reporting",
              read_cluster_url_0: "http://reporting-read.local:8123",
              default_read_cluster: "reporting"
            }
          }
        })
        |> render_submit()

      assert html =~ "Successfully created backend"

      backend =
        user.id
        |> Backends.list_backends_by_user_id()
        |> Enum.find(&(&1.name == "ch read clusters"))

      assert backend.config.read_only_urls == %{"reporting" => "http://reporting-read.local:8123"}
      assert backend.config.default_read_cluster == "reporting"
    end

    test "can add and remove read cluster rows", %{conn: conn} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      view
      |> element("select#type")
      |> render_change(%{backend: %{type: "clickhouse"}})

      refute view
             |> element("input[name='backend[config][read_cluster_label_1]']")
             |> has_element?()

      view |> element("button", "Add read cluster") |> render_click()

      assert view
             |> element("input[name='backend[config][read_cluster_label_1]']")
             |> has_element?()

      view
      |> element("#read-cluster-row-1 button[phx-click='remove_row']")
      |> render_click()

      refute view
             |> element("input[name='backend[config][read_cluster_label_1]']")
             |> has_element?()
    end

    test "rejects duplicate read cluster labels on save", %{conn: conn} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      view
      |> element("select#type")
      |> render_change(%{backend: %{type: "clickhouse"}})

      view |> element("button", "Add read cluster") |> render_click()

      html =
        view
        |> form("form", %{
          backend: %{
            name: "dupe labels",
            type: "clickhouse",
            config: %{
              url: "http://localhost",
              database: "test_db",
              port: 8123,
              username: "user",
              password: "pass",
              read_cluster_label_0: "same",
              read_cluster_url_0: "http://a.local:8123",
              read_cluster_label_1: "same",
              read_cluster_url_1: "http://b.local:8123"
            }
          }
        })
        |> render_submit()

      assert html =~ "Duplicate read cluster labels"
    end

    test "rejects a default read cluster that is not a defined label", %{conn: conn} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      view
      |> element("select#type")
      |> render_change(%{backend: %{type: "clickhouse"}})

      html =
        view
        |> form("form", %{
          backend: %{
            name: "bad default",
            type: "clickhouse",
            config: %{
              url: "http://localhost",
              database: "test_db",
              port: 8123,
              username: "user",
              password: "pass",
              read_cluster_label_0: "reporting",
              read_cluster_url_0: "http://reporting-read.local:8123",
              default_read_cluster: "missing"
            }
          }
        })
        |> render_submit()

      assert html =~ "must match one of the defined read cluster labels"
    end

    test "can create a clickhouse backend with a dedicated query user", %{conn: conn, user: user} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      view
      |> element("select#type")
      |> render_change(%{backend: %{type: "clickhouse"}})

      html =
        view
        |> form("form", %{
          backend: %{
            name: "ch query user",
            type: "clickhouse",
            config: %{
              url: "http://localhost",
              database: "test_db",
              port: 8123,
              username: "ingest_user",
              password: "ingest_pa55",
              query_user: "ch_reader",
              query_password: "reader_pa55"
            }
          }
        })
        |> render_submit()

      assert html =~ "Successfully created backend"

      backend =
        user.id
        |> Backends.list_backends_by_user_id()
        |> Enum.find(&(&1.name == "ch query user"))

      assert backend.config.query_user == "ch_reader"
      assert backend.config.query_password == "reader_pa55"
    end

    test "rejects a clickhouse query user without a query password", %{conn: conn} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      view
      |> element("select#type")
      |> render_change(%{backend: %{type: "clickhouse"}})

      html =
        view
        |> form("form", %{
          backend: %{
            name: "ch partial query user",
            type: "clickhouse",
            config: %{
              url: "http://localhost",
              database: "test_db",
              port: 8123,
              username: "ingest_user",
              password: "ingest_pa55",
              query_user: "ch_reader"
            }
          }
        })
        |> render_submit()

      assert html =~ "Both query user and query password must be provided"
    end

    test "can create a clickhouse backend with custom batch limits", %{conn: conn, user: user} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      view
      |> element("select#type")
      |> render_change(%{backend: %{type: "clickhouse"}})

      html =
        view
        |> form("form", %{
          backend: %{
            name: "ch batch limits",
            type: "clickhouse",
            config: %{
              url: "http://localhost",
              database: "test_db",
              port: 8123,
              username: "ingest_user",
              password: "ingest_pa55",
              batch_size: 2_000,
              batch_timeout: 1_500
            }
          }
        })
        |> render_submit()

      assert html =~ "Successfully created backend"

      backend =
        user.id
        |> Backends.list_backends_by_user_id()
        |> Enum.find(&(&1.name == "ch batch limits"))

      assert backend.config.batch_size == 2_000
      assert backend.config.batch_timeout == 1_500

      assert %{batch_size: 2_000, batch_timeout: 1_500} =
               TestUtils.clickhouse_batcher_state(backend)

      Backends.ConsolidatedSup.stop_pipeline(backend)
    end

    test "can create a clickhouse backend with async-only inserts", %{conn: conn, user: user} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      view
      |> element("select#type")
      |> render_change(%{backend: %{type: "clickhouse"}})

      html =
        view
        |> form("form", %{
          backend: %{
            name: "ch async only",
            type: "clickhouse",
            config: %{
              url: "http://localhost",
              database: "test_db",
              port: 8123,
              username: "ingest_user",
              password: "ingest_pa55",
              use_async_inserts_only: true
            }
          }
        })
        |> render_submit()

      assert html =~ "Successfully created backend"

      backend =
        user.id
        |> Backends.list_backends_by_user_id()
        |> Enum.find(&(&1.name == "ch async only"))

      assert backend.config.use_async_inserts_only == true

      Backends.ConsolidatedSup.stop_pipeline(backend)
    end
  end

  describe "edit" do
    setup :log_in_user_with_source

    test "can edit backend", %{conn: conn, source: source, user: user} do
      backend = insert(:backend, sources: [source], user: user, type: :webhook)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      assert view |> element("label", "Name") |> has_element?()

      html =
        view
        |> form("form", %{
          backend: %{
            description: "some description",
            name: "some other name",
            config: %{
              url: "https://example.org"
            }
          }
        })
        |> render_submit()

      assert html =~ "example.org"
      assert html =~ "some other name"
      assert html =~ "some description"
    end

    test "can rename a Postgres backend without changing its URL", %{
      conn: conn,
      user: user
    } do
      url = "postgresql://localhost:5432/db"
      backend = insert(:backend, user: user, type: :postgres, config: %{url: url})
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      html =
        view
        |> form("form", %{backend: %{name: "Renamed Postgres", config: %{url: url}}})
        |> render_submit()

      assert html =~ "Successfully updated backend"

      updated = Backends.get_backend_by_user_access(user, backend.id)
      assert updated.name == "Renamed Postgres"
      assert updated.config.url == url
    end

    test "webhook edit renders stored headers and preserves them on submit", %{
      conn: conn,
      source: source,
      user: user
    } do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :webhook,
          config: %{
            url: "https://example.com",
            headers: %{"authorization" => "Bearer secret-token"}
          }
        )

      {:ok, view, html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      refute html =~ "secret-token"

      assert view
             |> element("input[name='backend[config][header1_key]']")
             |> render() =~ "authorization"

      assert view
             |> element("input[name='backend[config][header1_value]']")
             |> render() =~ "REDACTED"

      view
      |> form("form", %{
        backend: %{
          config: %{gzip: "false"}
        }
      })
      |> render_submit()

      updated = Backends.get_backend_by_user_access(user, backend.id)
      assert updated.config.gzip == false
      assert updated.config.headers == %{"authorization" => "Bearer secret-token"}
    end

    test "webhook edit renders a row per stored header and keeps them all", %{
      conn: conn,
      source: source,
      user: user
    } do
      headers = %{
        "authorization" => "Bearer secret-token",
        "x-one" => "1",
        "x-two" => "2",
        "x-three" => "3"
      }

      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :webhook,
          config: %{url: "https://example.com", headers: headers}
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      assert view
             |> element("input[name='backend[config][header4_key]']")
             |> render() =~ "x-two"

      view
      |> form("form", %{backend: %{config: %{gzip: "false"}}})
      |> render_submit()

      updated = Backends.get_backend_by_user_access(user, backend.id)
      assert updated.config.gzip == false
      assert updated.config.headers == headers
    end

    test "webhook edit can add a header beyond the stored ones", %{
      conn: conn,
      source: source,
      user: user
    } do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :webhook,
          config: %{
            url: "https://example.com",
            headers: %{"x-one" => "1", "x-two" => "2"}
          }
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      view
      |> form("form", %{
        backend: %{config: %{header3_key: "x-three", header3_value: "3"}}
      })
      |> render_submit()

      updated = Backends.get_backend_by_user_access(user, backend.id)
      assert updated.config.headers == %{"x-one" => "1", "x-two" => "2", "x-three" => "3"}
    end

    test "webhook edit removes a header when its key is cleared", %{
      conn: conn,
      source: source,
      user: user
    } do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :webhook,
          config: %{
            url: "https://example.com",
            headers: %{"x-one" => "1", "x-two" => "2"}
          }
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      view
      |> form("form", %{backend: %{config: %{header1_key: "", header1_value: ""}}})
      |> render_submit()

      updated = Backends.get_backend_by_user_access(user, backend.id)
      assert updated.config.headers == %{"x-two" => "2"}
    end

    test "webhook create defaults gzip to true", %{conn: conn, user: user} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      view |> element("select#type") |> render_change(%{backend: %{type: "webhook"}})

      view
      |> form("form", %{
        backend: %{
          name: "gzip default backend",
          type: "webhook",
          config: %{url: "https://example.com"}
        }
      })
      |> render_submit()

      backend =
        Backends.list_backends_by_user_id(user.id)
        |> Enum.find(&(&1.name == "gzip default backend"))

      assert backend.config.gzip == true
    end

    test "webhook create can disable gzip", %{conn: conn, user: user} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/new")

      view |> element("select#type") |> render_change(%{backend: %{type: "webhook"}})

      view
      |> form("form", %{
        backend: %{
          name: "gzip off backend",
          type: "webhook",
          config: %{url: "https://example.com", gzip: "false"}
        }
      })
      |> render_submit()

      backend =
        Backends.list_backends_by_user_id(user.id)
        |> Enum.find(&(&1.name == "gzip off backend"))

      assert backend.config.gzip == false
    end

    test "webhook edit keeps gzip disabled", %{conn: conn, source: source, user: user} do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :webhook,
          config: %{url: "https://example.com", gzip: false}
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      view
      |> form("form", %{backend: %{config: %{url: "https://example.org"}}})
      |> render_submit()

      updated = Backends.get_backend_by_user_access(user, backend.id)
      assert updated.config.gzip == false
    end

    test "webhook edit carries a stored header value to a renamed key", %{
      conn: conn,
      source: source,
      user: user
    } do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :webhook,
          config: %{
            url: "https://example.com",
            headers: %{"authorization" => "Bearer secret-token"}
          }
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      view
      |> form("form", %{backend: %{config: %{header1_key: "x-api-key"}}})
      |> render_submit()

      updated = Backends.get_backend_by_user_access(user, backend.id)
      assert updated.config.headers == %{"x-api-key" => "Bearer secret-token"}
    end

    test "webhook edit asks for a header value again when needed", %{conn: conn, user: user} do
      config = %{url: "https://example.com", headers: %{"authorization" => "Bearer secret-token"}}
      backend = insert(:backend, user: user, type: :webhook, config: config)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      for {changes, message} <- [
            {%{url: "https://example.org"}, "config.headers: must be entered again"},
            {%{url: "https://example.org", header1_key: "x-api-key"},
             "config.headers: must be entered again"},
            {%{header1_key: "x-other"}, "Enter the value of the header x-other again"}
          ] do
        assert view |> form("form", %{backend: %{config: changes}}) |> render_submit() =~ message
        assert Backends.get_backend(backend.id).config.headers == config.headers
      end
    end

    test "the edit page shows placeholders for stored values", %{conn: conn, user: user} do
      stored = "stored-secret"

      for {type, config} <- [
            {:axiom, %{domain: "api.axiom.co", api_token: stored, dataset_name: "d"}},
            {:clickhouse,
             %{
               url: "https://example.com",
               username: "u",
               password: stored,
               query_user: "q",
               query_password: stored,
               database: "d",
               port: 8123
             }},
            {:datadog, %{api_key: stored, region: "US1"}},
            {:elastic, %{url: "https://example.com", username: "u", password: stored}},
            {:google_secops,
             %{
               region: "us",
               project_number: "1",
               instance_id: Ecto.UUID.generate(),
               feed_id: Ecto.UUID.generate(),
               api_key: stored,
               secret: stored
             }},
            {:incidentio, %{api_token: stored, alert_source_config_id: "a"}},
            {:last9, %{region: "US-WEST-1", username: "u", password: stored}},
            {:loki,
             %{
               url: "https://example.com",
               username: "u",
               password: stored,
               headers: %{"authorization" => stored}
             }},
            {:otlp, %{endpoint: "https://example.com", headers: %{"authorization" => stored}}},
            {:postgres, %{url: "postgresql://u:#{stored}@example.com/d", schema: "s"}},
            {:postgres,
             %{
               hostname: "example.com",
               username: "u",
               password: stored,
               database: "d",
               port: 5432
             }},
            {:s3,
             %{
               s3_bucket: "b",
               storage_region: "us-east-1",
               access_key_id: "a",
               secret_access_key: stored
             }},
            {:sentry, %{dsn: "https://abc:#{stored}@o1.ingest.sentry.io/1"}},
            {:signoz, %{endpoint: "https://example.com", ingestion_key: stored}},
            {:splunk, %{url: "https://example.com", token: stored}},
            {:syslog, %{host: "example.com", port: 1, cipher_key: stored, client_key: stored}},
            {:webhook, %{url: "https://example.com", headers: %{"authorization" => stored}}}
          ] do
        backend = insert(:backend, user: user, type: type, config: config)
        {:ok, view, html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

        refute html =~ stored
        refute render(view) =~ stored
      end
    end

    test "saving the form unchanged keeps stored secrets", %{conn: conn, user: user} do
      for {type, config} <- [
            {:elastic, %{url: "https://example.com", username: "u", password: "stored"}},
            {:postgres, %{url: "postgresql://u:stored@example.com/d", schema: "s"}},
            {:datadog, %{api_key: "stored", region: "US1"}},
            {:sentry, %{dsn: "https://abc:stored@o1.ingest.sentry.io/1"}},
            {:axiom, %{domain: "api.eu.axiom.co", api_token: "stored", dataset_name: "d"}},
            {:elastic,
             %{
               transport: "otlp",
               endpoint: "https://example.com/v1/logs",
               headers: %{"authorization" => "stored"}
             }},
            {:loki, %{url: "https://example.com", headers: %{"authorization" => "stored"}}},
            {:otlp,
             %{endpoint: "https://example.com/logs", headers: %{"authorization" => "stored"}}},
            {:s3,
             %{
               s3_bucket: "b",
               storage_region: "us-east-1",
               batch_timeout: 9_000,
               access_key_id: "a",
               secret_access_key: "stored"
             }}
          ] do
        backend = insert(:backend, user: user, type: type, config: config)
        {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

        assert view |> form("form", %{backend: %{name: "renamed"}}) |> render_submit() =~
                 "Successfully updated backend"

        updated = Backends.get_backend(backend.id)
        assert updated.name == "renamed"
        assert Map.take(updated.config, Map.keys(config)) == config
      end
    end

    test "webhook edit writes a header value the user actually changed", %{
      conn: conn,
      source: source,
      user: user
    } do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :webhook,
          config: %{
            url: "https://example.com",
            headers: %{"authorization" => "Bearer old-token"}
          }
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      view
      |> form("form", %{
        backend: %{config: %{header1_key: "authorization", header1_value: "Bearer new-token"}}
      })
      |> render_submit()

      updated = Backends.get_backend_by_user_access(user, backend.id)
      assert updated.config.headers == %{"authorization" => "Bearer new-token"}
    end

    test "webhook edit can set a header through the form", %{
      conn: conn,
      source: source,
      user: user
    } do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :webhook,
          config: %{url: "https://example.com"}
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      view
      |> form("form", %{
        backend: %{
          config: %{
            url: "https://example.com",
            header1_key: "authorization",
            header1_value: "Bearer my-token"
          }
        }
      })
      |> render_submit()

      updated = Backends.get_backend_by_user_access(user, backend.id)
      assert updated.config.headers == %{"authorization" => "Bearer my-token"}
    end

    test "will show correct config inputs", %{conn: conn, user: user} do
      backend = insert(:backend, type: :webhook, user: user)
      assert {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      assert render(view) =~ "URL"

      refute view |> element("select#type") |> has_element?()
    end

    test "requires a default read cluster once a read cluster is configured", %{
      conn: conn,
      source: source,
      user: user
    } do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :clickhouse,
          config: %{
            url: "http://localhost:8123",
            database: "test_db",
            port: 8123,
            read_only_urls: %{"reporting" => "http://reporting.local:8123"}
          }
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")
      html = render(view)

      assert html =~ "callers that send no label read from the ingest cluster"

      assert view
             |> element("input[name='backend[config][default_read_cluster]'][required]")
             |> has_element?()
    end

    test "editing only the batch limits swaps the running pipeline without a restart", %{
      conn: conn,
      user: user
    } do
      backend = create_running_clickhouse_backend(user)
      adaptor_sup = TestUtils.consolidated_sup_pid(backend)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      html =
        view
        |> form("form[phx-submit=save_backend]", %{
          backend: %{config: %{batch_size: 3_000, batch_timeout: 2_500}}
        })
        |> render_submit()

      assert html =~ "Successfully updated backend"

      TestUtils.retry_assert([duration: 10_000], fn ->
        assert %{batch_size: 3_000, batch_timeout: 2_500} =
                 TestUtils.clickhouse_batcher_state(backend)
      end)

      assert TestUtils.consolidated_sup_pid(backend) == adaptor_sup

      Backends.ConsolidatedSup.stop_pipeline(backend)
    end

    test "editing only async-only mode leaves the running pipeline in place", %{
      conn: conn,
      user: user
    } do
      backend = create_running_clickhouse_backend(user)
      adaptor_sup = TestUtils.consolidated_sup_pid(backend)
      pipeline_sup = Backends.via_backend(backend, ClickHousePipeline)
      pipelines = DynamicPipeline.list_pipelines(pipeline_sup)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      html =
        view
        |> form("form[phx-submit=save_backend]", %{
          backend: %{config: %{use_async_inserts_only: true}}
        })
        |> render_submit()

      assert html =~ "Successfully updated backend"
      assert TestUtils.consolidated_sup_pid(backend) == adaptor_sup
      assert DynamicPipeline.list_pipelines(pipeline_sup) == pipelines

      Backends.ConsolidatedSup.stop_pipeline(backend)
    end

    test "can edit and clear the ClickHouse async flush limits", %{conn: conn, user: user} do
      backend = create_running_clickhouse_backend(user)
      on_exit(fn -> Backends.ConsolidatedSup.stop_pipeline(backend) end)
      adaptor_sup = TestUtils.consolidated_sup_pid(backend)
      pipeline_sup = Backends.via_backend(backend, ClickHousePipeline)
      pipelines = DynamicPipeline.list_pipelines(pipeline_sup)

      {:ok, view, html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      for {_field, %{min: min, max: max}} <- ClickHouseAdaptor.async_insert_flush_bounds() do
        assert html =~ "between #{min} and #{max}"
      end

      assert has_element?(
               view,
               "input[name='backend[config][async_insert_busy_timeout_max_ms]'][placeholder='3000']:not([value])"
             )

      view
      |> form("form[phx-submit=save_backend]", %{
        backend: %{config: %{use_async_inserts_only: true}}
      })
      |> render_submit()

      assert Backends.get_backend(backend.id).config[:async_insert_busy_timeout_max_ms] == nil

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      html =
        view
        |> form("form[phx-submit=save_backend]", %{
          backend: %{
            config: %{
              async_insert_busy_timeout_max_ms: "200",
              async_insert_max_data_size: "52428800"
            }
          }
        })
        |> render_submit()

      assert html =~ "Successfully updated backend"
      assert Backends.get_backend(backend.id).config.async_insert_busy_timeout_max_ms == 200
      assert Backends.get_backend(backend.id).config.async_insert_max_data_size == 52_428_800

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      assert has_element?(
               view,
               "input[name='backend[config][async_insert_busy_timeout_max_ms]'][value='200']"
             )

      assert has_element?(
               view,
               "input[name='backend[config][async_insert_max_data_size]'][value='52428800']"
             )

      html =
        view
        |> form("form[phx-submit=save_backend]", %{
          backend: %{
            config: %{async_insert_busy_timeout_max_ms: "", async_insert_max_data_size: ""}
          }
        })
        |> render_submit()

      assert html =~ "Successfully updated backend"
      updated = Backends.get_backend(backend.id)
      assert updated.config[:async_insert_busy_timeout_max_ms] == nil
      assert updated.config[:async_insert_max_data_size] == nil
      assert TestUtils.consolidated_sup_pid(backend) == adaptor_sup
      assert DynamicPipeline.list_pipelines(pipeline_sup) == pipelines

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      assert has_element?(
               view,
               "input[name='backend[config][async_insert_busy_timeout_max_ms]'][placeholder='3000']:not([value])"
             )
    end

    test "does not require a default read cluster when none is configured", %{
      conn: conn,
      source: source,
      user: user
    } do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :clickhouse,
          config: %{url: "http://localhost:8123", database: "test_db", port: 8123}
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")
      html = render(view)

      refute html =~ "callers that send no label read from the ingest cluster"
      assert html =~ "Default Read Cluster (Optional)"
    end

    test "does not render the existing query_password in the edit form", %{
      conn: conn,
      source: source,
      user: user
    } do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :clickhouse,
          config: %{
            url: "http://localhost:8123",
            database: "test_db",
            port: 8123,
            username: "ingest_user",
            password: "ingest_pa55",
            query_user: "ch_reader",
            query_password: "reader_pa55"
          }
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")
      html = render(view)

      assert html =~ "ch_reader"
      refute html =~ "reader_pa55"
    end

    test "editing an unrelated field preserves the existing query_password", %{
      conn: conn,
      source: source,
      user: user
    } do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :clickhouse,
          config: %{
            url: "http://localhost:8123",
            database: "test_db",
            port: 8123,
            username: "ingest_user",
            password: "ingest_pa55",
            query_user: "ch_reader",
            query_password: "reader_pa55"
          }
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      html =
        view
        |> form("form[phx-submit=save_backend]", %{backend: %{description: "updated description"}})
        |> render_submit()

      assert html =~ "updated description"

      updated = Backends.get_backend(backend.id)

      assert updated.config.query_user == "ch_reader"
      assert updated.config.query_password == "reader_pa55"
    end

    test "pre-populates read cluster rows when editing a clickhouse backend", %{
      conn: conn,
      source: source,
      user: user
    } do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :clickhouse,
          config: %{
            url: "http://localhost:8123",
            database: "test_db",
            port: 8123,
            read_only_urls: %{
              "reporting" => "http://reporting.local:8123",
              "adhoc" => "http://adhoc.local:8123"
            },
            default_read_cluster: "reporting"
          }
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")
      html = render(view)

      assert html =~ "reporting"
      assert html =~ "http://reporting.local:8123"
      assert html =~ "adhoc"
      assert html =~ "http://adhoc.local:8123"

      # one row per existing read cluster entry, and no extra empty row
      assert view
             |> element("input[name='backend[config][read_cluster_label_0]']")
             |> has_element?()

      assert view
             |> element("input[name='backend[config][read_cluster_label_1]']")
             |> has_element?()

      refute view
             |> element("input[name='backend[config][read_cluster_label_2]']")
             |> has_element?()
    end

    test "row actions preserve unsaved read cluster inputs", %{
      conn: conn,
      source: source,
      user: user
    } do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :clickhouse,
          config: %{
            url: "http://localhost:8123",
            database: "test_db",
            port: 8123,
            read_only_urls: %{"reporting" => "http://reporting.local:8123"},
            default_read_cluster: "reporting"
          }
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      view
      |> element("input[name='backend[config][read_cluster_label_0]']")
      |> render_change(%{
        "backend" => %{"config" => %{"read_cluster_label_0" => "reporting-edited"}}
      })

      view
      |> element("input[name='backend[config][read_cluster_url_0]']")
      |> render_change(%{
        "backend" => %{
          "config" => %{"read_cluster_url_0" => "http://reporting-edited.local:8123"}
        }
      })

      view
      |> element("input[name='backend[config][default_read_cluster]']")
      |> render_change(%{
        "backend" => %{"config" => %{"default_read_cluster" => "reporting-edited"}}
      })

      view
      |> element("button[phx-click='add_row']")
      |> render_click()

      assert view
             |> element("input[name='backend[config][read_cluster_label_0]']")
             |> render() =~ ~s(value="reporting-edited")

      assert view
             |> element("input[name='backend[config][read_cluster_url_0]']")
             |> render() =~ ~s(value="http://reporting-edited.local:8123")

      assert view
             |> element("input[name='backend[config][default_read_cluster]']")
             |> render() =~ ~s(value="reporting-edited")

      assert has_element?(view, "#read-cluster-row-1")

      view
      |> element("#read-cluster-row-1 button[phx-click='remove_row']")
      |> render_click()

      refute has_element?(view, "#read-cluster-row-1")

      assert view
             |> element("input[name='backend[config][read_cluster_label_0]']")
             |> render() =~ ~s(value="reporting-edited")

      assert view
             |> element("input[name='backend[config][read_cluster_url_0]']")
             |> render() =~ ~s(value="http://reporting-edited.local:8123")

      assert view
             |> element("input[name='backend[config][default_read_cluster]']")
             |> render() =~ ~s(value="reporting-edited")
    end

    test "removing a read cluster row drops that specific row's cluster on save", %{
      conn: conn,
      source: source,
      user: user
    } do
      backend =
        insert(:backend,
          sources: [source],
          user: user,
          type: :clickhouse,
          config: %{
            url: "http://localhost:8123",
            database: "test_db",
            port: 8123,
            username: "user",
            password: "pass",
            read_only_urls: %{
              "alpha" => "http://alpha.local:8123",
              "beta" => "http://beta.local:8123",
              "gamma" => "http://gamma.local:8123"
            }
          }
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      # rows are sorted by label and each keeps a stable ref, so ref 0 is "alpha"
      view
      |> element("#read-cluster-row-0 button[phx-click='remove_row']")
      |> render_click()

      view |> form("form[phx-submit=save_backend]") |> render_submit()

      read_only_urls = Backends.get_backend(backend.id).config.read_only_urls

      assert read_only_urls == %{
               "beta" => "http://beta.local:8123",
               "gamma" => "http://gamma.local:8123"
             }
    end

    test "patching between clickhouse backends refreshes the read cluster rows", %{
      conn: conn,
      team: team,
      user: user
    } do
      base_config = %{url: "http://localhost:8123", database: "test_db", port: 8123}

      first =
        insert(:backend,
          user: user,
          type: :clickhouse,
          config: Map.put(base_config, :read_only_urls, %{"alpha" => "http://alpha.local:8123"})
        )

      second =
        insert(:backend,
          user: user,
          type: :clickhouse,
          config: Map.put(base_config, :read_only_urls, %{"zulu" => "http://zulu.local:8123"})
        )

      {:ok, view, _html} =
        live_with_redirect(conn, ~p"/backends/#{first.id}/edit?#{[t: team.id]}")

      assert view
             |> element("input[name='backend[config][read_cluster_label_0]']")
             |> render() =~ ~s(value="alpha")

      html = render_patch(view, ~p"/backends/#{second.id}/edit?#{[t: team.id]}")

      refute html =~ "alpha"

      assert view
             |> element("input[name='backend[config][read_cluster_label_0]']")
             |> render() =~ ~s(value="zulu")
    end

    test "cancel will nav back to show", %{conn: conn, user: user} do
      backend = insert(:backend, type: :webhook, user: user)
      assert {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      view
      |> element("a", "Cancel")
      |> render_click()

      assert_redirect(view, ~p"/backends")
    end

    test "successful delete backend", %{conn: conn, team: team, user: user} do
      backend =
        insert(:backend,
          sources: [],
          user: user,
          name: "my webhook",
          type: "webhook",
          config: %{
            url: "http://localhost:1234"
          }
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      refute view
             |> element("button", "Delete")
             |> render_click() =~ "localhost"

      assert_patched(view, ~p"/backends?t=#{team.id}")
      refute render(view) =~ "my webhook"
      assert render(view) =~ "Successfully deleted backend"
    end

    test "error on deleting a backend with attached sources", %{
      conn: conn,
      user: user,
      source: source
    } do
      backend = insert(:backend, sources: [source], user: user)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      assert view
             |> element("button", "Delete")
             |> render_click() =~ backend.name

      assert view
             |> render() =~ "There are still sources connected to this backend"
    end
  end

  describe "managed by IaC" do
    setup :log_in_user_with_source

    test "refuses rule changes on a managed source", %{conn: conn, user: user} do
      source = insert(:source, user: user, managed_by: "logflare-iac")
      backend = insert(:backend, user: user)
      rule = insert(:rule, source: source, backend: backend, lql_string: "testing")

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")

      assert render_hook(view, "save_rule", %{
               "rule" => %{
                 "source_id" => to_string(source.id),
                 "backend_id" => to_string(backend.id),
                 "lql_string" => "testing"
               }
             }) =~ "Managed by logflare-iac"

      assert render_hook(view, "delete_rule", %{"rule_id" => to_string(rule.id)}) =~
               "Managed by logflare-iac"

      assert [%{id: id}] = Rules.list_by_source_id(source.id)
      assert id == rule.id
    end

    test "refuses alert changes on a managed alert", %{conn: conn, user: user} do
      backend = insert(:backend, user: user, type: :incidentio)
      attached = insert(:alert, user: user, managed_by: "logflare-iac")
      detached = insert(:alert, user: user, managed_by: "logflare-iac")

      {:ok, _backend} = Backends.update_backend(backend, %{alert_queries: [attached]})

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")

      assert render_hook(view, "add_alert", %{"alert" => %{"alert_id" => to_string(detached.id)}}) =~
               "Managed by logflare-iac"

      assert render_hook(view, "remove_alert", %{"alert_id" => to_string(attached.id)}) =~
               "Managed by logflare-iac"

      alert_ids =
        backend.id
        |> Backends.get_backend()
        |> Backends.preload_alerts()
        |> Map.get(:alert_queries)
        |> Enum.map(& &1.id)

      assert alert_ids == [attached.id]
    end

    test "a managed alert attached after mount survives changes to other alerts", %{
      conn: conn,
      user: user
    } do
      backend = insert(:backend, user: user, type: :incidentio)
      attached = insert(:alert, user: user)
      added = insert(:alert, user: user)
      :ok = Backends.add_alert_query(backend, attached)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")

      managed = insert(:alert, user: user, managed_by: "logflare-iac")
      {:ok, _alert} = Logflare.Alerting.update_alert_query(managed, %{backends: [backend]})

      render_hook(view, "add_alert", %{"alert" => %{"alert_id" => to_string(added.id)}})
      assert backend_alert_ids(backend) == Enum.sort([attached.id, added.id, managed.id])

      render_hook(view, "remove_alert", %{"alert_id" => to_string(attached.id)})
      assert backend_alert_ids(backend) == Enum.sort([added.id, managed.id])

      assert render_hook(view, "remove_alert", %{"alert_id" => to_string(managed.id)}) =~
               "Managed by logflare-iac"

      assert backend_alert_ids(backend) == Enum.sort([added.id, managed.id])
    end

    test "remove of an alert in another account shows no lock metadata and changes nothing", %{
      conn: conn,
      user: user
    } do
      backend = insert(:backend, user: user, type: :incidentio)
      kept = insert(:alert, user: user)
      :ok = Backends.add_alert_query(backend, kept)

      foreign =
        insert(:alert,
          user: insert(:user),
          managed_by: "other-tool",
          managed_by_url: "https://github.com/other/secret"
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")

      html = render_hook(view, "remove_alert", %{"alert_id" => to_string(foreign.id)})

      assert html =~ "Alert not found on this backend"
      refute html =~ "other-tool"
      refute html =~ "github.com/other/secret"
      assert backend_alert_ids(backend) == [kept.id]
      assert Repo.reload(foreign).managed_by == "other-tool"
    end

    test "remove of a managed alert that is not a dependent shows no lock metadata", %{
      conn: conn,
      user: user
    } do
      backend = insert(:backend, user: user, type: :incidentio)
      kept = insert(:alert, user: user)
      :ok = Backends.add_alert_query(backend, kept)

      unrelated =
        insert(:alert,
          user: user,
          managed_by: "other-tool",
          managed_by_url: "https://github.com/acme/other"
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")

      html = render_hook(view, "remove_alert", %{"alert_id" => to_string(unrelated.id)})

      assert html =~ "Alert not found on this backend"
      refute html =~ "other-tool"
      refute html =~ "github.com/acme/other"
      assert backend_alert_ids(backend) == [kept.id]
    end

    test "a page loaded before the lock cannot save a rule", %{conn: conn, user: user} do
      source = insert(:source, user: user)
      backend = insert(:backend, user: user)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")

      Repo.update!(Ecto.Changeset.change(source, managed_by: "logflare-iac"))
      stub(Sources, :get_by_user_access, fn _user, _id -> source end)

      assert render_hook(view, "save_rule", %{
               "rule" => %{
                 "source_id" => to_string(source.id),
                 "backend_id" => to_string(backend.id),
                 "lql_string" => "testing"
               }
             }) =~ "Managed by logflare-iac"

      assert Rules.list_by_source_id(source.id) == []
    end
  end

  describe "deleting a backend that managed resources use" do
    setup :log_in_user_with_source

    setup %{user: user} do
      backend =
        insert(:backend,
          user: user,
          type: :webhook,
          config: %{url: "http://localhost:1234"}
        )

      [backend: backend]
    end

    test "is refused while a managed alert sends to it", %{
      conn: conn,
      user: user,
      backend: backend
    } do
      alert =
        insert(:alert,
          user: user,
          name: "prod.errors",
          managed_by: "logflare-iac",
          backends: [backend]
        )

      assert_delete_refused(conn, backend, ~s(alert &quot;prod.errors&quot;))

      alert_ids =
        backend.id
        |> Backends.get_backend()
        |> Backends.preload_alerts()
        |> Map.get(:alert_queries)
        |> Enum.map(& &1.id)

      assert alert_ids == [alert.id]
    end

    test "links the managed_by_url of each managed resource", %{
      conn: conn,
      user: user,
      backend: backend
    } do
      insert(:alert,
        user: user,
        name: "prod.errors",
        managed_by: "logflare-iac",
        managed_by_url: "https://github.com/acme/infra",
        backends: [backend]
      )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      assert view
             |> element(
               "a[href='https://github.com/acme/infra']",
               "https://github.com/acme/infra"
             )
             |> has_element?()
    end

    test "is refused while a managed endpoint queries it", %{
      conn: conn,
      user: user,
      backend: backend
    } do
      endpoint =
        insert(:endpoint,
          user: user,
          name: "logs.all",
          managed_by: "logflare-iac",
          backend: backend
        )

      assert_delete_refused(conn, backend, ~s(endpoint &quot;logs.all&quot;))
      assert Logflare.Endpoints.get_endpoint_query(endpoint.id).backend_id == backend.id
    end

    test "is refused while a managed source has a routing rule to it", %{
      conn: conn,
      user: user,
      backend: backend
    } do
      source = insert(:source, user: user, name: "prod.logs", managed_by: "logflare-iac")
      rule = insert(:rule, source: source, backend: backend)

      assert_delete_refused(conn, backend, ~s(source &quot;prod.logs&quot;))
      assert [%{id: id}] = Rules.list_by_source_id(source.id)
      assert id == rule.id
    end

    test "is allowed when only unmanaged resources depend on it", %{
      conn: conn,
      user: user,
      team: team,
      backend: backend
    } do
      insert(:alert, user: user, backends: [backend])
      insert(:endpoint, user: user, backend: backend)
      insert(:rule, source: insert(:source, user: user), backend: backend)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

      refute render(view) =~ "Managed resources depend on this backend"

      view
      |> element("button", "Delete")
      |> render_click()

      assert_patched(view, ~p"/backends?t=#{team.id}")
      assert render(view) =~ "Successfully deleted backend"
      refute Backends.get_backend(backend.id)
    end
  end

  defp backend_alert_ids(backend) do
    backend.id
    |> Backends.get_backend()
    |> Backends.preload_alerts()
    |> Map.get(:alert_queries)
    |> Enum.map(& &1.id)
    |> Enum.sort()
  end

  defp assert_delete_refused(conn, backend, managed_name) do
    {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")

    refute has_element?(view, "button", "Delete")

    assert render(view) =~ "Managed resources depend on this backend: #{managed_name}"

    html = render_hook(view, "delete", %{"backend_id" => to_string(backend.id)})

    assert html =~ "Managed resources depend on this backend: #{managed_name}"
    assert html =~ "Change them in code before you delete the backend."
    assert Backends.get_backend(backend.id)
  end

  describe "default ingest" do
    setup :log_in_user_with_source

    setup %{user: user} do
      stub(ClusterUtils, :rpc_multicast, fn mod, fun, args ->
        apply(mod, fun, args)
        :ok
      end)

      backend =
        insert(:backend,
          user: user,
          type: :clickhouse,
          config: %{url: "http://localhost", database: "test", port: 8123}
        )

      {:ok, backend: backend}
    end

    test "shows the default ingest section only for backends with a consolidated pipeline", %{
      conn: conn,
      user: user,
      backend: backend
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")
      assert render(view) =~ "Default Ingest"
      assert render(view) =~ "Enable default ingest"

      webhook = insert(:backend, user: user, type: :webhook, config: %{url: "http://test.com"})
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{webhook.id}")
      refute render(view) =~ "Enable default ingest"

      postgres = insert(:backend, user: user, type: :postgres, config: %{url: "postgres://test"})
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{postgres.id}")
      refute render(view) =~ "Enable default ingest"
    end

    test "enables and disables default ingest", %{conn: conn, backend: backend} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")

      view |> element("button", "Enable default ingest") |> render_click()

      assert render(view) =~ "Disable default ingest"
      assert Backends.get_backend(backend.id).default_ingest? == true

      view |> element("button", "Disable default ingest") |> render_click()

      assert render(view) =~ "Enable default ingest"
      assert Backends.get_backend(backend.id).default_ingest? == false
    end

    test "shows the error when another backend of the same type is already the default", %{
      conn: conn,
      user: user,
      backend: backend
    } do
      insert(:backend,
        user: user,
        type: :clickhouse,
        config: %{url: "http://other", database: "test", port: 8123},
        default_ingest?: true
      )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")
      view |> element("button", "Enable default ingest") |> render_click()

      assert render(view) =~ "another backend of this type is already the default ingest backend"
      assert render(view) =~ "Enable default ingest"
      assert Backends.get_backend(backend.id).default_ingest? == false
    end

    test "shows opted-in counts and bulk opt in / opt out", %{
      conn: conn,
      user: user,
      backend: backend
    } do
      {:ok, _} = Backends.update_backend(backend, %{default_ingest?: true})
      insert(:source, user: user, default_ingest_backend_enabled?: false)
      insert(:source, user: user, default_ingest_backend_enabled?: true)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")
      assert render(view) =~ "1 of 3 sources opted in"

      view |> element("button", "Opt in all sources") |> render_click()
      assert render(view) =~ "3 of 3 sources opted in"

      view |> element("button", "Opt out all sources") |> render_click()
      assert render(view) =~ "0 of 3 sources opted in"
    end

    test "bulk opt in skips system sources", %{conn: conn, user: user, backend: backend} do
      {:ok, _} = Backends.update_backend(backend, %{default_ingest?: true})
      [system | _] = Sources.create_user_system_sources(user.id)
      regular = insert(:source, user: user, default_ingest_backend_enabled?: false)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}")
      view |> element("button", "Opt in all sources") |> render_click()

      assert Sources.get(system.id).default_ingest_backend_enabled? == false
      assert Sources.get(regular.id).default_ingest_backend_enabled? == true
    end

    test "a stray default without a consolidated pipeline can still be disabled", %{
      conn: conn,
      user: user
    } do
      reject(&Sources.count_default_ingest_opt_in/1)

      stray =
        insert(:backend,
          user: user,
          type: :bigquery,
          config: %{project_id: "test", dataset_id: "test"},
          default_ingest?: true
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{stray.id}")
      refute render(view) =~ "Enable default ingest"
      refute render(view) =~ "sources opted in"

      view |> element("button", "Disable default ingest") |> render_click()

      assert Backends.get_backend(stray.id).default_ingest? == false
      refute render(view) =~ "Disable default ingest"
    end

    test "index lists a default ingest pill", %{conn: conn, backend: backend} do
      {:ok, _} = Backends.update_backend(backend, %{default_ingest?: true})
      {:ok, view, _html} = live_with_redirect(conn, ~p"/backends")

      assert has_element?(view, "li", backend.name)
      assert render(view) =~ "default ingest"
    end
  end

  describe "resolving team context" do
    setup %{conn: conn} do
      user = insert(:user)
      team = insert(:team, user: user)
      team_user = insert(:team_user, team: team)
      backend = insert(:backend, user: user)

      [conn: conn, user: user, team: team, team_user: team_user, backend: backend]
    end

    test "team user can list backends", %{
      conn: conn,
      user: user,
      team_user: team_user,
      backend: backend
    } do
      {:ok, _view, html} =
        conn
        |> login_user(user, team_user)
        |> live(~p"/backends?t=#{team_user.team_id}")

      assert html =~ backend.name
    end

    test "team member can toggle a backend owned by the selected team owner", %{conn: conn} do
      owner = insert(:user)
      team = insert(:team, user: owner)
      member = insert(:user)
      team_user = insert(:team_user, team: team, email: member.email)
      backend = insert(:backend, user: owner)

      {:ok, view, _html} =
        conn
        |> login_user(member, team_user)
        |> live(~p"/backends?t=#{team.id}")

      view
      |> element("#toggle-backend-#{backend.id}")
      |> render_click()

      refute Backends.get_backend(backend.id).enabled
    end

    test "team user can view backend without t= param", %{
      conn: conn,
      user: user,
      team_user: team_user,
      backend: backend
    } do
      {:ok, _view, html} =
        conn
        |> login_user(user, team_user)
        |> live_with_redirect(~p"/backends/#{backend.id}", bypass_team_param: true)

      assert html =~ backend.name
    end

    test "backends index adds t= param",
         %{conn: conn, user: user, team_user: team_user} do
      assert {:error, {:live_redirect, %{to: path}}} =
               conn
               |> login_user(user, team_user)
               |> Phoenix.LiveViewTest.live(~p"/backends")

      assert path == ~p"/backends?t=#{team_user.team_id}"
    end

    test "backend show without t= param redirects to URL with backend team id", %{
      conn: conn,
      user: user,
      team_user: team_user,
      backend: backend
    } do
      assert {:error, {:live_redirect, %{to: path}}} =
               conn
               |> login_user(user, team_user)
               |> Phoenix.LiveViewTest.live(~p"/backends/#{backend.id}")

      assert path == ~p"/backends/#{backend.id}?t=#{team_user.team_id}"
    end

    test "backend show with wrong t= param redirects to URL with backend owner team id", %{
      conn: conn
    } do
      user = insert(:user)
      backend_team = insert(:team, user: user)
      current_team = insert(:team)
      insert(:team_user, team: current_team, email: user.email)
      backend = insert(:backend, user: user)

      assert {:error, {:live_redirect, %{to: path}}} =
               conn
               |> login_user(user)
               |> Phoenix.LiveViewTest.live(~p"/backends/#{backend.id}?t=#{current_team.id}")

      assert path == ~p"/backends/#{backend.id}?t=#{backend_team.id}"
    end

    test "backend links include team query param on index", %{
      conn: conn,
      user: user,
      team_user: team_user,
      backend: backend
    } do
      {:ok, view, _html} =
        conn
        |> login_user(user, team_user)
        |> live(~p"/backends?t=#{team_user.team_id}")

      # Check that "New backend" link includes team param
      html = render(view)
      assert html =~ ~r/href="[^"]*\/backends\/new[^"]*[?&]t=#{team_user.team_id}/

      # Check that backend name link includes team param
      assert html =~ ~r/href="[^"]*\/backends\/#{backend.id}[^"]*[?&]t=#{team_user.team_id}/
    end
  end

  test "redirects to login page when not logged in", %{conn: conn} do
    assert conn
           |> get(~p"/backends")
           |> redirected_to(302) == ~p"/auth/login"
  end

  defp create_running_clickhouse_backend(user) do
    {:ok, backend} =
      Backends.create_backend(user, %{
        type: :clickhouse,
        name: "ch running pipeline",
        config: %{
          url: "http://localhost",
          port: 8123,
          database: "test_db",
          username: "user",
          password: "pass"
        }
      })

    backend
  end
end
