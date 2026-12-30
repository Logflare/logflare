defmodule LogflareWeb.Sources.RulesLiveTest do
  use LogflareWeb.ConnCase, async: true

  alias Logflare.Rules

  setup do
    insert(:plan)
    :ok
  end

  test "redirects unauthenticated users to login", %{conn: conn} do
    source = insert(:source, user: build(:user))

    conn
    |> visit(~p"/sources/#{source}/rules")
    |> assert_path(~p"/auth/login")
  end

  test "returns 403 for source that doesn't belong to user", %{conn: conn} do
    user = insert(:user)
    other_user = insert(:user)
    source = insert(:source, user: other_user)

    conn =
      conn
      |> login_user(user)
      |> get(~p"/sources/#{source}/rules")

    assert html_response(conn, 404) =~ "not found"
  end

  test "attacker cannot delete another user's rule from rules liveview", %{conn: conn} do
    attacker = insert(:user, endpoints_beta: true)
    victim = insert(:user)

    attacker_source = insert(:source, user: attacker)
    victim_source = insert(:source, user: victim)
    backend = insert(:backend, user: victim)
    rule = insert(:rule, source: victim_source, backend: backend)

    {:ok, view, _html} =
      conn
      |> login_user(attacker)
      |> live(~p"/sources/#{attacker_source.id}/rules")

    render_hook(view, "delete_rule", %{"rule_id" => to_string(rule.id)})

    assert Rules.get_rule(rule.id)
  end

  describe "team member access" do
    setup %{conn: conn} do
      team = insert(:team)
      team_source = insert(:source, user: team.user, name: "team-source")
      member = insert(:team_user, team: team)

      invited_team = insert(:team)
      insert(:team_user, team: invited_team, email: team.user.email)
      invited_source = insert(:source, user: invited_team.user)

      conn = login_user(conn, team.user, member)

      [
        conn: conn,
        team: team,
        member: member,
        team_source: team_source,
        invited_source: invited_source
      ]
    end

    test "can open a team source's rules page", %{
      conn: conn,
      team: team,
      team_source: team_source
    } do
      {:ok, _view, html} = live(conn, ~p"/sources/#{team_source.id}/rules?t=#{team.id}")

      assert html =~ "team-source"
    end

    test "lists the source's own team as sinks for a source from another team the member belongs to",
         %{conn: conn, team: team, member: member, team_source: team_source} do
      member_team = insert(:team)
      insert(:team_user, team: member_team, email: member.email)
      member_team_source = insert(:source, user: member_team.user)
      member_team_sink = insert(:source, user: member_team.user)

      {:ok, view, _html} = live(conn, ~p"/sources/#{member_team_source.id}/rules?t=#{team.id}")

      assert has_element?(view, "option[value='#{member_team_sink.token}']")
      refute has_element?(view, "option[value='#{team_source.token}']")
    end

    test "cannot mount the rules page for a source only the team owner can access", %{
      conn: conn,
      team: team,
      team_source: team_source,
      invited_source: invited_source
    } do
      conn = get(conn, ~p"/sources/#{team_source.id}/rules?t=#{team.id}")
      conn = %{conn | request_path: ~p"/sources/#{invited_source.id}/rules"}

      assert {%{status: 404}, _call} = catch_exit(live(conn))
    end
  end

  test "attacker cannot plant a rule on another user's source or route to their resources",
       %{conn: conn} do
    attacker = insert(:user)
    victim = insert(:user)

    attacker_source = insert(:source, user: attacker)
    attacker_backend = insert(:backend, user: attacker)
    victim_source = insert(:source, user: victim)
    victim_sink = insert(:source, user: victim)
    insert(:source_schema, source: attacker_source)

    {:ok, view, _html} =
      conn
      |> login_user(attacker)
      |> live(~p"/sources/#{attacker_source.id}/rules")

    assert render_hook(view, "fsubmit", %{
             "rule" => %{
               "lql_string" => "testing",
               "source_id" => to_string(victim_source.id),
               "backend_id" => to_string(attacker_backend.id)
             }
           }) =~ "A source rule cannot route to a backend."

    assert [] = Rules.list_rules(victim_source)
    assert [] = Rules.list_rules(attacker_backend)
    assert [] = Rules.list_rules(attacker_source)

    html =
      render_hook(view, "fsubmit", %{
        "rule" => %{"lql_string" => "testing", "sink" => Atom.to_string(victim_sink.token)}
      })

    assert html =~ "Choose another source of this account as the sink."
    assert [] = Rules.list_rules(attacker_source)
  end

  describe "Authenticated User" do
    setup %{conn: conn} do
      user = insert(:user)
      source = insert(:source, user: user)
      sink_source = insert(:source, user: user, name: "error-sink")

      insert(:source_schema,
        source: source,
        bigquery_schema:
          TestUtils.build_bq_schema(%{
            "level" => "string"
          })
      )

      %{
        conn: login_user(conn, user),
        user: user,
        source: source,
        sink_source: sink_source
      }
    end

    test "displays empty rules list initially", %{conn: conn, source: source} do
      conn
      |> visit(~p"/sources/#{source}/rules")
      |> assert_has(".subhead h5 a", text: source.name)
      |> assert_has("a[href='/sources/#{source.id}']", text: source.name)
      |> assert_has("h5", text: "Source Routing Rules")
      |> assert_has("li.list-group-item", text: "No rules yet...")
    end

    test "displays rules after creating them", %{
      conn: conn,
      source: source,
      sink_source: sink_source
    } do
      {:ok, view, _html} = live(conn, ~p"/sources/#{source}/rules")

      assert view
             |> element("button[type=submit]", "Add Rule")
             |> has_element?()

      assert view
             |> form("form", %{
               "rule" => %{
                 "lql_string" => "level:error",
                 "sink" => sink_source.token
               }
             })
             |> render_submit()

      assert view |> element("div[role='alert']") |> render() =~
               "LQL source routing rule created successfully!"

      assert view
             |> element("li.list-group-item")
             |> render() =~ "Matching LQL <code>level:error</code>"
    end

    test "displays errors when creating rules with invalid data", %{
      conn: conn,
      source: source,
      sink_source: sink_source
    } do
      {:ok, view, _html} = live(conn, ~p"/sources/#{source}/rules")

      assert view
             |> element("button[type=submit]", "Add Rule")
             |> has_element?()

      assert view
             |> form("form", %{
               "rule" => %{
                 "lql_string" => "",
                 "sink" => sink_source.token
               }
             })
             |> render_submit()

      assert view |> element("div[role='alert']") |> render() =~ "lql_string: can&#39;t be blank"

      assert view
             |> element("li.list-group-item")
             |> render() =~ "<li class=\"list-group-item\"><div>No rules yet...</div></li>"
    end

    test "refuses a sink in another account", %{conn: conn, source: source} do
      foreign = insert(:source, user: insert(:user))

      {:ok, view, _html} = live(conn, ~p"/sources/#{source}/rules")

      assert render_hook(view, "fsubmit", %{
               "rule" => %{"lql_string" => "level:error", "sink" => to_string(foreign.token)}
             }) =~ "Choose another source of this account as the sink."

      assert Rules.list_rules(source) == []
    end

    test "refuses the source itself and an invalid sink", %{conn: conn, source: source} do
      {:ok, view, _html} = live(conn, ~p"/sources/#{source}/rules")

      for sink <- [to_string(source.token), "not-a-uuid", ""] do
        assert render_hook(view, "fsubmit", %{
                 "rule" => %{"lql_string" => "level:error", "sink" => sink}
               }) =~ "Choose another source of this account as the sink."
      end

      assert Rules.list_rules(source) == []
    end

    test "refuses a backend_id", %{
      conn: conn,
      user: user,
      source: source,
      sink_source: sink_source
    } do
      backend = insert(:backend, user: user)

      {:ok, view, _html} = live(conn, ~p"/sources/#{source}/rules")

      assert render_hook(view, "fsubmit", %{
               "rule" => %{
                 "lql_string" => "level:error",
                 "sink" => to_string(sink_source.token),
                 "backend_id" => to_string(backend.id)
               }
             }) =~ "A source rule cannot route to a backend."

      assert Rules.list_rules(source) == []
    end

    test "can delete multiple rules", %{conn: conn, source: source, sink_source: sink_source} do
      rule1 = insert(:rule, lql_string: "testing", sink: sink_source.token, source_id: source.id)
      rule2 = insert(:rule, lql_string: "error", sink: sink_source.token, source_id: source.id)

      {:ok, view, _html} = live(conn, ~p"/sources/#{source}/rules")

      assert render(view) =~ "Matching LQL <code>testing</code>"
      assert render(view) =~ "Matching LQL <code>error</code>"

      assert view
             |> element("li.list-group-item a[phx-value-rule_id='#{rule1.id}']")
             |> render_click()

      refute render(view) =~ "Matching LQL <code>testing</code>"

      assert view
             |> element("li.list-group-item a[phx-value-rule_id='#{rule2.id}']")
             |> render_click()

      refute render(view) =~ "Matching LQL <code>error</code>"

      refute Rules.get_rule(rule1.id)
      refute Rules.get_rule(rule2.id)
    end
  end

  describe "managed by IaC" do
    test "shows the notice, hides the form and refuses rule changes", %{conn: conn} do
      user = insert(:user)
      source = insert(:source, user: user, managed_by: "logflare-iac")
      sink = insert(:source, user: user)
      rule = insert(:rule, source: source, sink: sink.token, lql_string: "testing")

      {:ok, view, html} = conn |> login_user(user) |> live(~p"/sources/#{source.id}/rules")

      assert html =~ "Managed by logflare-iac. Change it in code, not here."
      refute has_element?(view, "form[phx-submit='fsubmit']")
      refute has_element?(view, "a[phx-click='delete_rule']")

      assert render_hook(view, "delete_rule", %{"rule_id" => to_string(rule.id)}) =~
               "Managed by logflare-iac"

      assert render_hook(view, "fsubmit", %{
               "rule" => %{"lql_string" => "testing", "sink" => to_string(sink.token)}
             }) =~ "Managed by logflare-iac"

      assert Rules.get_rule(rule.id)
      assert [_rule] = Rules.list_rules(source)
    end

    test "a source_id in the params cannot put the rule on another source", %{conn: conn} do
      user = insert(:user)
      source = insert(:source, user: user)
      managed = insert(:source, user: user, managed_by: "logflare-iac")
      sink = insert(:source, user: user)

      insert(:source_schema,
        source: source,
        bigquery_schema: TestUtils.build_bq_schema(%{"level" => "string"})
      )

      {:ok, view, _html} = conn |> login_user(user) |> live(~p"/sources/#{source.id}/rules")

      render_hook(view, "fsubmit", %{
        "rule" => %{
          "lql_string" => "level:error",
          "sink" => to_string(sink.token),
          "source_id" => to_string(managed.id)
        }
      })

      assert [%{source_id: source_id}] = Rules.list_rules(source)
      assert source_id == source.id
      assert Rules.list_rules(managed) == []
    end
  end

  describe "team member of an admin-owned team" do
    test "cannot mount the rules page for another user's source", %{conn: conn} do
      admin = insert(:user, admin: true)
      team = insert(:team, user: admin)
      team_source = insert(:source, user: admin)
      member = insert(:team_user, team: team)
      foreign = insert(:source, user: insert(:user))

      conn =
        conn
        |> login_user(admin, member)
        |> get(~p"/sources/#{team_source.id}/rules?t=#{team.id}")

      conn = %{conn | request_path: ~p"/sources/#{foreign.id}/rules"}

      assert {%{status: 404}, _call} = catch_exit(live(conn))
    end
  end
end
