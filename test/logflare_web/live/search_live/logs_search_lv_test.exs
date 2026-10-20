defmodule LogflareWeb.Source.SearchLVTest do
  @moduledoc false
  use LogflareWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import ExUnit.CaptureLog

  alias Ecto.Adapters.SQL
  alias GoogleApi.BigQuery.V2.Model.TableSchema, as: TS
  alias GoogleApi.BigQuery.V2.Model.TableFieldSchema, as: TFS
  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.QueryErrorNormalizer
  alias Logflare.Backends.Adaptor.PostgresAdaptor
  alias Logflare.Backends.QueryError
  alias Logflare.Google.BigQuery.SchemaUtils
  alias Logflare.Logs.EventPage
  alias Logflare.Logs.LogEvents
  alias Logflare.Logs.SearchOperation
  alias Logflare.Logs.SearchQueryExecutor
  alias Logflare.Lql.Rules
  alias Logflare.NaturalLanguageLql.AnthropicClient
  alias Logflare.SavedSearches
  alias Logflare.SingleTenant
  alias Logflare.Sources.Source.BigQuery.Schema
  alias Logflare.Sources.Source.BigQuery.SchemaBuilder
  alias Logflare.Utils.Tasks
  alias LogflareWeb.SearchLive.EventPagination
  alias LogflareWeb.Source.SearchLV

  @endpoint LogflareWeb.Endpoint
  @default_querystring "c:count(*) c:group_by(t::minute)"

  defp setup_mocks(_ctx) do
    stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, opts ->
      query = opts[:body].query

      response = %{
        "event_message" => Jason.encode!(%{"message" => "some event message"})
      }

      response =
        if query =~ "user_id" do
          Map.put(response, "user_id", "123")
        else
          response
        end

      {:ok, TestUtils.gen_bq_response(response)}
    end)

    :ok
  end

  defp on_exit_kill_tasks(_ctx) do
    on_exit(fn ->
      # Kill all tasks first
      Tasks.kill_all_tasks()

      # Give processes time to clean up
      Process.sleep(10)

      :ok
    end)

    :ok
  end

  defp setup_anthropic_client(_ctx) do
    stub(AnthropicClient, :configured?, fn -> true end)
    :ok
  end

  # to simulate signed in user.
  defp setup_user_session(%{conn: conn, user: user, plan: plan}) do
    _billing_account = insert(:billing_account, user: user, stripe_plan_id: plan.stripe_id)

    user = user |> Logflare.Repo.preload([:billing_account, :team])
    conn = conn |> login_user(user)

    [conn: conn]
  end

  defp setup_team_user_session(%{conn: conn, user: user, plan: plan, team_user: team_user}) do
    [conn: conn] = setup_user_session(%{conn: conn, user: user, plan: plan})

    [conn: login_user(conn, user, team_user), team: team_user.team]
  end

  defp allow_sandbox(search_executor_pid) do
    SQL.Sandbox.allow(Logflare.Repo, self(), search_executor_pid)
  end

  # do this for all tests
  setup [:setup_mocks, :on_exit_kill_tasks, :setup_anthropic_client]
  setup {TestUtils, :attach_wait_for_render}

  describe "resource switching for team_users" do
    setup %{conn: conn} do
      plan = insert(:plan)
      [user1, user2] = insert_pair(:user)
      _billing_account = insert(:billing_account, user: user1, stripe_plan_id: plan.stripe_id)
      _billing_account = insert(:billing_account, user: user2, stripe_plan_id: plan.stripe_id)
      user1 = user1 |> Logflare.Repo.preload(:billing_account)
      user2 = user2 |> Logflare.Repo.preload(:billing_account)
      team1 = insert(:team, user: user1)
      team2 = insert(:team, user: user2)

      # person is invited to both teams
      email = "test@example.com"
      team_user1 = insert(:team_user, team: team1, email: email)
      team_user2 = insert(:team_user, team: team2, email: email)

      [
        conn: conn,
        user1: user1,
        user2: user2,
        plan: plan,
        team1: team1,
        team2: team2,
        team_user1: team_user1,
        team_user2: team_user2
      ]
    end

    test "invited team user can view source", %{
      conn: conn,
      team1: team1,
      user1: user1,
      team_user1: team_user1,
      team_user2: _team_user2
    } do
      source = insert(:source, user: user1)
      # set session for team_user1
      conn = conn |> login_user(team_user1.team.user, team_user1)
      {:ok, view, _html} = live(conn, ~p"/sources/#{source.id}/search?t=#{team1.id}")
      assert view |> element(".subhead") |> render() =~ source.name
    end

    test "invited team user sees the source's saved searches", %{
      conn: conn,
      team1: team1,
      user1: user1,
      team_user1: team_user1
    } do
      source = insert(:source, user: user1)
      insert(:saved_search, source: source, querystring: "team_saved_query")
      conn = conn |> login_user(team_user1.team.user, team_user1)
      {:ok, view, _html} = live(conn, ~p"/sources/#{source.id}/search?t=#{team1.id}")

      view
      |> element(".subhead a", "saved")
      |> render_click()

      TestUtils.wait_for_render(view, "#logflare-modal #saved-searches-list")

      assert view |> has_element?("#logflare-modal #saved-searches-list", "team_saved_query")
    end

    test "invited team user sees nothing for a source only the team owner can access", %{
      conn: conn,
      team1: team1,
      user1: user1,
      team_user1: team_user1
    } do
      source = insert(:source, user: user1)
      owner_invited_team = insert(:team)
      insert(:team_user, team: owner_invited_team, email: user1.email)
      owner_invited_source = insert(:source, user: owner_invited_team.user)
      insert(:saved_search, source: owner_invited_source, querystring: "owner_invited_query")
      conn = conn |> login_user(team_user1.team.user, team_user1)
      {:ok, view, _html} = live(conn, ~p"/sources/#{source.id}/search?t=#{team1.id}")

      view
      |> element(".subhead a", "saved")
      |> render_click(%{"source-id" => to_string(owner_invited_source.id)})

      TestUtils.wait_for_render(view, "#logflare-modal #saved-searches-empty")

      refute render(view) =~ "owner_invited_query"
    end

    test "invited team user can delete the source's saved searches", %{
      conn: conn,
      team1: team1,
      user1: user1,
      team_user1: team_user1
    } do
      source = insert(:source, user: user1)
      saved_search = insert(:saved_search, source: source, querystring: "team_saved_query")
      conn = conn |> login_user(team_user1.team.user, team_user1)
      {:ok, view, _html} = live(conn, ~p"/sources/#{source.id}/search?t=#{team1.id}")

      view
      |> element(".subhead a", "saved")
      |> render_click()

      TestUtils.wait_for_render(view, "#logflare-modal #saved-searches-list")

      view
      |> with_target("#saved-searches-modal")
      |> render_click("delete_saved_search", %{"id" => saved_search.id})

      refute Logflare.Repo.reload(saved_search).saved_by_user
      refute view |> has_element?("#logflare-modal #saved-searches-list", "team_saved_query")
    end

    test "invited team user cannot delete a saved search only the team owner can access", %{
      conn: conn,
      team1: team1,
      user1: user1,
      team_user1: team_user1
    } do
      source = insert(:source, user: user1)
      owner_invited_team = insert(:team)
      insert(:team_user, team: owner_invited_team, email: user1.email)
      owner_invited_source = insert(:source, user: owner_invited_team.user)
      saved_search = insert(:saved_search, source: owner_invited_source)
      conn = conn |> login_user(team_user1.team.user, team_user1)
      {:ok, view, _html} = live(conn, ~p"/sources/#{source.id}/search?t=#{team1.id}")

      view
      |> element(".subhead a", "saved")
      |> render_click()

      TestUtils.wait_for_render(view, "#logflare-modal #saved-searches-empty")

      view
      |> with_target("#saved-searches-modal")
      |> render_click("delete_saved_search", %{"id" => saved_search.id})

      assert Logflare.Repo.reload(saved_search).saved_by_user
      assert render(view) =~ "You don&#39;t have permission to delete this saved search"
    end

    test "switches team automatically if viewing", %{
      conn: conn,
      team1: team1,
      user1: user1,
      team_user1: team_user1,
      team_user2: team_user2
    } do
      source = insert(:source, user: user1)
      # set session for team_user1
      conn = conn |> login_user(team_user1.team.user, team_user2)
      {:ok, view, _html} = live(conn, ~p"/sources/#{source.id}/search?t=#{team1.id}")
      assert view |> element(".subhead") |> render() =~ source.name
    end

    test "updates team param to source team", %{
      conn: conn,
      team1: team1,
      team2: team2,
      user1: user1,
      team_user2: team_user2
    } do
      source = insert(:source, user: user1)
      conn = conn |> login_user(team_user2.team.user, team_user2)

      assert {:error, {:live_redirect, %{to: path}}} =
               live(conn, ~p"/sources/#{source.id}/search?t=#{team2.id}")

      assert path == ~p"/sources/#{source.id}/search?t=#{team1.id}"
    end

    test "uninvited user cannot view source", %{
      conn: conn,
      team2: team2,
      user1: user1,
      user2: user2,
      team_user1: _team_user1,
      team_user2: _team_user2
    } do
      # other_user = insert(:user)
      # other_team_user = insert(:team_user, team: team_user2.team, email: other_user.email)
      source = insert(:source, user: user1)
      # set session for team_user2
      conn = conn |> login_user(user2)
      assert conn |> get(~p"/sources/#{source.id}/search?t=#{team2.id}") |> html_response(404)
    end

    test "uninvited team user cannot view source", %{
      conn: conn,
      user1: user1,
      user2: _user2,
      team_user1: _team_user1,
      team_user2: _team_user2
    } do
      other_user = insert(:user)
      other_team = insert(:team, user: other_user)
      other_team_user = insert(:team_user, team: other_team)
      source = insert(:source, user: user1)
      # set session for team_user2
      conn = conn |> login_user(other_user, other_team_user)

      assert conn
             |> get(~p"/sources/#{source.id}/search?t=#{other_team.id}")
             |> html_response(404)
    end
  end

  describe "no timezone preference for user" do
    setup do
      user = insert(:user)
      source = insert(:source, user: user)
      plan = insert(:plan)
      [user: user, source: source, plan: plan]
    end

    setup [:setup_user_session]

    test "subheader - default timezone is Etc/UTC", %{conn: conn, source: source} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/sources/#{source.id}/search")

      assert view
             |> element("#results-actions_search_timezone option[selected]")
             |> render() =~ "UTC"
    end

    test "subheader - switch dispalyed timezone with dropdown", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/sources/#{source.id}/search")

      assert view
             |> element(".subhead form#results-actions")
             |> render_change(%{search_timezone: "Asia/Singapore"})

      html = view |> element("#logs-list-container") |> render()

      assert html =~ "+08:00"
    end

    test "subheader - switch displayed timezone with UTC button", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/sources/#{source.id}/search?tz=Singapore")

      assert view |> element(".subhead") |> render() =~ "(+08:00)"

      assert view
             |> element(".subhead form#results-actions button[phx-value-search_timezone]")
             |> render_click()

      TestUtils.retry_assert(fn ->
        assert view |> element("#logs-list-container") |> render() =~ "+00:00"
      end)
    end

    test "subheader - checkbox is checked when loaded timzone matches user preference", %{
      conn: conn,
      user: user,
      source: source
    } do
      {:ok, _user} =
        Logflare.Users.update_user_with_preferences(user, %{
          preferences: %{timezone: "Asia/Singapore"}
        })

      {:ok, view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?querystring=&tailing=F&tz=Asia/Singapore"
        )

      assert view
             |> element(
               ".subhead form#results-actions #results-actions_remember_timezone:checked"
             )

      assert view
             |> element("#results-actions_search_timezone option[selected]")
             |> render() =~ "Asia/Singapore"
    end

    test "subheader - load with timezone in url even if it differs from preference", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?querystring=&tailing%3F=&tz=Singapore"
        )

      assert view |> element(".subhead") |> render() =~ "(+08:00)"
    end
  end

  describe "preference timezone for user" do
    setup do
      user = insert(:user, preferences: build(:user_preferences, timezone: "US/Arizona"))
      source = insert(:source, user: user)
      plan = insert(:plan)
      [user: user, source: source, plan: plan]
    end

    setup [:setup_user_session]

    test "subheader - if no tz, will redirect to preference tz", %{conn: conn, source: source} do
      {:error, {:live_redirect, %{to: to}}} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?querystring=something123&tailing%3F="
        )

      assert to =~ "US%2FArizona"
      assert to =~ "something123"
    end

    test "subheader - if ?tz=, will use param tz", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?querystring=something123&tailing%3F=&tz=Singapore"
        )

      assert view |> element(".subhead") |> render() =~ "(+08:00)"
      assert render(view) =~ "something123"
    end

    test "chart - timezone passed to chart component", %{conn: conn, source: source} do
      {:ok, view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?querystring=something123&tailing%3F=&tz=Singapore"
        )

      assert view
             |> element(~s|div[data-live-react-class="Components.LogEventsChart"]|)
             |> render() =~
               Plug.HTML.html_escape(~s|"display_timezone":"Singapore"|)
    end
  end

  describe "preference timezone for team_user" do
    setup do
      %{user: user} = team = insert(:team)

      team_user =
        insert(:team_user, team: team, preferences: build(:user_preferences, timezone: "NZ"))

      source = insert(:source, user: user)
      plan = insert(:plan)
      [user: user, source: source, plan: plan, team_user: team_user]
    end

    setup [:setup_team_user_session]

    test "subheader - if no tz, will redirect to preference tz", %{
      conn: conn,
      source: source,
      team_user: team_user
    } do
      {:error, {:live_redirect, %{to: to}}} =
        live(
          conn,
          ~p"/sources/#{source.id}/search?t=#{team_user.team_id}&querystring=something123&tailing%3F="
        )

      assert to =~ "tz=NZ"
      assert to =~ "something123"
    end

    test "subheader - if ?tz=, will use param tz", %{
      conn: conn,
      source: source,
      team_user: team_user
    } do
      {:ok, view, _html} =
        live(
          conn,
          ~p"/sources/#{source.id}/search?t=#{team_user.team_id}&querystring=something123&tailing%3F=&tz=Singapore"
        )

      view
      |> TestUtils.wait_for_render("#logs-list-container li[data-event-id]")

      assert view |> element(".subhead") |> render() =~ "(+08:00)"
      assert render(view) =~ "something123"
    end
  end

  describe "search tasks" do
    setup context do
      plan = insert(:plan, name: Map.get(context, :plan_name, "Free"))
      user = insert(:user, billing_enabled: plan.name != "Legacy")

      source_attrs =
        [user: user, bigquery_clustering_fields: "user_id"]
        |> Keyword.merge(Map.get(context, :source_attrs, []))

      source = insert(:source, source_attrs)

      bq_schema =
        Map.get(context, :source_schema, TestUtils.build_bq_schema(%{"user_id" => "some_value"}))

      insert(:source_schema,
        source: source,
        bigquery_schema: bq_schema,
        schema_flat_map: SchemaUtils.bq_schema_to_flat_typemap(bq_schema)
      )

      [user: user, source: source, plan: plan]
    end

    setup [:setup_mocks, :setup_user_session]

    test "saving pins the search for initial naming, then restores normal ordering", %{
      conn: conn,
      source: source,
      plan: plan
    } do
      stub(Logflare.Billing, :get_plan_by_user, fn _user ->
        %{plan | limit_saved_search_limit: 3}
      end)

      first = insert(:saved_search, source: source, name: "Alpha", favorite: true)
      last = insert(:saved_search, source: source, name: "Beta")
      assert length(SavedSearches.Cache.list_by_sources([source.id])) == 2

      {:ok, view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?#{%{querystring: "naming-test", tailing?: false}}"
        )

      refute has_element?(view, "#saved-searches-modal")
      view |> element("#save-search") |> render_click()

      assert has_element?(view, "#logflare-modal .modal-title", "Saved Searches")

      assert %{saved_by_user: true, name: nil, tailing: false} =
               search =
               Logflare.SavedSearches.get_by_qs_source_id(
                 "naming-test #{@default_querystring}",
                 source.id
               )

      TestUtils.wait_for_render(view, "#saved-search-name-#{search.id}")
      assert has_element?(view, "#saved-searches-list > li:first-child#saved-search-#{search.id}")

      assert has_element?(
               view,
               "#saved-searches-list > li:nth-child(2)#saved-search-#{first.id}"
             )

      assert has_element?(view, "#saved-searches-list > li:last-child#saved-search-#{last.id}")
      refute has_element?(view, "#rename-saved-search-#{first.id}")
      refute has_element?(view, "#rename-saved-search-#{last.id}")

      view |> element("#cancel-saved-search-name-#{search.id}") |> render_click()
      send(view.pid, {:search_result, %{aggregates: struct(Logflare.Logs.SearchOperation)}})
      render(view)
      render_async(view)

      refute has_element?(view, "#saved-search-name-#{search.id}")
      assert has_element?(view, "#saved-search-#{search.id} a", "untitled")
      assert has_element?(view, "#saved-searches-list > li:first-child#saved-search-#{first.id}")
      assert has_element?(view, "#saved-searches-list > li:last-child#saved-search-#{search.id}")
      assert %{saved_by_user: true, name: nil} = SavedSearches.get(search.id)

      view |> element("#logflare-modal .phx-modal-close") |> render_click()
      view |> element("#save-search") |> render_click()
      TestUtils.wait_for_render(view, "#saved-search-name-#{search.id}")

      view
      |> form("#rename-saved-search-#{search.id}",
        saved_search: %{name: String.duplicate("e\u0301", 128)}
      )
      |> render_submit()

      assert has_element?(view, "#rename-saved-search-#{search.id}", "should be at most 255")
      assert has_element?(view, "#saved-searches-list > li:first-child#saved-search-#{search.id}")

      view
      |> form("#rename-saved-search-#{search.id}", saved_search: %{name: "Production errors"})
      |> render_submit()

      refute has_element?(view, "#rename-saved-search-#{search.id}")
      assert has_element?(view, "#saved-search-#{search.id} a", "Production errors")
      assert has_element?(view, "#saved-searches-list > li:first-child#saved-search-#{first.id}")
      assert has_element?(view, "#saved-searches-list > li:nth-child(2)#saved-search-#{last.id}")
      assert has_element?(view, "#saved-searches-list > li:last-child#saved-search-#{search.id}")

      refute Enum.any?(SavedSearches.Cache.list_by_sources([source.id]), &(&1.id == search.id))
      send(view.pid, {:search_result, %{aggregates: struct(Logflare.Logs.SearchOperation)}})
      render(view)
      render_async(view)
      assert has_element?(view, "#saved-search-#{search.id} a", "Production errors")
      refute has_element?(view, "#saved-searches-list form")

      view |> element("#edit-saved-search-name-#{search.id}") |> render_click()
      assert has_element?(view, "#saved-search-name-#{search.id}")
      assert has_element?(view, "#saved-searches-list > li:last-child#saved-search-#{search.id}")
      view |> element("#cancel-saved-search-name-#{search.id}") |> render_click()

      assert %{name: "Production errors", tailing: false} =
               Logflare.SavedSearches.get(search.id)

      assert Logflare.SavedSearches.get(search.id).querystring ==
               "naming-test #{@default_querystring}"

      Logflare.ContextCache.bust_keys([{Logflare.SavedSearches, source_id: source.id}])
      view |> element("#logflare-modal .phx-modal-close") |> render_click()
      view |> element(".subhead a", "saved") |> render_click()
      TestUtils.wait_for_render(view, "#saved-search-#{search.id}")
      assert has_element?(view, "#saved-search-#{search.id} a", "Production errors")
      refute has_element?(view, "#saved-searches-list form")

      assert view |> element("#saved-search-#{search.id} a") |> render() =~
               "querystring=naming-test"
    end

    test "the saved search limit does not open the saved searches modal", %{
      conn: conn,
      source: source,
      plan: plan
    } do
      stub(Logflare.Billing, :get_plan_by_user, fn _user ->
        %{plan | limit_saved_search_limit: 0}
      end)

      {:ok, view, _html} =
        live_with_redirect(conn, ~p"/sources/#{source.id}/search?querystring=over-limit")

      view |> element("#save-search") |> render_click()
      refute has_element?(view, "#saved-searches-modal")
      assert render(view) =~ "saved search limit"
      assert Logflare.SavedSearches.list_by_sources([source.id]) == []
    end

    test "subheader - lql docs", %{conn: conn, source: source} do
      {:ok, view, _html} =
        live_with_redirect(conn, ~p"/sources/#{source.id}/search?querystring=something123")

      assert view
             |> element("a", "LQL")
             |> render_click() =~ "Event Message Filtering"
    end

    test "reset button links to the search page", %{conn: conn, source: source} do
      {:ok, view, _html} =
        live_with_redirect(conn, ~p"/sources/#{source.id}/search?querystring=something123")

      [href] =
        view
        |> element("a", "Reset")
        |> render()
        |> Floki.parse_fragment!()
        |> Floki.attribute("href")

      search_path = "/sources/#{source.id}/search"

      assert %URI{path: ^search_path, query: query} = URI.parse(href)

      assert URI.decode_query(query) == %{
               "querystring" => @default_querystring,
               "tailing?" => "true"
             }
    end

    test "subheader - schema modal", %{conn: conn, source: source} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/sources/#{source.id}/search")

      assert view
             |> element(".subhead a", "schema")
             |> render_click() =~ "event_message"
    end

    test "subheader - events", %{conn: conn, source: source} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/sources/#{source.id}/search")

      assert view
             |> element(".subhead a", "events")
             |> render_click()

      view
      |> TestUtils.wait_for_render(".search-query-debug")

      html = render(view)
      assert html =~ "Actual SQL query used when querying for results"

      formatted_sql =
        """
        select
          t0.timestamp
        """
        |> String.trim()

      assert html =~ formatted_sql

      {:error, {:redirect, %{to: dest}}} =
        view
        |> element("a.btn.btn-primary", "Edit as query")
        |> render_click()

      assert dest =~ "/query?q=SELECT"
    end

    test "subheader - aggregeate", %{conn: conn, source: source} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/sources/#{source.id}/search")

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      assert view
             |> element(".subhead a", "aggregate")
             |> render_click()

      view
      |> TestUtils.wait_for_render("#logflare-modal #search-query-debug p")

      html = render(view)

      assert html =~ "Actual SQL query used when querying for results"

      formatted_sql =
        """
        select
          (
            case
        """
        |> String.trim()

      assert html =~ formatted_sql
    end

    test "subheader - saved searches for an admin viewing another user's source", %{
      source: source
    } do
      insert(:saved_search, source: source, querystring: "source_owner_saved_query")
      admin = insert(:user, admin: true)
      conn = build_conn() |> login_user(admin)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/sources/#{source.id}/search")

      view
      |> element(".subhead a", "saved")
      |> render_click()

      TestUtils.wait_for_render(view, "#logflare-modal #saved-searches-list")

      assert view
             |> has_element?("#logflare-modal #saved-searches-list", "source_owner_saved_query")
    end

    test "subheader - saved searches", %{conn: conn, source: source} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/sources/#{source.id}/search")
      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      assert view
             |> element(".subhead a", "saved")
             |> render_click()

      view
      |> TestUtils.wait_for_render("#logflare-modal")

      assert view
             |> has_element?("#logflare-modal #saved-searches-empty")

      named_search = insert(:saved_search, %{source: source, name: "Errors by status"})
      unnamed_search = insert(:saved_search, %{source: source})

      _ =
        Logflare.ContextCache.bust_keys([
          {Logflare.SavedSearches, source_id: named_search.source_id}
        ])

      {:ok, view, _html} = live_with_redirect(conn, ~p"/sources/#{source.id}/search")

      assert view
             |> element(".subhead a", "saved")
             |> render_click()

      view
      |> TestUtils.wait_for_render("#logflare-modal")

      view
      |> TestUtils.wait_for_render("#logflare-modal #saved-searches-list")

      assert view
             |> has_element?("#saved-search-#{named_search.id} a", "Errors by status")

      assert view
             |> has_element?("#saved-search-#{named_search.id} span", named_search.querystring)

      assert view
             |> has_element?("#saved-search-#{unnamed_search.id} a", "untitled")

      assert view
             |> has_element?(
               "#saved-search-#{unnamed_search.id} span",
               unnamed_search.querystring
             )
    end

    test "subheader - saved searches stay listed while new search results refresh them", %{
      conn: conn,
      source: source
    } do
      saved_search = insert(:saved_search, source: source)
      test_pid = self()
      {:ok, hold_refresh} = Agent.start_link(fn -> false end)

      stub(SavedSearches.Cache, :list_saved_searches_by_source, fn source_id ->
        if Agent.get(hold_refresh, & &1) do
          send(test_pid, {:refreshing_saved_searches, self()})

          receive do
            :continue -> :ok
          end
        end

        SavedSearches.list_saved_searches_by_source(source_id)
      end)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/sources/#{source.id}/search")
      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      view |> element(".subhead a", "saved") |> render_click()
      TestUtils.wait_for_render(view, "#logflare-modal #saved-search-#{saved_search.id}")

      Agent.update(hold_refresh, fn _ -> true end)

      aggregates =
        SearchOperation.new(%{
          source: source,
          querystring: "",
          lql_rules: [],
          tailing?: true,
          partition_by: :timestamp,
          type: :aggregates
        })

      send(view.pid, {:search_result, %{aggregates: aggregates}})
      assert_receive {:refreshing_saved_searches, refresh}, 1_000

      assert has_element?(view, "#saved-search-#{saved_search.id}")

      send(refresh, :continue)
    end

    test "ignores a log event modal request with a timestamp that is not a number", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/sources/#{source.id}/search")
      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      render_hook(view, "show_live_modal", %{
        "type" => "component",
        "module-or-template" => "Elixir.LogflareWeb.Search.LogEventViewerComponent",
        "id" => "log_event_viewer",
        "title" => "Log Event",
        "log-event-id" => Ecto.UUID.generate(),
        "log-event-timestamp" => "not-a-number"
      })

      assert has_element?(view, ".subhead")
      refute has_element?(view, ".modal-title")
    end

    test "ignores an event context request with a timestamp past the end of the supported range",
         %{conn: conn, source: source} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/sources/#{source.id}/search")
      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      timestamp = DateTime.to_unix(~U[9999-12-31 00:00:00.000000Z], :microsecond)

      render_hook(view, "show_live_modal", %{
        "type" => "component",
        "module-or-template" => "Elixir.LogflareWeb.SearchLive.EventContextComponent",
        "id" => "log_event_context_viewer",
        "title" => "View Event Context",
        "log-event-id" => Ecto.UUID.generate(),
        "log-event-timestamp" => to_string(timestamp)
      })

      assert has_element?(view, ".subhead")
      refute has_element?(view, ".modal-title")
    end

    test "load page", %{conn: conn, source: source} do
      {:ok, view, html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))
      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      assert html =~ "~/logs/"
      assert html =~ source.name
      assert html =~ "/search"

      view
      |> TestUtils.wait_for_render("#logs-list-container li[data-event-id]")

      html = view |> element("#logs-list-container") |> render()
      assert html =~ "some event message"

      html = render(view)
      assert html =~ "Elapsed since last query"

      assert view
             |> has_element?("#logs-list-container a", "permalink")

      # permalink should have timestamp query parameter
      assert view
             |> element("#logs-list-container a", ~r/permalink/)

      assert view
             |> has_element?("#logs-list-container a[href*='timestamp']", "permalink")

      assert view
             |> has_element?("#logs-list-container a[href*='uuid']", "permalink")

      # includes recommended fields in permalink
      assert view |> element("#logs-list-container a[href]", "permalink") |> render =~
               URI.encode_query(%{"lql" => "user_id:123 c:count(*) c:group_by(t::minute)"})

      # default input values
      assert find_selected_chart_period(html) == "minute"
      assert find_chart_aggregate(html) == "count"

      querystring = find_querystring(html)

      assert querystring =~ "c:count(*) c:group_by(t::minute)"
    end

    @tag plan_name: "Metered"
    test "accepts query and supports feedback", %{conn: conn, source: source} do
      stub(AnthropicClient, :generate, fn prompt ->
        assert prompt =~ "<request>\nerror\n</request>"
        anthropic_response(%{lql: "event_message:error"}, "request-inline-valid-lql")
      end)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      render_change(view, :start_ai_search, %{"querystring" => "error"})
      render_async(view)
      assert_patch(view)

      assert get_view_assigns(view).querystring ==
               ~s|s:user_id@user_id ~"(?i)error" c:count(*) c:group_by(t::minute)|

      refute get_view_assigns(view).tailing?

      TestUtils.retry_assert(fn ->
        assert has_element?(view, "#ai-feedback-menu > button:not([disabled])", "Send feedback")
      end)

      log = capture_log(fn -> render_click(element(view, "#ai-poor-response-feedback")) end)

      assert log =~ ~s(AI Assist feedback: feedback="poor")
      assert log =~ ~s(prompt="error")
      assert log =~ ~s(anthropic_request_id="request-inline-valid-lql")
      assert has_element?(view, "#ai-feedback-menu > button[disabled]", "Feedback sent.")

      render_change(view, :start_search, %{"querystring" => "error"})
      refute has_element?(view, "#ai-feedback-menu")
    end

    @tag plan_name: "Metered"
    test "rejects AI requests over 500 characters", %{conn: conn, source: source} do
      reject(AnthropicClient, :generate, 1)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      render_change(view, :start_ai_search, %{
        "querystring" => String.duplicate("a", 501)
      })

      assert render(view) =~ "Natural-language queries must be 500 characters or fewer."
      refute get_view_assigns(view).ai_assist.loading?
    end

    @tag plan_name: "Metered"
    test "displays AI model errors as flash messages", %{conn: conn, source: source} do
      stub(AnthropicClient, :generate, fn _prompt ->
        anthropic_response(%{kind: "error", error: "unsupported"})
      end)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      render_change(view, :start_ai_search, %{"querystring" => "m.level:"})
      render_async(view)

      assert render(view) =~ "This request needs more detail or cannot be answered"
    end

    @tag plan_name: "Metered"
    test "a manual search cancels an in-flight AI request", %{conn: conn, source: source} do
      parent = self()

      stub(AnthropicClient, :generate, fn _prompt ->
        send(parent, {:ai_request_started, self()})
        Process.sleep(:infinity)
      end)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))
      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      render_change(view, :start_ai_search, %{"querystring" => "find errors"})
      assert_receive {:ai_request_started, ai_pid}
      monitor_ref = Process.monitor(ai_pid)

      render_change(view, :start_ai_search, %{"querystring" => "duplicate request"})
      refute_receive {:ai_request_started, _pid}, 50

      render_change(view, :start_search, %{"querystring" => "warning"})
      assert_patch(view)
      assert_receive {:DOWN, ^monitor_ref, :process, ^ai_pid, {:shutdown, :cancel}}

      assigns = get_view_assigns(view)
      assert assigns.querystring =~ "warning"
      refute assigns.ai_assist.loading?
      refute assigns.ai_assist.feedback
      refute assigns.ai_assist.pending_feedback
      refute render(view) =~ "Natural-language query generation is currently unavailable."
    end

    @tag plan_name: "Metered"
    test "hides AI assist when Anthropic is not configured", %{conn: conn, source: source} do
      stub(AnthropicClient, :configured?, fn -> false end)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      refute has_element?(view, "#ai-search-button")
    end

    for plan_name <- ["Free", "Legacy"] do
      @tag plan_name: plan_name
      test "prompts #{plan_name} users to upgrade while rejecting AI assist", %{
        conn: conn,
        source: source
      } do
        reject(AnthropicClient, :generate, 1)

        {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

        assert has_element?(view, "#ai-search-button[disabled]")
        assert has_element?(view, "#ai-search-upgrade-prompt")

        render_change(view, :start_ai_search, %{"querystring" => "find errors"})

        refute get_view_assigns(view).ai_assist.loading?

        render_change(view, :start_search, %{"querystring" => "warning"})

        assert has_element?(view, "#ai-search-button[disabled]")
        assert has_element?(view, "#ai-search-upgrade-prompt")
      end

      @tag plan_name: plan_name
      test "hides the #{plan_name} upgrade prompt when Anthropic is not configured", %{
        conn: conn,
        source: source
      } do
        stub(AnthropicClient, :configured?, fn -> false end)

        {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

        refute has_element?(view, "#ai-search-button")
        refute has_element?(view, "#ai-search-upgrade-prompt")
      end
    end

    @tag source_attrs: [default_search_lql: "s:m.level"]
    test "appends source default LQL when querystring param is absent", %{
      conn: conn,
      source: source
    } do
      {:ok, view, html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      querystring = find_querystring(html)

      assert querystring =~ "s:m.level"
      assert querystring =~ "c:count(*) c:group_by(t::minute)"
    end

    @tag source_attrs: [default_search_lql: "s:m.level"]
    test "appends source default LQL to an empty querystring", %{
      conn: conn,
      source: source
    } do
      {:ok, view, html} =
        live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id, querystring: ""))

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      querystring = find_querystring(html)

      assert querystring =~ "s:m.level"
      assert querystring =~ "c:count(*) c:group_by(t::minute)"
    end

    @tag source_attrs: [default_search_lql: "s:m.level"]
    test "does not append default LQL to querystring param", %{
      conn: conn,
      source: source
    } do
      {:ok, view, html} =
        live_with_redirect(
          conn,
          Routes.live_path(conn, SearchLV, source.id, querystring: "error")
        )

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      querystring = find_querystring(html)

      assert querystring =~ "error"
      refute querystring =~ "s:m.level"
    end

    @tag source_attrs: [default_search_lql: "s:m.level"]
    test "does not append default LQL when removed from query", %{
      conn: conn,
      source: source
    } do
      {:ok, view, html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      assert find_querystring(html) =~ "s:m.level"

      render_change(view, :start_search, %{
        "querystring" => "c:count(*) c:group_by(t::minute) error"
      })

      html = render(view)
      refute find_querystring(html) =~ "s:m.level"
      assert find_querystring(html) =~ "error"
    end

    test "query field has schema fields and saved searches", %{
      conn: conn,
      source: source
    } do
      query_a = "metadata.level:error"
      query_b = "tags:active"

      insert(:saved_search, source: source, querystring: query_a)
      insert(:saved_search, source: source, querystring: query_b)

      bq_schema =
        TestUtils.build_bq_schema(%{
          "message" => "string",
          "metadata" => %{
            "flags" => [true],
            "store" => %{"zip" => 123}
          }
        })

      schema_flat_map = SchemaUtils.bq_schema_to_flat_typemap(bq_schema)

      source_schema = Logflare.SourceSchemas.get_source_schema_by(source_id: source.id)

      {:ok, _source_schema} =
        Logflare.SourceSchemas.update_source_schema(source_schema, %{
          bigquery_schema: bq_schema,
          schema_flat_map: schema_flat_map
        })

      _ = Logflare.ContextCache.bust_keys([{Logflare.SavedSearches, source_id: source.id}])
      Cachex.clear(Logflare.SourceSchemas.Cache)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))
      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      Ecto.Adapters.SQL.Sandbox.allow(Logflare.Repo, self(), search_executor_pid)

      html =
        view
        |> TestUtils.wait_for_render("#lql-editor-hook")
        |> render()

      {:ok, document} = Floki.parse_document(html)

      [schema_fields_json] =
        document
        |> Floki.find("#lql-editor-hook")
        |> Floki.attribute("data-schema-fields-json")

      [saved_searches_json] =
        document
        |> Floki.find("#lql-editor-hook")
        |> Floki.attribute("data-suggested-searches-json")

      assert {:ok, schema_fields} = Jason.decode(schema_fields_json)
      assert {:ok, saved_searches} = Jason.decode(saved_searches_json)

      assert schema_fields["metadata.flags"] == "list[boolean]"
      assert schema_fields["metadata.store.zip"] == "integer"

      assert query_a in saved_searches
      assert query_b in saved_searches
    end

    test "empty results message", %{conn: conn, source: source} do
      pid = self()

      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, opts ->
        query = opts[:body].query

        if query =~ ~r/COUNT\(|COUNTIF\(/i do
          send(pid, {:agg_query, query})
          {:ok, TestUtils.gen_bq_response([])}
        else
          send(pid, {:event_query, query})
          {:ok, TestUtils.gen_bq_response([])}
        end
      end)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))
      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      view
      |> TestUtils.wait_for_render("#source-logs-search-list")

      assert_receive {:event_query, _query}
      assert_receive {:agg_query, _query}

      TestUtils.retry_assert(fn ->
        html = view |> element("#logs-list-container") |> render()

        assert html =~ "No events matching your query"
        refute html =~ "Extend search"
      end)
    end

    test "extend search button shows when aggregate results have hits", %{
      conn: conn,
      source: source
    } do
      pid = self()

      zero_dt = ~U[2026-01-30 06:46:41Z]
      hits_dt = ~U[2026-01-30 06:47:41Z]

      zero_ts_exp = TestUtils.gen_bq_timestamp(zero_dt)
      hits_ts_exp = TestUtils.gen_bq_timestamp(hits_dt)

      expected_zero_ts =
        zero_dt
        |> DateTime.truncate(:second)
        |> DateTime.to_iso8601()
        |> String.trim_trailing("Z")

      expected_hits_ts =
        hits_dt
        |> DateTime.truncate(:second)
        |> DateTime.to_iso8601()
        |> String.trim_trailing("Z")

      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, opts ->
        query = opts[:body].query

        if query =~ ~r/COUNT\(|COUNTIF\(/i do
          send(pid, {:agg_query, query})
          aggregate_schema = Logflare.TestUtils.build_bq_schema(%{"value" => "INTEGER"})

          rows =
            [
              %{"timestamp" => zero_ts_exp, "value" => 0},
              %{"timestamp" => hits_ts_exp, "value" => 5}
            ]

          {:ok, TestUtils.gen_bq_response(rows, aggregate_schema)}
        else
          send(pid, {:event_query, query})
          {:ok, TestUtils.gen_bq_response([])}
        end
      end)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))
      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      view
      |> TestUtils.wait_for_render("#source-logs-search-list")

      assert_receive {:event_query, _query}
      assert_receive {:agg_query, _query}

      TestUtils.retry_assert(fn ->
        assert view |> element("#logs-list-container") |> render() =~ "Extend search"
      end)

      html = view |> element("#logs-list-container") |> render()

      assert html =~ "No events matching your query"

      {:ok, document} = Floki.parse_document(html)

      assert [link] =
               document
               |> Floki.find("a")
               |> Enum.filter(fn link -> Floki.text(link) =~ "Extend search" end)

      assert Floki.text(document) =~ "t:>=#{expected_hits_ts}"
      refute Floki.text(document) =~ "t:>=#{expected_zero_ts}"

      href =
        link
        |> Floki.attribute("href")
        |> hd()

      uri = URI.parse(href)
      assert uri.path == "/sources/#{source.id}/search"

      query_params = URI.decode_query(uri.query)
      assert query_params["tailing?"] == "false"
      assert query_params["querystring"] =~ "t:>=#{expected_hits_ts}"
    end

    test "page title includes source name", %{conn: conn, source: source} do
      {:ok, _view, html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))
      assert html =~ "<title>#{source.name} | Logflare"
    end

    test "lql filters", %{conn: conn, source: source} do
      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))
      pid = self()
      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      view
      |> TestUtils.wait_for_render("#logs-list-container li[data-event-id]")

      html = view |> element("#logs-list-container") |> render()
      assert html =~ "some event message"

      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, opts ->
        params = opts[:body].queryParameters

        if length(params) > 2 do
          assert Enum.any?(params, fn param -> param.parameterValue.value == "crasher" end)
          assert Enum.any?(params, fn param -> param.parameterValue.value == "error" end)
        end

        send(pid, {:query_request, opts[:body]})
        {:ok, TestUtils.gen_bq_response(%{"event_message" => "some error message"})}
      end)

      render_change(view, :querystring_changed, %{
        "querystring" => "c:count(*) c:group_by(t::minute) error crasher"
      })

      view
      |> TestUtils.wait_for_render("#logs-list-container li[data-event-id]")

      render_change(view, :start_search, %{
        "querystring" => "c:count(*) c:group_by(t::minute) error crasher"
      })

      # wait for async search task to complete
      view
      |> TestUtils.wait_for_render("#logs-list-container li[data-event-id]")

      html = view |> element("#logs-list-container") |> render()

      assert html =~ "some error message"
      refute html =~ "some event message"

      assert_receive {:query_request,
                      %_{jobCreationMode: "JOB_CREATION_OPTIONAL", parameterMode: "POSITIONAL"}}
    end

    test "count distinct aggregation", %{conn: conn, source: source} do
      pid = self()

      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, opts ->
        if opts[:body].query =~ "COUNT(DISTINCT" do
          send(pid, {:ok, :countd})
        end

        {:ok, TestUtils.gen_bq_response(%{"event_message" => "test message"})}
      end)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      render_change(view, :start_search, %{
        "querystring" => "c:countd(event_message) c:group_by(t::hour)"
      })

      TestUtils.retry_assert(fn ->
        html = view |> element("#logs-list-container") |> render()
        assert html =~ "test message"
        assert_receive {:ok, :countd}
      end)
    end

    test "bug: top-level key with nested key filters", %{conn: conn, source: source} do
      # ref https://www.notion.so/supabase/Backend-Search-Error-187112eabd094dcc8042c6952f4f5fac

      GoogleApi.BigQuery.V2.Api.Tables
      |> stub(:bigquery_tables_patch, fn _conn, _proj, _dataset, _table, _opts ->
        {:ok, %GoogleApi.BigQuery.V2.Model.Table{}}
      end)

      le = build(:log_event, metadata: %{"nested" => "something"}, top: "level", source: source)
      :timer.sleep(100)

      sample_counter = :atomics.new(1, signed: false)
      :atomics.put(sample_counter, 1, 1)

      Schema.handle_cast({:update, le, source, sample_counter}, %{
        source_id: source.id,
        source_token: source.token,
        bigquery_project_id: nil,
        bigquery_dataset_id: nil,
        field_count: 3,
        field_count_limit: 500,
        next_update: System.system_time(:millisecond)
      })

      Cachex.clear(Logflare.SourceSchemas.Cache)

      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, opts ->
        query = opts[:body].query |> String.downcase()

        if query =~ "select" and query =~ "nested" do
          assert query =~ "0.top = ?"
          assert query =~ "1.nested = ?"
          {:ok, TestUtils.gen_bq_response(%{"event_message" => "some correct message"})}
        else
          {:ok, TestUtils.gen_bq_response()}
        end
      end)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))
      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      view
      |> TestUtils.wait_for_render("#logs-list-container li[data-event-id]")

      # post-init fetching
      view
      |> TestUtils.wait_for_render("#logs-list-container")

      TestUtils.retry_assert(fn ->
        render_change(view, :start_search, %{
          "querystring" => "m.nested:test top:test"
        })

        view
        |> TestUtils.wait_for_render("#logs-list-container li[data-event-id]")

        html = view |> element("#logs-list-container") |> render()

        assert html =~ "some correct message"
      end)
    end

    test "chart display interval", %{conn: conn, source: source} do
      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, opts ->
        params = opts[:body].queryParameters

        if Enum.any?(params, fn param -> param.parameterValue.value == "MINUTE" end) do
          # truncate by 120 minutes
          assert Enum.any?(params, fn param -> param.parameterValue.value == 120 end)
        end

        {:ok, TestUtils.gen_bq_response()}
      end)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      # post-init fetching
      view
      |> TestUtils.wait_for_render("#logs-list-container li[data-event-id]")

      render_change(view, :start_search, %{
        "querystring" => @default_querystring
      })

      # wait for async search task to complete
      view
      |> TestUtils.wait_for_render("#logs-list-container li[data-event-id]")

      html = view |> element("#logs-list-container") |> render()
      assert html =~ "some event message"
    end

    @tag source_schema:
           TestUtils.build_bq_schema(%{
             "metadata" => %{"method" => "GET", "response_bytes" => 42}
           })
    test "shows aggregate and field-specific errors before running incompatible chart queries", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} =
        live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id, tailing?: false))

      for aggregates <- [
            "c:sum(m.method)",
            "c:avg(m.response_bytes) c:sum(m.method)"
          ] do
        render_change(view, :start_search, %{
          "querystring" =>
            "t:2026-11-04T04:40:00..2026-11-04T04:50:00 #{aggregates} c:group_by(t::minute)"
        })

        assert has_element?(
                 view,
                 ".message [role='alert']",
                 "Chart aggregate 'sum' requires a numeric field, but path 'metadata.method' has type ':string'."
               )

        refute render(view) =~ "Backend error!"
      end
    end

    test "date picker adjusts chart display interval", %{conn: conn, source: source} do
      query = "t:2025-08-01T00:00:00..2025-08-02T00:00:00"

      {:ok, view, _html} =
        live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id, tailing?: false))

      # Increasing the chart period
      assert view
             |> has_element?("#search_chart_period option[selected]", "minute")

      render_change(view, :datetime_update, %{
        "querystring" => query
      })

      assert view
             |> has_element?("#search_chart_period option[selected]", "hour")

      # Reducing the chart period
      render_change(view, :datetime_update, %{
        "querystring" => "t:last@15m"
      })

      assert view
             |> has_element?("#search_chart_period option[selected]", "second")

      # a chart period selected by the user is preserved, and search halted
      render_change(view, :chart_controls_update, %{
        "chart_aggregate" => "count",
        "chart_period" => "day"
      })

      assert view
             |> has_element?(".alert", "Search halted")

      rendered = view |> render()

      assert rendered =~ "t%3Alast%4015minute"
      assert rendered =~ "c%3Acount%28%2A%29"
      assert rendered =~ "c%3Agroup_by%28t%3A%3Asecond%29"
      assert rendered =~ "tailing%3F=false"
      assert rendered =~ "Set chart period to second</a>"
    end

    test "log event links", %{conn: conn, source: source} do
      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok,
         TestUtils.gen_bq_response(%{
           "event_message" => "some modal message",
           "testing" => "modal123",
           "id" => "some-uuid"
         })}
      end)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      # wait for async search task to complete
      view
      |> TestUtils.wait_for_render("#logs-list li[data-event-id] a[href^='/sources']")

      assert view
             |> element("#logs-list li[data-event-id] a[href^='/sources']", "permalink")
             |> render() =~ ~r/timestamp=\d{4}-\d{2}-\d{2}/

      link =
        view
        |> element(
          "#logs-list li[data-event-id] a[phx-value-log-event-id='some-uuid']",
          "view"
        )
        |> render()

      assert link =~ ~r/phx-value-log-event-timestamp="\d+/
    end

    @tag source_schema:
           %TS{
             fields: [
               %TFS{
                 name: "metadata",
                 type: "RECORD",
                 mode: "REPEATED",
                 fields: [
                   %TFS{name: "deployment_time", type: "TIMESTAMP", mode: "NULLABLE"},
                   %TFS{name: "release_time", type: "TIMESTAMP", mode: "NULLABLE"}
                 ]
               }
             ]
           }
           |> then(&SchemaBuilder.build_table_schema(%{"user_id" => "string"}, &1))
    test "log event selected fields", %{conn: conn, source: source} do
      response_schema =
        TestUtils.build_bq_schema(%{
          "event_message" => "string",
          "testing" => "string",
          "user_id" => "string",
          "id" => "string"
        })

      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok,
         TestUtils.gen_bq_response(
           %{
             "event_message" => "some event message",
             "testing" => "modal123",
             "user_id" => "user-abc-123",
             "id" => "some-uuid"
           },
           response_schema
         )}
      end)

      {:ok, view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?#{%{querystring: "s:user.id"}}"
        )

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      view
      |> TestUtils.wait_for_render("#logs-list")

      assert view |> element("#logs-list-container") |> render() =~
               "some event message"

      html = view |> element("#logs-list-container #log-some-uuid-selected-fields") |> render()
      assert html =~ "id"
      assert html =~ "user-abc-123"
    end

    test "log event modal", %{conn: conn, user: user} do
      schema =
        %TS{
          fields: [
            %TFS{name: "deployment_time", type: "TIMESTAMP", mode: "NULLABLE"}
          ]
        }
        |> then(
          &SchemaBuilder.build_table_schema(%{"query" => "string", "testing" => "string"}, &1)
        )

      response_schema =
        %TS{
          fields: [
            %TFS{name: "deployment_time", type: "TIMESTAMP"}
          ]
        }
        |> then(
          &SchemaBuilder.build_table_schema(%{"query" => "string", "testing" => "string"}, &1)
        )

      respone_body = %{
        "event_message" => "some modal message",
        "testing" => "modal123",
        "query" => "SELECT\\n1",
        "deployment_time" => TestUtils.gen_bq_timestamp(~U[2026-04-27 04:22:46.765189Z]),
        "id" => "some-uuid"
      }

      {:ok, _user} =
        Logflare.Users.update_user_with_preferences(user, %{
          preferences: %{timezone: "Australia/Brisbane"}
        })

      source = insert(:source, user: user)

      insert(:source_schema,
        source: source,
        bigquery_schema: schema
      )

      Cachex.clear(Logflare.SourceSchemas.Cache)

      # TODO: use expect, remove UDFs creation query
      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response(respone_body, response_schema)}
      end)

      {:ok, view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?#{%{querystring: "testing:modal123", tz: "Australia/Brisbane"}}"
        )

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      # wait for async search task to complete
      view
      |> TestUtils.wait_for_render("li[data-event-id] a[phx-value-log-event-id='some-uuid']")

      pid = self()

      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, opts ->
        query = opts[:body].query
        send(pid, {:query, query})

        {:ok, TestUtils.gen_bq_response(respone_body, response_schema)}
      end)

      TestUtils.retry_assert(fn ->
        view
        |> element("li[data-event-id] a[phx-value-log-event-id='some-uuid']", "view")
        |> render_click()
      end)

      TestUtils.retry_assert(fn ->
        html = render(view)

        assert html
               |> Floki.parse_document!()
               |> Floki.find("#metadata-raw-json-code")
               |> Floki.text() =~ "SELECT\\\\n1"

        assert html =~ "Raw JSON"
        assert html =~ "modal123"
        assert html =~ "some modal message"
        assert html =~ "SELECT\n1"
        assert html =~ "deployment_time"
        assert html =~ "1777263766765189"
        assert html =~ "2026-04-27 14:22:46"
        assert html =~ ~s(title="2026-04-27T04:22:46Z")
      end)

      assert_receive {:query, query}
      # filter on the field name
      assert query =~ ~r"..\.testing"
    end

    test "log event modal - inspect link", %{conn: conn, user: user} do
      schema = TestUtils.build_bq_schema(%{"testing" => "string"})
      source = insert(:source, user: user)
      insert(:source_schema, source: source, bigquery_schema: schema)

      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok,
         TestUtils.gen_bq_response(%{
           "event_message" => "some modal message",
           "testing" => "modal123",
           "id" => "some-uuid"
         })}
      end)

      {:ok, view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?#{%{querystring: "testing:modal123"}}"
        )

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      view
      |> TestUtils.wait_for_render("li[data-event-id] a[phx-value-log-event-id='some-uuid']")

      view
      |> element("li[data-event-id] a[phx-value-log-event-id='some-uuid']", "view")
      |> render_click()

      TestUtils.retry_assert(fn ->
        assert render(view) =~ "inspect"
      end)

      view
      |> element("#log-event-viewer a", "inspect")
      |> render_click()

      to = assert_patch(view)

      assert to =~ ~r|^/sources/#{source.id}/search\?querystring=|
      assert to =~ "tailing%3F=false"
      refute has_element?(view, "#log-event-viewer")
    end

    test "log event modal - quick filter button appends filter to search", %{
      conn: conn,
      source: source
    } do
      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok,
         TestUtils.gen_bq_response(%{
           "event_message" => "quick filter test",
           "user_id" => "abc-123",
           "id" => "qf-uuid"
         })}
      end)

      {:ok, view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?#{%{querystring: ~s|user_id:~\"abc\"|, tz: "Africa/Lagos"}}"
        )

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      Ecto.Adapters.SQL.Sandbox.allow(Logflare.Repo, self(), search_executor_pid)

      view
      |> TestUtils.wait_for_render("#logs-list-container li[data-event-id]")

      view
      |> element("li[data-event-id] a[phx-value-log-event-id='qf-uuid']", "view")
      |> render_click()

      TestUtils.retry_assert(fn ->
        html = render(view)
        assert html =~ "quick filter test"
        assert html =~ ~s|title="Append to query"|
      end)

      view
      |> element(~s|#log-event-tree-qf-uuid--user_id a[title="Append to query"]|)
      |> render_click()

      to = assert_patch(view)
      querystring = find_querystring(render(view))

      assert querystring =~ ~s|user_id:~"abc"|
      assert querystring =~ ~s|user_id:"abc-123"|

      %URI{query: query} = URI.parse(to)

      assert %{"tailing?" => "false", "tz" => "Africa/Lagos"} =
               query |> URI.decode_query() |> Map.take(["tailing?", "tz"])
    end

    test "log event modal stops loading after errors", %{
      conn: conn,
      source: source
    } do
      for failure <- [:database_unavailable, :exit, :not_found] do
        stub(LogEvents, :get_event_with_fallback, fn _token, _id, _opts ->
          case failure do
            :exit -> exit(:shutdown)
            reason -> {:error, reason}
          end
        end)

        {:ok, view, _html} =
          live_with_redirect(conn, ~p"/sources/#{source.id}/search")

        %{executor_pid: search_executor_pid} = get_view_assigns(view)
        allow_sandbox(search_executor_pid)

        TestUtils.wait_for_render(view, "#logs-list-container li[data-event-id]")

        view
        |> element("#logs-list-container a[phx-value-log-event-id]", "view")
        |> render_click()

        render_async(view)

        title =
          if failure == :not_found,
            do: "Log Event Not Found",
            else: "Unable to Load Log Event"

        TestUtils.retry_assert(fn ->
          assert has_element?(view, "#logflare-modal h4", title)
          refute has_element?(view, "#logflare-modal #shared-loader")
        end)

        GenServer.stop(view.pid)
      end
    end

    test "log event modal - loading from cache", %{conn: conn, user: user} do
      schema = TestUtils.build_bq_schema(%{"testing" => "string"})
      source = insert(:source, user: user)
      insert(:source_schema, source: source, bigquery_schema: schema)

      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok,
         TestUtils.gen_bq_response(%{
           "event_message" => "some modal message",
           "testing" => "modal123",
           "id" => "some-uuid"
         })}
      end)

      {:ok, view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?#{%{querystring: ""}}"
        )

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      # Wait for search to complete
      view
      |> TestUtils.wait_for_render("li[data-event-id] a[phx-value-log-event-id='some-uuid']")

      # First render builds a LogEvent and caches it
      view
      |> element("li[data-event-id] a[phx-value-log-event-id='some-uuid']", "view")
      |> render_click()

      # wait for cache to populate
      view
      |> TestUtils.wait_for_render("#logflare-modal")

      # Second render loads the LogEvent from cache
      assert view
             |> element("li[data-event-id] a[phx-value-log-event-id='some-uuid']", "view")
             |> render_click()
    end

    test "shows flash error for malformed query", %{conn: conn, source: source} do
      for {query, expected_error} <- [
            {"t:20022", "Error while parsing timestamp filter"},
            {"t:2026-11-04T04:50:00..2026-11-04T04:40:00",
             "Timestamp range start must be before or equal to its end"}
          ] do
        assert {:ok, view, _html} =
                 live_with_redirect(
                   conn,
                   Routes.live_path(conn, SearchLV, source,
                     querystring: query,
                     tailing?: false
                   )
                 )

        assert has_element?(view, ".message [role='alert']", expected_error)
      end
    end

    test "dismisses a flash message with its close button", %{conn: conn, source: source} do
      {:ok, view, _html} =
        live_with_redirect(
          conn,
          Routes.live_path(conn, SearchLV, source, querystring: "t:20022", tailing?: false)
        )

      assert has_element?(view, ".message [role='alert']", "Error while parsing timestamp filter")

      view
      |> element(".message a[phx-click='close']")
      |> render_click()

      refute has_element?(view, ".message [role='alert']")
    end

    test "ignores a close event with an unknown flash key without creating an atom", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} =
        live_with_redirect(
          conn,
          Routes.live_path(conn, SearchLV, source, querystring: "t:20022", tailing?: false)
        )

      key = "unknown_flash_#{System.unique_integer([:positive])}"

      view
      |> element(".message a[phx-click='close']")
      |> render_click(%{"flash_key" => key})

      assert has_element?(view, ".message [role='alert']", "Error while parsing timestamp filter")
      assert_raise ArgumentError, fn -> String.to_existing_atom(key) end
    end

    test "keeps the flash message on a close event without a usable flash key", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} =
        live_with_redirect(
          conn,
          Routes.live_path(conn, SearchLV, source, querystring: "t:20022", tailing?: false)
        )

      for params <- [%{}, %{"flash_key" => ""}, %{"flash_key" => 123}] do
        view
        |> with_target(".message")
        |> render_click("close", params)

        assert has_element?(
                 view,
                 ".message [role='alert']",
                 "Error while parsing timestamp filter"
               )
      end
    end

    test "jump buttons shift the timestamp range backwards and forwards", %{
      conn: conn,
      source: source
    } do
      for {direction, expected_range} <- [
            {"backwards", "t:2026-11-04T04:{35..40}:00"},
            {"forwards", "t:2026-11-04T04:{45..50}:00"}
          ] do
        {:ok, view, _html} =
          live_with_redirect(
            conn,
            ~p"/sources/#{source.id}/search?#{%{querystring: "t:2026-11-04T04:{40..45}:00", tailing?: false, tz: "Etc/UTC"}}"
          )

        view
        |> element("a[phx-click='#{direction}']")
        |> render_click()

        %URI{query: query} = view |> assert_patch() |> URI.parse()

        assert %{"querystring" => querystring} = URI.decode_query(query)
        assert expected_range in String.split(querystring)
      end
    end

    test "shows flash error for query exceeding processed bytes limit", %{
      conn: conn,
      source: source
    } do
      assert {:ok, view, _html} =
               live_with_redirect(
                 conn,
                 Routes.live_path(conn, SearchLV, source, querystring: "t:20022")
               )

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      message =
        "Query exceeded limit for bytes billed: 2000000000. 20004857600 or higher required."

      send_query_error(
        view,
        backend: BigQueryAdaptor,
        raw_error: %{
          "message" => message,
          "reason" => "billingTierLimitExceeded"
        }
      )

      assert render(view) =~
               "Query halted: total bytes processed for this query is expected to be greater than 2 GB"
    end

    test "shows user-facing error for backend missing field errors", %{
      conn: conn,
      source: source
    } do
      assert {:ok, view, _html} =
               live_with_redirect(
                 conn,
                 Routes.live_path(conn, SearchLV, source, querystring: "t:20022")
               )

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      message = "Unrecognized name: notthere at [1:8]"

      send_query_error(
        view,
        backend: BigQueryAdaptor,
        raw_error: %{"message" => message}
      )

      assert render(view) =~
               "Query halted: Field &quot;notthere&quot; does not exist."
    end

    test "shows user-facing error for BigQuery nested missing field errors", %{
      conn: conn,
      source: source
    } do
      assert {:ok, view, _html} =
               live_with_redirect(
                 conn,
                 Routes.live_path(conn, SearchLV, source, querystring: "t:20022")
               )

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      message = "Field name nonexistent does not exist in STRUCT<level STRING> at [1:42]"

      send_query_error(
        view,
        backend: BigQueryAdaptor,
        raw_error: %{"message" => message}
      )

      assert render(view) =~
               "Query halted: Field &quot;nonexistent&quot; does not exist."
    end

    test "shows user-facing error for ClickHouse missing field errors", %{
      conn: conn,
      source: source
    } do
      assert {:ok, view, _html} =
               live_with_redirect(
                 conn,
                 Routes.live_path(conn, SearchLV, source, querystring: "t:20022")
               )

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      message =
        "Code: 47. DB::Exception: Unknown expression identifier `notthere` in scope SELECT notthere. (UNKNOWN_IDENTIFIER) (version 26.2.19.43 (official build))\n"

      error = QueryErrorNormalizer.normalize(%Ch.Error{code: 47, message: message})
      send(view.pid, {:search_error, %{error: error}})

      assert render(view) =~
               "Query halted: Field &quot;notthere&quot; does not exist."
    end

    test "shows user-facing error for Postgres missing field errors", %{
      conn: conn,
      source: source
    } do
      assert {:ok, view, _html} =
               live_with_redirect(
                 conn,
                 Routes.live_path(conn, SearchLV, source, querystring: "t:20022")
               )

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      send_query_error(
        view,
        backend: PostgresAdaptor,
        raw_error: %Postgrex.Error{message: ~s|column "notthere" does not exist|}
      )

      assert render(view) =~
               "Query halted: Field &quot;notthere&quot; does not exist."
    end

    test "shows timeout specific error for query timeouts", %{
      conn: conn,
      source: source
    } do
      assert {:ok, view, _html} =
               live_with_redirect(
                 conn,
                 Routes.live_path(conn, SearchLV, source, querystring: "t:20022")
               )

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      message = "Job execution was cancelled: Job timed out"

      send_query_error(
        view,
        kind: :timeout,
        backend: BigQueryAdaptor,
        raw_error: %{
          "code" => 499,
          "errors" => [%{"domain" => "global", "message" => message, "reason" => "stopped"}],
          "message" => message,
          "status" => "CANCELLED"
        }
      )

      html = render(view)

      assert html =~ "Query timed out:"
      assert html =~ "restricting the timestamp range"
      assert html =~ "adding more filtering"
      refute html =~ "Query halted:"
      refute html =~ "Backend error!"
    end

    test "shows generic backend error for unclassified query errors", %{
      conn: conn,
      source: source
    } do
      assert {:ok, view, _html} =
               live_with_redirect(
                 conn,
                 Routes.live_path(conn, SearchLV, source, querystring: "t:20022")
               )

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      send_query_error(
        view,
        backend: BigQueryAdaptor,
        raw_error: %RuntimeError{message: "raw backend syntax error"},
        description: nil
      )

      assert render(view) =~
               "Backend error! Retry your query. Please contact support if this continues."
    end

    test "redirected for non-owner user", %{conn: conn, source: source} do
      non_owner_user = insert(:user)
      non_owner_team = insert(:team, user: non_owner_user)

      conn =
        conn
        |> login_user(non_owner_user)
        |> get(Routes.live_path(conn, SearchLV, source, t: non_owner_team.id))

      assert html_response(conn, 404) =~ "not found"
    end

    test "redirected for anonymous user", %{conn: conn, source: source} do
      conn =
        conn
        |> Map.update!(:private, &Map.drop(&1, [:plug_session]))
        |> Plug.Test.init_test_session(%{})
        |> assign(:user, nil)
        |> get(Routes.live_path(conn, SearchLV, source))

      assert Phoenix.Flash.get(conn.assigns.flash, :error) =~ "must be logged in"
      assert html_response(conn, 302)
      assert redirected_to(conn) == "/auth/login"
    end

    test "stop/start live search", %{conn: conn, source: source} do
      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source))
      %{executor_pid: search_executor_pid} = view |> get_view_assigns()
      allow_sandbox(search_executor_pid)

      # post-init fetching
      view
      |> TestUtils.wait_for_render("#logs-list-container li[data-event-id]")

      assert get_view_assigns(view).tailing?
      render_click(view, "soft_pause", %{})

      # Allow database access after pause click which might trigger a new search
      %{executor_pid: search_executor_pid} = view |> get_view_assigns()
      allow_sandbox(search_executor_pid)

      refute get_view_assigns(view).tailing?

      render_click(view, "soft_play", %{})

      # Allow database access after play click which might trigger a new search
      %{executor_pid: search_executor_pid} = view |> get_view_assigns()
      allow_sandbox(search_executor_pid)

      assert get_view_assigns(view).tailing?
    end

    test "opening a log event pauses a live search", %{conn: conn, source: source} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/sources/#{source.id}/search")

      view |> TestUtils.wait_for_render("#logs-list li:first-of-type a")
      assert get_view_assigns(view).tailing?

      view
      |> element("#logs-list li:first-of-type a", "view")
      |> render_click()

      refute get_view_assigns(view).tailing?

      render_click(view, "close_log_event_modal", %{})

      assert get_view_assigns(view).tailing?
    end

    test "closing context does not resume a paused search", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/sources/#{source.id}/search")

      view |> TestUtils.wait_for_render("#logs-list li[data-event-id] a")
      assert get_view_assigns(view).tailing?

      render_click(view, "soft_pause", %{})
      refute get_view_assigns(view).tailing?

      render_click(view, "open_log_event_modal", %{})

      render_click(view, "close_log_event_modal", %{})

      refute get_view_assigns(view).tailing?
    end

    test "closing context resumes a search that was live", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/sources/#{source.id}/search")

      view |> TestUtils.wait_for_render("#logs-list li[data-event-id] a")
      assert get_view_assigns(view).tailing?

      render_click(view, "open_log_event_modal", %{})

      refute get_view_assigns(view).tailing?

      render_click(view, "close_log_event_modal", %{})

      assert get_view_assigns(view).tailing?
    end

    test "datetime_update", %{conn: conn, source: source} do
      {:ok, view, _html} =
        live_with_redirect(conn, Routes.live_path(conn, SearchLV, source, querystring: "error"))

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      # post-init fetching
      view
      |> TestUtils.wait_for_render("#logs-list-container")

      render_change(view, "datetime_update", %{"querystring" => "t:last@2h"})

      assert get_view_assigns(view).querystring =~ "t:last@2hour"
      assert get_view_assigns(view).querystring =~ "error"

      render_change(view, "datetime_update", %{
        "querystring" => "t:2020-04-20T00:{01..02}:00",
        "period" => "second"
      })

      assert get_view_assigns(view).querystring =~ "error"
      assert get_view_assigns(view).querystring =~ "t:2020-04-20T00:{01..02}:00"
    end

    test "a fresh load with a querystring scrolls to the bottom once the results render", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} =
        live_with_redirect(
          conn,
          Routes.live_path(conn, SearchLV, source, querystring: "error", tailing?: false)
        )

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      assert_push_event(view, "scroll-to-bottom", %{}, 5_000)
    end

    test "start_search scrolls to the bottom once the results render", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} =
        live_with_redirect(conn, Routes.live_path(conn, SearchLV, source, querystring: "error"))

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      view
      |> TestUtils.wait_for_render("#logs-list-container")

      render_change(view, "start_search", %{"querystring" => "error again"})

      assert_push_event(view, "scroll-to-bottom", %{}, 5_000)
    end

    test "datetime_update scrolls to the bottom once the results render", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} =
        live_with_redirect(conn, Routes.live_path(conn, SearchLV, source, querystring: "error"))

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      view
      |> TestUtils.wait_for_render("#logs-list-container")

      assert_push_event(view, "scroll-to-bottom", %{}, 5_000)

      render_change(view, "datetime_update", %{"querystring" => "t:last@2h"})

      assert_push_event(view, "scroll-to-bottom", %{}, 5_000)
    end
  end

  describe "create from query" do
    setup do
      %{user: user} = team = insert(:team)

      team_user =
        insert(:team_user, team: team, preferences: build(:user_preferences, timezone: "NZ"))

      source = insert(:source, user: user)
      plan = insert(:plan)
      [user: user, source: source, plan: plan, team_user: team_user]
    end

    setup [:setup_team_user_session]

    test "create new query from search", %{conn: conn, source: source, team_user: team_user} do
      {:ok, view, _html} =
        live(
          conn,
          ~p"/sources/#{source.id}/search?t=#{team_user.team_id}&querystring=something123&tailing%3F=&tz=Etc/UTC"
        )

      # Wait until search has executed
      view
      |> TestUtils.wait_for_render("#create-menu button:not([disabled])")

      view
      |> element(~s|a[phx-value-resource="query"]|, "From search")
      |> render_click()

      {redirect_path, _flash} = assert_redirect(view)
      assert redirect_path =~ "/query?q=SELECT"

      %{"q" => query} = URI.new!(redirect_path) |> Map.get(:query) |> URI.decode_query()

      assert query =~ "something123"
      assert query =~ source.name
      assert query =~ "LIMIT 100"
    end

    test "create new alert, endpoint from search", %{
      conn: conn,
      source: source,
      team_user: team_user
    } do
      ["alert", "endpoint"]
      |> Enum.each(fn resource ->
        {:ok, view, _html} =
          live(
            conn,
            ~p"/sources/#{source.id}/search?t=#{team_user.team_id}&querystring=something123&tailing%3F=&tz=Etc/UTC"
          )

        view
        |> TestUtils.wait_for_render("#create-menu button:not([disabled])")

        view
        |> element(~s|a[phx-value-resource="#{resource}"]|, "From search")
        |> render_click()

        {redirect_path, _flash} = assert_redirect(view)
        assert redirect_path =~ "/#{resource}s/new"

        %{"query" => query, "name" => name} =
          URI.new!(redirect_path) |> Map.get(:query) |> URI.decode_query()

        assert query =~ "SELECT t0.timestamp, t0.id, t0.event_message FROM `#{source.name}`"
        assert query =~ "something123"
        assert query =~ source.name
        assert query =~ "LIMIT 100"
        assert name == source.name
      end)
    end

    test "create new query from chart query", %{conn: conn, source: source, team_user: team_user} do
      {:ok, view, _html} =
        live(
          conn,
          ~p"/sources/#{source.id}/search?t=#{team_user.team_id}&querystring=something123&tailing%3F=&tz=Etc/UTC"
        )

      view
      |> TestUtils.wait_for_render("#create-menu button:not([disabled])")

      view
      |> element(~s|a[phx-value-resource="query"]|, "From chart")
      |> render_click()

      {redirect_path, _flash} = assert_redirect(view)
      %{"q" => query} = URI.new!(redirect_path) |> Map.get(:query) |> URI.decode_query()

      assert query =~ "SELECT (case\nwhen 'MINUTE' = 'DAY'"
      assert query =~ "something123"
      assert query =~ source.name
    end

    test "create new alert, endpoint from chart", %{
      conn: conn,
      source: source,
      team_user: team_user
    } do
      ["alert", "endpoint"]
      |> Enum.each(fn resource ->
        {:ok, view, _html} =
          live(
            conn,
            ~p"/sources/#{source.id}/search?t=#{team_user.team_id}&querystring=something123&tailing%3F=&tz=Etc/UTC"
          )

        view
        |> TestUtils.wait_for_render("#create-menu button:not([disabled])")

        view
        |> element(~s|a[phx-value-resource="#{resource}"]|, "From chart")
        |> render_click()

        {redirect_path, _flash} = assert_redirect(view)
        assert redirect_path =~ "/#{resource}s/new"

        %{"query" => query, "name" => name} =
          URI.new!(redirect_path) |> Map.get(:query) |> URI.decode_query()

        assert query =~ "SELECT (case\nwhen 'MINUTE' = 'DAY'"
        assert query =~ "something123"
        assert query =~ source.name
        assert name == source.name
      end)
    end
  end

  describe "single tenant searching" do
    TestUtils.setup_single_tenant(seed_user: true)

    setup do
      user = SingleTenant.get_default_user()
      source = insert(:source, user: user)
      plan = SingleTenant.get_default_plan()
      [user: user, source: source, plan: plan]
    end

    setup [:setup_user_session]

    test "run a query", %{conn: conn, source: source} do
      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn conn, _proj_id, opts ->
        # use separate connection pool
        assert {Tesla.Adapter.Finch, :call,
                [[name: Logflare.FinchQuery, receive_timeout: _, request_timeout: _]]} =
                 conn.adapter

        query = opts[:body].query |> String.downcase()

        if query =~ "strpos(t0.event_message, ?" do
          {:ok,
           TestUtils.gen_bq_response(%{
             "event_message" => "some correct message",
             "level" => "warning"
           })}
        else
          {:ok, TestUtils.gen_bq_response()}
        end
      end)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      %{executor_pid: search_executor_pid} = view |> get_view_assigns()
      allow_sandbox(search_executor_pid)

      # post-init fetching

      render_change(view, :start_search, %{
        "querystring" => "somestring"
      })

      TestUtils.retry_assert(fn ->
        html = view |> element("#logs-list-container") |> render()

        assert html =~ "some correct message"
        assert html =~ ~s|class="log-level-warning">warning|
      end)
    end
  end

  describe "search tasks with postgres backend" do
    TestUtils.setup_single_tenant(seed_user: true, backend_type: :postgres)

    setup do
      start_supervised!(Logflare.SystemMetricsSup)

      user = SingleTenant.get_default_user()
      source = insert(:source, user: user)
      plan = SingleTenant.get_default_plan()

      matching_message = "postgres-live-search-match-#{System.unique_integer([:positive])}"
      non_matching_message = "postgres-live-search-miss-#{System.unique_integer([:positive])}"

      bq_schema = TestUtils.build_bq_schema(%{"event_message" => matching_message})
      insert(:source_schema, source: source, bigquery_schema: bq_schema)

      assert :ok = Backends.ensure_source_sup_started(source)

      assert {:ok, 2} =
               Backends.ingest_logs(
                 [
                   %{"event_message" => matching_message},
                   %{"event_message" => non_matching_message}
                 ],
                 source
               )

      %{
        user: user,
        source: source,
        plan: plan,
        matching_message: matching_message,
        non_matching_message: non_matching_message
      }
    end

    setup [:setup_user_session]

    test "run a search against postgres backend", %{
      conn: conn,
      source: source,
      matching_message: matching_message,
      non_matching_message: non_matching_message
    } do
      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      render_change(view, :start_search, %{
        "querystring" => matching_message
      })

      view
      |> TestUtils.wait_for_render("#logs-list-container li[data-event-id]")

      assert view |> element("#logs-list-container") |> render() =~ matching_message
      refute view |> element("#logs-list-container") |> render() =~ non_matching_message
    end

    test "offers AI feedback when a generated search fails", %{
      conn: conn,
      source: source
    } do
      stub(AnthropicClient, :generate, fn _prompt ->
        anthropic_response(%{lql: ~s(event_message:~"[")})
      end)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))
      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      render_change(view, :start_ai_search, %{"querystring" => "find malformed regex"})
      render_async(view)

      TestUtils.retry_assert(fn ->
        assigns = get_view_assigns(view)
        refute assigns.ai_assist.loading?
        assert assigns.ai_assist.feedback.natural_language_request == "find malformed regex"
        refute assigns.ai_assist.pending_feedback
        assert has_element?(view, "#ai-feedback-menu")
      end)
    end

    test "tailing inserts a late event at its timestamp position", %{
      conn: conn,
      source: source
    } do
      timestamp_a = DateTime.utc_now() |> DateTime.to_unix(:microsecond)
      timestamp_b = timestamp_a + 1
      timestamp_c = timestamp_a + 2
      message_prefix = "postgres-tail-order-#{System.unique_integer([:positive])}"

      event_a =
        build(:log_event,
          source: source,
          id: "ordered-event-a",
          timestamp: timestamp_a,
          message: "#{message_prefix} A"
        )

      event_b =
        build(:log_event,
          source: source,
          id: "ordered-event-b",
          timestamp: timestamp_b,
          message: "#{message_prefix} B"
        )

      event_c =
        build(:log_event,
          source: source,
          id: "ordered-event-c",
          timestamp: timestamp_c,
          message: "#{message_prefix} C"
        )

      assert {:ok, 2} = Backends.ingest_logs([event_c, event_a], source)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      render_change(view, :start_search, %{"querystring" => message_prefix})

      view
      |> TestUtils.wait_for_render("#log-events-ordered-event-a-#{timestamp_a}")

      assert log_event_ids(view) ==
               [
                 "log-events-ordered-event-c-#{timestamp_c}",
                 "log-events-ordered-event-a-#{timestamp_a}"
               ]

      assert {:ok, 1} = Backends.ingest_logs([event_b], source)

      send(view.pid, :schedule_tail_search)

      view
      |> TestUtils.wait_for_render("#log-events-ordered-event-b-#{timestamp_b}")

      assert log_event_ids(view) ==
               [
                 "log-events-ordered-event-c-#{timestamp_c}",
                 "log-events-ordered-event-b-#{timestamp_b}",
                 "log-events-ordered-event-a-#{timestamp_a}"
               ]
    end

    test "changing timezone immediately clears displayed search results", %{
      conn: conn,
      source: source,
      matching_message: matching_message
    } do
      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      render_change(view, :start_search, %{"querystring" => matching_message})

      assert view
             |> TestUtils.wait_for_render("#logs-list > li[data-event-id]")
             |> has_element?("#logs-list > li[data-event-id]", matching_message)

      html =
        view
        |> element("#results-actions")
        |> render_change(%{search_timezone: "Singapore"})

      assert html
             |> Floki.parse_document!()
             |> Floki.find("#logs-list > li[data-event-id]")
             |> Enum.empty?()
    end
  end

  describe "event pagination with bigquery backend" do
    setup do
      user = insert(:user)
      source = insert(:source, user: user)
      plan = insert(:plan)
      insert(:source_schema, source: source)

      [user: user, source: source, plan: plan]
    end

    setup [:setup_user_session]

    test "the top button loads an older page", %{conn: conn, source: source} do
      test_pid = self()
      now = DateTime.utc_now()

      row = fn label, seconds_ago ->
        %{
          "event_message" => label,
          "timestamp" => TestUtils.gen_bq_timestamp(DateTime.add(now, -seconds_ago, :second)),
          "id" => Ecto.UUID.generate()
        }
      end

      newer = for i <- 1..101, do: row.("newer-#{i}", i)
      older = for i <- 1..100, do: row.("older-#{i}", 300 + i)

      Mimic.stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj, opts ->
        query = opts[:body].query
        send(test_pid, {:bq_query, query})

        rows = if query =~ "TIMESTAMP_MICROS", do: older, else: newer

        {:ok, TestUtils.gen_bq_response(rows)}
      end)

      range_start = DateTime.add(now, -200, :second) |> DateTime.to_unix()
      range_end = DateTime.add(now, 10, :second) |> DateTime.to_unix()
      querystring = "t:#{range_start}..#{range_end} c:count(*) c:group_by(t::second)"

      {:ok, view, _html} =
        live_with_redirect(
          conn,
          Routes.live_path(conn, SearchLV, source.id, querystring: querystring, tailing?: false)
        )

      %{executor_pid: executor_pid} = get_view_assigns(view)
      allow_sandbox(executor_pid)

      TestUtils.wait_for_render(view, "#logs-list > li[data-event-id]")

      assert length(log_event_ids(view)) == 100
      assert has_element?(view, "#load-more-events-top:not([disabled])")

      drain_bq_queries()

      view
      |> element("#load-more-events-top")
      |> render_click()

      queries = collect_bq_queries()

      assert Enum.any?(queries, &(&1 =~ "TIMESTAMP_MICROS")),
             "the previous page query never ran, saw: #{inspect(queries)}"

      TestUtils.retry_assert(fn ->
        assert length(log_event_ids(view)) == 200
      end)
    end
  end

  describe "event pagination with postgres backend" do
    TestUtils.setup_single_tenant(seed_user: true, backend_type: :postgres)

    setup do
      start_supervised!(Logflare.SystemMetricsSup)

      user = SingleTenant.get_default_user()
      source = insert(:source, user: user)
      plan = SingleTenant.get_default_plan()
      insert(:source_schema, source: source)

      assert :ok = Backends.ensure_source_sup_started(source)

      message_prefix = "postgres-pagination-#{System.unique_integer([:positive])}"

      first_timestamp =
        DateTime.utc_now()
        |> DateTime.add(-1_000, :second)
        |> DateTime.truncate(:second)
        |> DateTime.to_unix(:microsecond)

      events =
        Enum.map(1..103, fn sequence ->
          build(:log_event,
            source: source,
            id: "#{message_prefix}-#{sequence}",
            timestamp: first_timestamp + sequence * 2_000_000,
            message: "#{message_prefix} #{sequence}"
          )
        end)

      assert {:ok, 103} = Backends.ingest_logs(events, source)
      assert :ok = TestUtils.wait_for_postgres_events(source, user, message_prefix, 103)

      range_start = div(Enum.at(events, 1).body["timestamp"], 1_000_000) - 1
      range_end = div(Enum.at(events, 101).body["timestamp"], 1_000_000) + 1
      querystring = "#{message_prefix} t:#{range_start}..#{range_end}"

      %{
        events: events,
        message_prefix: message_prefix,
        plan: plan,
        querystring: querystring,
        source: source,
        user: user
      }
    end

    setup [:setup_user_session]

    test "load next page starts after newest fetched event and updates the URL range",
         %{
           conn: conn,
           events: events,
           message_prefix: message_prefix,
           querystring: querystring,
           source: source,
           user: user
         } do
      newest_fetched_event = Enum.at(events, 101)
      view = open_pagination_search(conn, source, querystring, newest_fetched_event)

      initial_ids = events |> Enum.slice(2, 100) |> log_event_dom_ids()
      assert visible_log_event_ids(view) == initial_ids

      late_event =
        build(:log_event,
          source: source,
          id: "#{message_prefix}-late",
          timestamp: newest_fetched_event.body["timestamp"] + 500_000,
          message: "#{message_prefix} late"
        )

      backend = Backends.get_default_backend(user)
      assert {:ok, 1} = PostgresAdaptor.insert_log_events(source, backend, [late_event])

      before_range = current_timestamp_range(view)

      view
      |> element("#load-more-events-bottom")
      |> render_click()

      assert_timestamp_range_patch(view, source, querystring, :next, before_range)

      view
      |> TestUtils.wait_for_render(log_event_selector(List.last(events)))

      expected_ids =
        events
        |> Enum.slice(2, 101)
        |> Kernel.++([late_event])
        |> Enum.sort_by(& &1.body["timestamp"])
        |> log_event_dom_ids()

      assert visible_log_event_ids(view) == expected_ids
    end

    test "loading the previous page prepends older rows and updates the URL range", %{
      conn: conn,
      events: events,
      querystring: querystring,
      source: source
    } do
      view = open_pagination_search(conn, source, querystring, Enum.at(events, 101))

      initial_ids = events |> Enum.slice(2, 100) |> log_event_dom_ids()
      assert visible_log_event_ids(view) == initial_ids

      assert_push_event(view, "scroll-to-bottom", %{}, 5_000)

      before_range = current_timestamp_range(view)

      view
      |> element("#load-more-events-top")
      |> render_click()

      refute_push_event(view, "scroll-to-bottom", %{})

      assert_timestamp_range_patch(view, source, querystring, :previous, before_range)

      view
      |> TestUtils.wait_for_render(log_event_selector(List.first(events)))

      expected_ids = events |> Enum.take(102) |> log_event_dom_ids()
      assert visible_log_event_ids(view) == expected_ids

      refute_push_event(view, "scroll-to-event", %{})
    end

    test "every page request moves the range by the same window", %{
      conn: conn,
      events: events,
      message_prefix: message_prefix,
      source: source
    } do
      range_start = div(Enum.at(events, 1).body["timestamp"], 1_000_000) - 1
      range_end = div(Enum.at(events, 99).body["timestamp"], 1_000_000) + 1
      querystring = "#{message_prefix} t:#{range_start}..#{range_end}"
      window = range_end - range_start
      label = EventPagination.label(window, "+")

      view = open_pagination_search(conn, source, querystring, Enum.at(events, 99))

      assert view |> element("#load-more-events-bottom") |> render() =~ label

      %{max: max_before} = current_timestamp_range(view)
      %{max: max_after_first} = click_and_wait_for_range(view, "#load-more-events-bottom")
      %{max: max_after_second} = click_and_wait_for_range(view, "#load-more-events-bottom")

      assert NaiveDateTime.diff(max_after_first, max_before) == window
      assert NaiveDateTime.diff(max_after_second, max_after_first) == window
      assert view |> element("#load-more-events-bottom") |> render() =~ label
    end

    test "a next page does not extend the range past now", %{
      conn: conn,
      events: events,
      message_prefix: message_prefix,
      source: source
    } do
      range_start = div(Enum.at(events, 1).body["timestamp"], 1_000_000) - 1
      range_end = DateTime.to_unix(DateTime.utc_now())
      querystring = "#{message_prefix} t:#{range_start}..#{range_end}"

      view = open_pagination_search(conn, source, querystring, Enum.at(events, 99))

      view
      |> element("#load-more-events-bottom")
      |> render_click()

      assert_patch(view)

      TestUtils.retry_assert(fn ->
        %{max: max} = current_timestamp_range(view)
        assert NaiveDateTime.compare(max, NaiveDateTime.utc_now()) != :gt
      end)
    end

    test "paging from an open range keeps the user's bound", %{
      conn: conn,
      events: events,
      message_prefix: message_prefix,
      source: source
    } do
      lower_bound =
        Enum.at(events, 1).body["timestamp"]
        |> DateTime.from_unix!(:microsecond)
        |> DateTime.truncate(:second)
        |> DateTime.to_naive()

      querystring = "#{message_prefix} t:>#{NaiveDateTime.to_iso8601(lower_bound)}"

      view = open_pagination_search(conn, source, querystring, Enum.at(events, 102))

      assert %{min: ^lower_bound, max: nil} =
               view
               |> get_view_assigns()
               |> Map.fetch!(:lql_rules)
               |> Rules.timestamp_filter_bounds()

      view
      |> element("#load-more-events-top")
      |> render_click()

      assert_patch(view)

      TestUtils.retry_assert(fn ->
        assert %{min: min, max: max} = current_timestamp_range(view)
        assert NaiveDateTime.compare(min, lower_bound) == :lt
        assert NaiveDateTime.diff(lower_bound, min) < 3_600
        assert NaiveDateTime.compare(max, lower_bound) == :gt
      end)
    end

    test "paging from an implied range writes the search timezone's wall clock", %{
      conn: conn,
      events: events,
      message_prefix: message_prefix,
      source: source
    } do
      timezone = "America/Los_Angeles"
      querystring = "#{message_prefix} c:count(*) c:group_by(t::minute)"

      view =
        open_pagination_search(conn, source, querystring, Enum.at(events, 102), tz: timezone)

      view
      |> element("#load-more-events-top")
      |> render_click()

      assert_patch(view)

      local_now = timezone |> DateTime.now!() |> DateTime.to_naive()

      TestUtils.retry_assert(fn ->
        assert %{max: max} = current_timestamp_range(view)
        assert abs(NaiveDateTime.diff(max, local_now)) < 120
      end)
    end

    test "a page result that no request waits for is dropped", %{
      conn: conn,
      events: events,
      querystring: querystring,
      source: source
    } do
      view = open_pagination_search(conn, source, querystring, Enum.at(events, 101))

      initial_ids = events |> Enum.slice(2, 100) |> log_event_dom_ids()
      initial_querystring = get_view_assigns(view).querystring

      stale_event = List.first(events)
      cursor = %{id: stale_event.id, timestamp: stale_event.body["timestamp"]}

      stale_page = %EventPage{
        rows: [stale_event],
        request: %{intent: :previous, cursor: cursor, window_seconds: 60},
        cursor: cursor
      }

      send(view.pid, {:search_result, %{event_page: stale_page}})
      render(view)

      assert visible_log_event_ids(view) == initial_ids
      assert get_view_assigns(view).querystring == initial_querystring
    end

    test "an invalid search stops the spinner of a page request in flight", %{
      conn: conn,
      events: events,
      querystring: querystring,
      source: source
    } do
      view = open_pagination_search(conn, source, querystring, Enum.at(events, 101))

      stub(SearchQueryExecutor, :query, fn _pid, _params, _intent, _cursor, _window -> :ok end)

      view
      |> element("#load-more-events-top")
      |> render_click()

      assert view |> element("#load-more-events-top") |> render() =~ "Loading"
      assert has_element?(view, "#load-more-events-bottom[disabled]")

      render_change(view, "start_search", %{"querystring" => "timestamp:>20"})

      refute view |> element("#load-more-events-top") |> render() =~ "Loading"
    end

    test "paging from an implied range writes an explicit one into the query", %{
      conn: conn,
      events: events,
      message_prefix: message_prefix,
      source: source
    } do
      querystring = "#{message_prefix} c:count(*) c:group_by(t::minute)"

      view = open_pagination_search(conn, source, querystring, Enum.at(events, 102))

      refute Rules.effective_timestamp_range(get_view_assigns(view).lql_rules)
      assert has_element?(view, "#load-more-events-top:not([disabled])")

      assert_push_event(view, "scroll-to-bottom", %{}, 5_000)

      view
      |> element("#load-more-events-top")
      |> render_click()

      assert_patch(view)

      TestUtils.retry_assert(fn ->
        assigns = get_view_assigns(view)
        assert %{min: _, max: _} = Rules.effective_timestamp_range(assigns.lql_rules)
        assert assigns.querystring =~ "t:20"
      end)
    end

    test "the top button shows for a single-page range and loads older events from outside it",
         %{conn: conn, events: events, message_prefix: message_prefix, source: source} do
      range_start = div(Enum.at(events, 3).body["timestamp"], 1_000_000) - 1
      range_end = div(Enum.at(events, 101).body["timestamp"], 1_000_000) + 1
      querystring = "#{message_prefix} t:#{range_start}..#{range_end}"

      view = open_pagination_search(conn, source, querystring, Enum.at(events, 101))

      assert visible_log_event_ids(view) == events |> Enum.slice(3, 99) |> log_event_dom_ids()
      assert has_element?(view, "#load-more-events-top:not([disabled])")

      before_range = current_timestamp_range(view)

      view
      |> element("#load-more-events-top")
      |> render_click()

      assert_timestamp_range_patch(view, source, querystring, :previous, before_range)

      view
      |> TestUtils.wait_for_render(log_event_selector(List.first(events)))

      assert visible_log_event_ids(view) == events |> Enum.take(102) |> log_event_dom_ids()

      assert has_element?(view, "#load-more-events-top:not([disabled])")
    end

    test "the bottom button shows for a single-page range that ends in the past and loads newer events",
         %{conn: conn, events: events, message_prefix: message_prefix, source: source} do
      range_start = div(Enum.at(events, 1).body["timestamp"], 1_000_000) - 1
      range_end = div(Enum.at(events, 99).body["timestamp"], 1_000_000) + 1
      querystring = "#{message_prefix} t:#{range_start}..#{range_end}"

      view = open_pagination_search(conn, source, querystring, Enum.at(events, 99))

      assert visible_log_event_ids(view) == events |> Enum.slice(1, 99) |> log_event_dom_ids()
      assert has_element?(view, "#load-more-events-bottom:not([disabled])")

      before_range = current_timestamp_range(view)

      view
      |> element("#load-more-events-bottom")
      |> render_click()

      assert_timestamp_range_patch(view, source, querystring, :next, before_range)

      view
      |> TestUtils.wait_for_render(log_event_selector(List.last(events)))

      assert visible_log_event_ids(view) == events |> Enum.drop(1) |> log_event_dom_ids()
      assert has_element?(view, "#load-more-events-bottom:not([disabled])")
    end

    test "the previous button stays available after a short page", %{
      conn: conn,
      events: events,
      querystring: querystring,
      source: source
    } do
      view = open_pagination_search(conn, source, querystring, Enum.at(events, 101))

      assert has_element?(view, "#load-more-events-top:not([disabled])")

      view
      |> element("#load-more-events-top")
      |> render_click()

      view
      |> TestUtils.wait_for_render(log_event_selector(List.first(events)))

      assert has_element?(view, "#load-more-events-top:not([disabled])")
    end

    test "pagination buttons are hidden while tailing", %{
      conn: conn,
      events: events,
      message_prefix: message_prefix,
      source: source
    } do
      view =
        open_pagination_search(conn, source, message_prefix, List.last(events), tailing?: true)

      assert has_element?(view, "div.tw-hidden > #load-more-events-top[disabled]")
      assert has_element?(view, "div.tw-hidden > #load-more-events-bottom[disabled]")

      render_click(view, "soft_pause", %{})

      assert has_element?(view, "#load-more-events-top:not([disabled])")
    end

    test "a page request still works after a soft pause, play and pause", %{
      conn: conn,
      events: events,
      message_prefix: message_prefix,
      source: source,
      user: user
    } do
      view =
        open_pagination_search(conn, source, message_prefix, List.last(events), tailing?: true)

      render_click(view, "soft_pause", %{})

      fresh_event =
        build(:log_event,
          source: source,
          id: "#{message_prefix}-fresh",
          timestamp: DateTime.to_unix(DateTime.utc_now(), :microsecond),
          message: "#{message_prefix} fresh"
        )

      assert {:ok, 1} = Backends.ingest_logs([fresh_event], source)
      assert :ok = TestUtils.wait_for_postgres_events(source, user, message_prefix, 104)

      render_click(view, "soft_play", %{})

      TestUtils.retry_assert(fn ->
        assert get_view_assigns(view).pagination_cursors.next
      end)

      render_click(view, "soft_pause", %{})

      assert has_element?(view, "#load-more-events-bottom:not([disabled])")
      assert get_view_assigns(view).event_pagination.window_seconds

      view
      |> element("#load-more-events-bottom")
      |> render_click()

      assert_patch(view, 5_000)
    end
  end

  describe "single tenant postgres shorthand timestamp search" do
    TestUtils.setup_single_tenant(seed_user: true, backend_type: :postgres)

    setup do
      start_supervised!(Logflare.SystemMetricsSup)

      user = SingleTenant.get_default_user()
      source = insert(:source, user: user)
      plan = SingleTenant.get_default_plan()

      insert(:source_schema,
        source: source,
        bigquery_schema: TestUtils.build_bq_schema(%{"event_message" => "test"})
      )

      %{user: user, source: source, plan: plan}
    end

    setup [:setup_user_session]

    test "shorthand timestamp filters are not shifted by search timezone", %{
      conn: conn,
      source: source
    } do
      now = DateTime.utc_now()
      today_start = DateTime.new!(DateTime.to_date(now), ~T[00:00:00], "Etc/UTC")
      one_second_ago = DateTime.add(now, -1, :second)
      included_for_today = Enum.max([one_second_ago, today_start], DateTime)
      seconds_since_today_start = DateTime.diff(now, today_start, :second)

      yesterday_start = DateTime.add(today_start, -1, :day)
      yesterday_end = DateTime.add(today_start, -1, :second)

      included_for_yesterday =
        DateTime.add(
          yesterday_start,
          div(DateTime.diff(yesterday_end, yesterday_start, :second), 2),
          :second
        )

      today_chart_period =
        cond do
          seconds_since_today_start <= 1_000 -> :second
          div(seconds_since_today_start, 60) <= 1_000 -> :minute
          true -> :hour
        end

      cases = [
        {"t:last@5m", :second, {DateTime.add(now, -1, :minute), DateTime.add(now, 30, :second)}},
        {"t:this@day", today_chart_period,
         {included_for_today, DateTime.add(today_start, -1, :minute)}},
        {"t:yesterday", :hour, {included_for_yesterday, now}}
      ]

      cases =
        Enum.map(cases, fn {querystring, chart_period, {included_timestamp, excluded_timestamp}} ->
          matching_message = "included-#{System.unique_integer([:positive])}"
          non_matching_message = "excluded-#{System.unique_integer([:positive])}"

          assert {:ok, 2} =
                   Backends.ingest_logs(
                     [
                       %{
                         "event_message" => matching_message,
                         "timestamp" => DateTime.to_iso8601(included_timestamp)
                       },
                       %{
                         "event_message" => non_matching_message,
                         "timestamp" => DateTime.to_iso8601(excluded_timestamp)
                       }
                     ],
                     source
                   )

          {querystring, chart_period, matching_message, non_matching_message}
        end)

      Enum.each(["UTC", "Singapore"], fn timezone ->
        {:ok, view, _html} =
          live_with_redirect(
            conn,
            Routes.live_path(conn, SearchLV, source.id,
              tailing?: false,
              tz: timezone
            )
          )

        %{executor_pid: search_executor_pid} = get_view_assigns(view)
        allow_sandbox(search_executor_pid)

        Enum.each(cases, fn {querystring, chart_period, matching_message, non_matching_message} ->
          TestUtils.retry_assert(fn ->
            prev_completed_at = get_view_assigns(view)[:last_query_completed_at]

            render_change(view, :start_search, %{
              "querystring" => "#{querystring} c:count(*) c:group_by(t::#{chart_period})"
            })

            assert :ok = wait_for_search_completed(view, prev_completed_at)

            html = view |> element("#logs-list-container") |> render()

            assert html =~ matching_message
            refute html =~ non_matching_message
          end)
        end)
      end)
    end
  end

  describe "source suggestion fields handling" do
    setup do
      user = insert(:user)
      source = insert(:source, user: user, suggested_keys: "event_message")
      source_without_suggestion = insert(:source, user: user)
      plan = insert(:plan)

      %{
        user: user,
        source: source,
        plan: plan,
        source_without_suggestion: source_without_suggestion
      }
    end

    setup [:setup_user_session]

    test "on source with suggestion fields, creates flash with link to force query", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      view
      |> TestUtils.wait_for_render("#logs-list-container")

      view
      |> render_change(:start_search, %{
        "querystring" => @default_querystring
      })

      flash = view |> element(".message .alert") |> render()
      assert flash =~ "Query does not include suggested keys"
      assert flash =~ "event_message"
      assert flash =~ "Click to force query"
      assert flash =~ "force=true"
    end

    test "on source with suggestion fields, does not create a flash when query includes field", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      view
      |> TestUtils.wait_for_render("#logs-list-container")

      view
      |> render_change(:start_search, %{
        "querystring" => "c:count(*) c:group_by(t::minute) message"
      })

      refute view |> element(".message .alert") |> has_element?()
    end

    test "on source without suggestion fields, does not create a flash", %{
      conn: conn,
      source_without_suggestion: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      view
      |> TestUtils.wait_for_render("#logs-list-container li[data-event-id]")

      assert view
             |> render_change(:start_search, %{
               "querystring" => "c:count(*) c:group_by(t::minute) message"
             })
             |> Floki.parse_document!()
             |> Floki.find("div[role=alert]>span")
             |> Enum.empty?()
    end
  end

  describe "source suggestion required fields" do
    setup do
      plan = insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user, suggested_keys: "metadata.level!")
      %{user: user, plan: plan, source: source}
    end

    setup [:setup_user_session]

    test "on source with suggestion fields, creates flash with link to force query", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      view
      |> TestUtils.wait_for_render("#logs-list-container")

      view
      |> render_change(:start_search, %{
        "querystring" => @default_querystring
      })

      flash = view |> element(".message .alert") |> render()
      assert flash =~ "Query does not include required keys"
      assert flash =~ "metadata.level"
      refute flash =~ "Click to force query"
      refute flash =~ "force=true"
    end

    test "on source with required fields, does not create a flash when query includes field", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      view
      |> TestUtils.wait_for_render("#logs-list-container")

      view
      |> render_change(:start_search, %{
        "querystring" => "c:count(*) c:group_by(t::minute) metadata.level:error"
      })

      refute view |> element(".message .alert", "required") |> has_element?()
    end
  end

  describe "recommended field inputs" do
    setup do
      plan = insert(:plan)
      user = insert(:user)

      source =
        insert(:source,
          user: user,
          suggested_keys: "metadata.level!,m.user_id",
          bigquery_clustering_fields: "session_id"
        )

      source_without_recommendations = insert(:source, user: user)

      %{
        user: user,
        plan: plan,
        source: source,
        source_without_recommendations: source_without_recommendations
      }
    end

    setup [:setup_user_session]

    test "renders inputs for suggested and cluster fields", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      assert has_element?(view, "label", "session_id")
      assert has_element?(view, "label", "metadata.level")
      assert has_element?(view, "label", "m.user_id")
      assert has_element?(view, ".required-field-indicator", "required")
    end

    test "does not render inputs when no fields are configured", %{
      conn: conn,
      source_without_recommendations: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      refute has_element?(view, "input[id^='search-field-']")
    end

    # Search initiated from SourceController.show
    test "search with field params are appended", %{conn: conn, source: source} do
      query_params = [
        {"fields[metadata.level]", "error"},
        {"fields[metadata.user_id]", "123"},
        {"fields[event_message]", "api-timeout"},
        {"fields[metadata.request_id]", ""},
        querystring: "c:count(*) c:group_by(t::minute)"
      ]

      path = ~p"/sources/#{source.id}/search?#{query_params}"

      {:error, {:live_redirect, %{to: to}}} =
        live_with_redirect(conn, path)

      refute to =~ "fields%5B"

      {:ok, view, _html} = live(conn, to)

      qs = render(view) |> find_querystring()

      assert qs =~ "api-timeout"
      assert qs =~ "m.level:error"
      assert qs =~ "m.user_id:123"
      refute qs =~ "m.request_id:"
    end

    test "start_search upserts filters by path and ignores empty fields", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      render_change(view, :start_search, %{
        "querystring" => "event_message:timeout c:count(*) c:group_by(t::minute)",
        "fields" => %{
          "event_message" => "api-timeout",
          "metadata.request_id" => ""
        }
      })

      qs = render(view) |> find_querystring()

      assert qs =~ "api-timeout"
      refute qs =~ "event_message:timeout"
      refute qs =~ "m.request_id:"
    end

    test "start_search trims whitespace from field values", %{conn: conn, user: user} do
      source = insert(:source, user: user, suggested_keys: "metadata.level!,m.user_id")

      insert(:source_schema,
        source: source,
        bigquery_schema:
          TestUtils.build_bq_schema(%{"metadata" => %{"level" => "error", "user_id" => "123"}})
      )

      Cachex.clear(Logflare.SourceSchemas.Cache)

      {:ok, view, _html} = live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id))

      %{executor_pid: search_executor_pid} = get_view_assigns(view)
      allow_sandbox(search_executor_pid)

      render_change(view, :start_search, %{
        "querystring" => "c:count(*) c:group_by(t::minute)",
        "fields" => %{
          "metadata.level" => "  error  ",
          "metadata.user_id" => "\t123\n",
          "metadata.request_id" => "   "
        }
      })

      qs = render(view) |> find_querystring()

      assert qs =~ "m.level:error"
      assert qs =~ "m.user_id:123"
      refute qs =~ "m.request_id:"
    end

    # Search initiated from SourceController.show
    test "search with field params are trimmed", %{conn: conn, source: source} do
      query_params = [
        {"fields[metadata.level]", " error "},
        {"fields[metadata.user_id]", "\t123\n"},
        {"fields[metadata.request_id]", "   "},
        querystring: "c:count(*) c:group_by(t::minute)"
      ]

      path = ~p"/sources/#{source.id}/search?#{query_params}"

      {:error, {:live_redirect, %{to: to}}} = live_with_redirect(conn, path)

      {:ok, view, _html} = live(conn, to)

      qs = render(view) |> find_querystring()

      assert qs =~ "m.level:error"
      assert qs =~ "m.user_id:123"
      refute qs =~ "m.request_id:"
    end
  end

  describe "source disable tailing" do
    setup do
      user = insert(:user)
      source = insert(:source, user: user, disable_tailing: true)
      plan = insert(:plan)

      %{
        user: user,
        source: source,
        plan: plan
      }
    end

    setup [:setup_user_session]

    test "on source load, do not auto-tail", %{
      conn: conn,
      source: source
    } do
      # only two query runs each, one for logs list, one for chart
      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 4, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response()}
      end)

      {:ok, view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?querystring=something123&tailing%3F=true"
        )

      refute get_view_assigns(view).tailing?

      view
      |> TestUtils.wait_for_render("#logs-list-container")

      assert render_click(view, "soft_play", %{}) =~ "disabled for this source"

      view
      |> render_change(:start_search, %{
        "querystring" => "c:count(*) c:group_by(t::minute) message"
      })

      refute get_view_assigns(view).tailing?

      view
      |> TestUtils.wait_for_render("#logs-list-container")
    end
  end

  describe "timezone dropdown behavior" do
    setup do
      user = insert(:user, %{preferences: %{timezone: "Singapore"}})
      source = insert(:source, user: user)
      plan = insert(:plan)
      [user: user, source: source, plan: plan]
    end

    setup [:setup_user_session]

    test "when remember is checked timezone is set in user preferences",
         %{
           conn: conn,
           user: user,
           source: source
         } do
      {:ok, view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?querystring=something123&tailing%3F=&tz=Singapore"
        )

      view
      |> element("#results-actions")
      |> render_change(%{
        search_timezone: "Europe/London",
        remember_timezone: "true"
      })

      assert view
             |> has_element?("#results-actions_search_timezone :checked", "Europe/London")

      assert Logflare.Repo.reload!(user).preferences.timezone == "Europe/London"
    end

    test "remember checkbox is hidden when search_timezone is same as user's timezone", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?querystring=something123&tailing%3F=&tz=Singapore"
        )

      assert view
             |> element("#results-actions")
             |> render_change(%{timezone: "Singapore"})

      html = render(view)

      # Checkbox should be hidden when display_timezone == user's timezone
      refute html =~ "name=\"remember_timezone\""
      refute html =~ "Remember"
    end

    test "when search_timezone is different to user's timezone, show checkbox", %{
      conn: conn,
      user: user,
      source: source
    } do
      {:ok, view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?querystring=something123&tailing%3F=&tz=Singapore"
        )

      assert user.preferences.timezone == "Singapore"

      assert view
             |> element("#results-actions")
             |> render_change(%{search_timezone: "America/New_York"})

      html = render(view)

      assert html =~ "name=\"remember_timezone\""
      assert html =~ "Remember"
    end

    test "bug: switching tz should not result in query getting cleared", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?querystring=something123&tailing%3F=&tz=Singapore"
        )

      # switch to arizona
      assert view
             |> element("#results-actions")
             |> render_change(%{search_timezone: "US/Arizona"})

      to = assert_patch(view)

      assert to =~ "something123"
      assert to =~ "US%2FArizona"

      # don't follow_redirect because we alter cookies (for team users), load the redireted url directly
      {:ok, view, _html} = live(conn, to)

      assert render(view) =~ "something123"
      assert view |> element(".subhead") |> render() =~ "(-07:00)"
    end
  end

  describe "bigquery reservation search" do
    setup do
      plan = insert(:plan)
      [plan: plan]
    end

    test "when bigquery reservation search is not set, do not set reservation option", ctx do
      user = insert(:user, bigquery_reservation_search: nil)
      %{conn: conn} = setup_user_session(Map.put(ctx, :user, user)) |> Map.new()
      source = insert(:source, user: user)
      pid = self()

      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, opts ->
        reservation = opts[:body].reservation
        send(pid, {:reservation, reservation})

        {:ok,
         TestUtils.gen_bq_response(%{
           "event_message" => "some modal message",
           "testing" => "modal123",
           "id" => "some-uuid"
         })}
      end)

      {:ok, _view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?querystring=something123&tailing%3F=false"
        )

      assert_receive {:reservation, nil}
    end

    test "when bigquery reservation search is set, set job option to reservation", ctx do
      user =
        insert(:user, bigquery_reservation_search: "projects/1234567890/reservations/1234567890")

      %{conn: conn} = setup_user_session(Map.put(ctx, :user, user)) |> Map.new()

      source = insert(:source, user: user)
      pid = self()

      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, opts ->
        reservation = opts[:body].reservation
        send(pid, {:reservation, reservation})

        {:ok,
         TestUtils.gen_bq_response(%{
           "event_message" => "some modal message",
           "testing" => "modal123",
           "id" => "some-uuid"
         })}
      end)

      {:ok, _view, _html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source.id}/search?querystring=something123&tailing%3F=false"
        )

      assert_receive {:reservation, reservation}
      assert reservation == user.bigquery_reservation_search
    end
  end

  describe "team query param preservation in search page" do
    setup [:on_exit_kill_tasks, :setup_mocks]

    setup %{conn: conn} do
      plan = insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user)
      team = insert(:team, user: user)
      team_user = insert(:team_user, team: team, email: user.email)

      _billing_account = insert(:billing_account, user: user, stripe_plan_id: plan.stripe_id)
      user = user |> Logflare.Repo.preload(:billing_account)
      conn = login_user(conn, user, team_user)

      [team: team, team_user: team_user, conn: conn, source: source, user: user, plan: plan]
    end

    test "search page links preserve team param", %{
      conn: conn,
      source: source,
      team_user: team_user
    } do
      {:ok, _view, html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source}/search?querystring=test&tailing%3F=false"
        )

      for path <- ["sources/#{source.id}"] do
        assert html =~ ~r/#{path}[^"<]*t=#{team_user.team_id}/
      end
    end

    test "search page assigns team context and preserves it in links", %{
      conn: conn,
      source: source,
      team_user: team_user
    } do
      {:ok, view, html} =
        live_with_redirect(
          conn,
          ~p"/sources/#{source}/search?querystring=test&tailing%3F=false"
        )

      assert html =~ source.name
      assert view |> has_element?(~s|a[href="/sources/#{source.id}?t=#{team_user.team_id}"]|)
    end
  end

  defp send_query_error(view, attrs) do
    attrs = Keyword.put_new(attrs, :kind, :invalid_query)
    error = struct!(QueryError, attrs)

    send(view.pid, {:search_error, %{error: error}})
  end

  defp wait_for_search_completed(view, prev_completed_at, timeout \\ 5_000) do
    deadline = System.monotonic_time(:millisecond) + timeout
    wait_for_search_completed_until(view, prev_completed_at, deadline)
  end

  defp wait_for_search_completed_until(view, prev_completed_at, deadline) do
    if search_completed?(view, prev_completed_at) do
      :ok
    else
      remaining = deadline - System.monotonic_time(:millisecond)

      if remaining <= 0 do
        :timeout
      else
        receive do
          {:wait_for_render, %{last_query_completed_at: completed_at}}
          when completed_at != prev_completed_at and not is_nil(completed_at) ->
            :ok

          {:wait_for_render, _assigns} ->
            wait_for_search_completed_until(view, prev_completed_at, deadline)
        after
          min(remaining, 50) -> wait_for_search_completed_until(view, prev_completed_at, deadline)
        end
      end
    end
  end

  defp search_completed?(view, prev_completed_at) do
    case get_view_assigns(view)[:last_query_completed_at] do
      completed_at when completed_at != prev_completed_at and not is_nil(completed_at) -> true
      _ -> false
    end
  end

  defp anthropic_response(payload, request_id \\ "request-id") do
    payload = Map.merge(%{kind: "query", lql: nil, error: nil}, payload)
    {:ok, %{text: Jason.encode!(payload), request_id: request_id}}
  end

  defp get_view_assigns(view) do
    :sys.get_state(view.pid).socket.assigns
  end

  defp open_pagination_search(conn, source, querystring, expected_event, options \\ []) do
    tailing? = Keyword.get(options, :tailing?, false)

    params = [querystring: querystring, tailing?: tailing?] ++ Keyword.take(options, [:tz])

    {:ok, view, _html} =
      live_with_redirect(conn, Routes.live_path(conn, SearchLV, source.id, params))

    %{executor_pid: search_executor_pid} = get_view_assigns(view)
    allow_sandbox(search_executor_pid)

    TestUtils.wait_for_render(view, log_event_selector(expected_event))
  end

  defp current_timestamp_range(view) do
    view |> get_view_assigns() |> Map.fetch!(:lql_rules) |> Rules.effective_timestamp_range()
  end

  defp click_and_wait_for_range(view, button) do
    range_before = current_timestamp_range(view)

    view
    |> element(button)
    |> render_click()

    assert_patch(view)

    TestUtils.retry_assert(fn ->
      assert has_element?(view, "#{button}:not([disabled])")
      refute current_timestamp_range(view) == range_before
    end)

    current_timestamp_range(view)
  end

  defp assert_timestamp_range_patch(view, source, original_querystring, direction, before_range) do
    %URI{path: path, query: query} =
      assert_patch(view)
      |> URI.parse()

    params = URI.decode_query(query)
    patched_querystring = params["querystring"]

    assert path == "/sources/#{source.id}/search"
    assert params["tailing?"] == "false"
    refute patched_querystring == original_querystring

    edge_before = Map.fetch!(before_range, range_edge(direction))

    expected_order = if direction == :previous, do: :lt, else: :gt

    TestUtils.retry_assert(fn ->
      assigns = get_view_assigns(view)
      assert assigns.querystring == patched_querystring

      edge_after =
        assigns.lql_rules
        |> Rules.effective_timestamp_range()
        |> Map.fetch!(range_edge(direction))

      assert NaiveDateTime.compare(edge_after, edge_before) == expected_order
    end)
  end

  defp range_edge(:previous), do: :min
  defp range_edge(:next), do: :max

  defp log_event_selector(event) do
    "#log-events-#{event.id}-#{event.body["timestamp"]}"
  end

  defp drain_bq_queries do
    receive do
      {:bq_query, _} -> drain_bq_queries()
    after
      0 -> :ok
    end
  end

  defp collect_bq_queries(acc \\ []) do
    receive do
      {:bq_query, query} -> collect_bq_queries([query | acc])
    after
      2_000 -> Enum.reverse(acc)
    end
  end

  defp log_event_dom_ids(events) do
    Enum.map(events, fn event ->
      "log-events-#{event.id}-#{event.body["timestamp"]}"
    end)
  end

  defp visible_log_event_ids(view) do
    view
    |> log_event_ids()
    |> Enum.reverse()
  end

  defp log_event_ids(view) do
    view
    |> element("#logs-list")
    |> render()
    |> Floki.parse_document!()
    |> Floki.find("#logs-list > li[data-event-id]")
    |> Floki.attribute("id")
  end

  defp find_search_form_value(html, selector) do
    {:ok, document} = Floki.parse_document(html)

    document
    |> Floki.find(selector)
    |> Floki.attribute("value")
    |> hd
  end

  def find_selected_chart_period(html) do
    find_search_form_value(html, "#search_chart_period option[selected]")
  end

  def find_selected_chart_aggregate(html) do
    assert find_search_form_value(html, "#search_chart_aggregate option[selected]")
  end

  def find_chart_aggregate(html) do
    assert find_search_form_value(html, "#search_chart_aggregate option")
  end

  def find_querystring(html) do
    {:ok, document} = Floki.parse_document(html)

    document
    |> Floki.find("#lql-editor-hook")
    |> Floki.attribute("data-querystring")
    |> hd()
  end
end
