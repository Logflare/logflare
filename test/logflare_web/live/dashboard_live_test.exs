defmodule LogflareWeb.DashboardLiveTest do
  @moduledoc false
  use LogflareWeb.ConnCase

  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Repo
  alias Logflare.SavedSearch
  alias Logflare.SavedSearches
  alias Logflare.Sources.UserMetricsPoller

  setup %{conn: conn} do
    insert(:plan)
    user = insert(:user)
    team = insert(:team, user: user)
    source = insert(:source, user: user)
    user = %{user | team: team}
    conn = conn |> login_user(user)

    {:ok, user: user, source: source, conn: conn, team: team}
  end

  describe "Dashboard Live" do
    setup {TestUtils, :attach_wait_for_render}

    test "renders dashboard", %{conn: conn, source: source} do
      {:ok, view, html} = live_with_redirect(conn, ~p"/dashboard")

      assert view |> has_element?("h5", "~/logs")
      assert html =~ source.name
    end

    test "renders source description value", %{conn: conn, user: user} do
      description = "Production API logs"
      source = insert(:source, user: user, description: description)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      assert view
             |> element("#source-#{source.token}")
             |> render() =~ description
    end

    test "truncates long source descriptions and expose the full value in a tooltip", %{
      conn: conn,
      user: user
    } do
      description = String.trim(String.duplicate("Long source description ", 20))
      source = insert(:source, user: user, description: description)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      rendered =
        view
        |> element("#source-#{source.token}")
        |> render()
        |> Floki.parse_fragment!()

      tooltip_el = Floki.find(rendered, "#source-#{source.token}-description")

      assert tooltip_el |> Floki.text() |> String.trim() == description
      assert Floki.attribute(tooltip_el, "data-title") == [description]
      assert Floki.attribute(tooltip_el, "data-html") == ["true"]
    end

    test "sources have a saved searches modal", %{conn: conn, source: source} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      refute view |> has_element?("#saved-searches-modal")

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click()

      Logflare.TestUtils.wait_for_render(view, "#saved-searches-modal")

      assert view |> has_element?(".modal-title", "Saved Searches")
    end

    test "opens a source's saved searches modal with an id that is not an existing atom", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      view
      |> element("#source-#{source.token} a[phx-value-id='saved_searches_link']")
      |> render_click()

      Logflare.TestUtils.wait_for_render(view, "#saved-searches-modal")

      assert view |> has_element?(".modal-title", "Saved Searches")
      assert_raise ArgumentError, fn -> String.to_existing_atom("saved_searches_link") end
    end

    test "shows only the selected source's saved searches when the modal switches sources",
         %{conn: conn, user: user, source: source} do
      other_source = insert(:source, user: user)
      first_search = insert(:saved_search, source: source, querystring: "first-source-search")

      other_search =
        insert(:saved_search, source: other_source, querystring: "other-source-search")

      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click()

      Logflare.TestUtils.wait_for_render(view, "#saved-search-#{first_search.id}")

      html =
        view
        |> element("#source-#{other_source.token} a[phx-click='show_live_modal']")
        |> render_click()

      refute html =~ "saved-search-#{first_search.id}"

      Logflare.TestUtils.wait_for_render(view, "#saved-search-#{other_search.id}")

      refute view |> has_element?("#saved-search-#{first_search.id}")
    end

    test "ignores a saved searches modal request with an id the modal does not use", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click(%{"id" => "saved-searches-#{Ecto.UUID.generate()}"})

      refute view |> has_element?(".modal-title")
    end

    test "opens the saved searches modal when the client sends a close command that is not a string",
         %{conn: conn, source: source} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click(%{"close" => %{"a" => 1}})

      Logflare.TestUtils.wait_for_render(view, "#saved-searches-modal")

      assert view |> has_element?(".modal-title", "Saved Searches")
    end

    test "closes the saved searches modal in place whatever return-to the client sends", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click(%{"return-to" => "https://example.com/"})

      Logflare.TestUtils.wait_for_render(view, "#saved-searches-modal")
      view |> element(".phx-modal-close") |> render_click()

      refute view |> has_element?(".modal-title")
    end

    test "ignores a modal that the dashboard does not render", %{conn: conn} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      render_hook(view, "show_live_modal", %{
        "type" => "template",
        "module-or-template" => "lql_help.html",
        "view" => "Elixir.LogflareWeb.SharedView",
        "id" => "lql_help_link",
        "title" => "Logflare Query Language"
      })

      assert view |> has_element?("#dashboard-container")
      refute view |> has_element?(".modal-title")
    end

    test "ignores a saved searches request whose source id is not a number", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click(%{"source-id" => "not-a-number"})

      assert view |> has_element?("#dashboard-container")
      refute view |> has_element?(".modal-title")
    end

    test "ignores a saved searches request whose source id is out of range", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click(%{"source-id" => "9223372036854775808"})

      assert view |> has_element?("#dashboard-container")
      refute view |> has_element?(".modal-title")
    end

    test "a late load for the previous source does not replace a cleared selection", %{
      conn: conn,
      source: source
    } do
      insert(:saved_search, source: source, querystring: "previous-source-search")
      other_account_source = insert(:source, user: insert(:user))
      test_pid = self()

      stub(SavedSearches.Cache, :list_saved_searches_by_source, fn source_id ->
        send(test_pid, {:listing_saved_searches, self()})

        receive do
          :continue -> SavedSearches.list_saved_searches_by_source(source_id)
        end
      end)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")
      link = element(view, "#source-#{source.token} a[phx-click='show_live_modal']")

      render_click(link)
      assert_receive {:listing_saved_searches, first_load}, 1_000

      render_click(link, %{"source-id" => to_string(other_account_source.id)})
      Logflare.TestUtils.wait_for_render(view, "#saved-searches-empty")

      first_load_ref = Process.monitor(first_load)
      send(first_load, :continue)
      assert_receive {:DOWN, ^first_load_ref, :process, _pid, _reason}, 1_000

      assert has_element?(view, "#saved-searches-empty")
      refute render(view) =~ "previous-source-search"
    end

    test "reports a saved search id that is not a stored id as not found", %{
      conn: conn,
      source: source
    } do
      saved_search = insert(:saved_search, source: source)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click()

      Logflare.TestUtils.wait_for_render(view, "#saved-search-#{saved_search.id}")

      for id <- ["not-a-number", "9223372036854775808"] do
        view
        |> element("#saved-search-#{saved_search.id} button")
        |> render_click(%{"id" => id})

        assert render(view) =~ "Saved search not found"
      end

      assert Repo.get(SavedSearch, saved_search.id).saved_by_user
    end

    test "rejects a forged source ID even when its saved searches are cached", %{
      conn: conn,
      source: source
    } do
      own_search = insert(:saved_search, source: source, name: "My search")
      foreign_source = insert(:source, user: insert(:user))
      foreign_search = insert(:saved_search, source: foreign_source, name: "Private search")

      Logflare.SavedSearches.Cache.list_by_sources([foreign_source.id])

      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click(%{"source-id" => to_string(foreign_source.id)})

      TestUtils.retry_assert(fn ->
        assert has_element?(view, "#saved-searches-modal", "Failed to load saved searches")
        refute render(view) =~ foreign_search.querystring
      end)

      for {event, attrs} <- [
            {"edit_name", %{}},
            {"update_saved_search",
             %{"saved_by_user" => false, "favorite" => true, "name" => "Forbidden rename"}}
          ],
          search <- [own_search, foreign_search] do
        view
        |> with_target("#saved-searches-modal")
        |> render_click(event, %{
          "id" => to_string(search.id),
          "saved_search" => attrs
        })
      end

      for search <- [own_search, foreign_search] do
        assert %{saved_by_user: true, favorite: false, name: name} =
                 Logflare.SavedSearches.get(search.id)

        assert name == search.name
      end

      refute has_element?(view, "#saved-searches-list form")
    end

    test "authorizes saved searches as the signed-in member, not the team owner", %{
      conn: conn,
      user: user,
      team: team,
      source: source
    } do
      member = insert(:team_user, team: team)
      own_search = insert(:saved_search, source: source, name: "Team search")
      other_team = insert(:team)
      insert(:team_user, team: other_team, email: user.email)
      foreign_source = insert(:source, user: other_team.user)
      foreign_search = insert(:saved_search, source: foreign_source, name: "Owner-only search")
      conn = login_user(conn, user, member)

      {:ok, view, _html} = live(conn, ~p"/dashboard?t=#{team.id}")

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click()

      TestUtils.wait_for_render(view, "#saved-search-#{own_search.id}")

      view
      |> element("#logflare-modal .phx-modal-close")
      |> render_click()

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click(%{"source-id" => to_string(foreign_source.id)})

      TestUtils.retry_assert(fn ->
        assert has_element?(view, "#saved-searches-modal", "Failed to load saved searches")
        refute has_element?(view, "#saved-search-#{foreign_search.id}")
        refute render(view) =~ foreign_search.querystring
      end)
    end

    test "favorite shortcuts reflect starring, renaming, and deleting in the modal", %{
      conn: conn,
      source: source
    } do
      searches =
        for name <- ["Errors", "Slow API requests", "Failed sign-ins", "Timeouts", "Rate limits"] do
          insert(:saved_search, source: source, name: name, description: "Context for #{name}")
        end

      unnamed = insert(:saved_search, source: source)
      unstarred = insert(:saved_search, source: source, name: "Not starred")

      deleted =
        insert(:saved_search,
          source: source,
          name: "Deleted",
          favorite: true,
          saved_by_user: false
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      refute has_element?(view, "#source-#{source.id}-saved-searches")

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click()

      TestUtils.wait_for_render(view, "#saved-searches-list")

      assert has_element?(
               view,
               "#favorite-saved-search-tooltip-#{unnamed.id}[data-toggle='tooltip'][data-original-title='Add a title before favouriting this search.'] #favorite-saved-search-#{unnamed.id}[disabled] i.far.fa-star"
             )

      refute has_element?(view, "#saved-search-shortcut-#{unnamed.id}")

      for search <- searches do
        view |> element("#favorite-saved-search-#{search.id}") |> render_click()
        TestUtils.wait_for_render(view, "#saved-search-shortcut-#{search.id}")
        assert has_element?(view, "#saved-search-shortcut-#{search.id}", search.name)

        assert has_element?(
                 view,
                 "#saved-search-shortcut-#{search.id}.logflare-tooltip[data-original-title='#{search.description}']"
               )
      end

      html = view |> render() |> Floki.parse_document!()

      assert html
             |> Floki.find("#source-#{source.id}-saved-searches a")
             |> Enum.map(&Floki.text/1)
             |> Enum.map(&String.trim/1) ==
               ["Errors", "Failed sign-ins", "Rate limits", "Slow API requests", "Timeouts"]

      for search <- searches ++ [unnamed, unstarred] do
        assert has_element?(view, "#saved-search-#{search.id}")
      end

      refute has_element?(view, "#saved-search-shortcut-#{unstarred.id}")
      refute has_element?(view, "#saved-search-#{deleted.id}")

      search = hd(searches)
      view |> element("#edit-saved-search-name-#{search.id}") |> render_click()

      view
      |> form("#rename-saved-search-#{search.id}",
        saved_search: %{name: "Aardvark", description: "Updated context"}
      )
      |> render_submit()

      TestUtils.retry_assert(fn ->
        assert has_element?(view, "#saved-search-shortcut-#{search.id}", "Aardvark")

        assert has_element?(
                 view,
                 "#saved-search-shortcut-#{search.id}[data-original-title='Updated context']"
               )
      end)

      view |> element("#edit-saved-search-name-#{search.id}") |> render_click()

      view
      |> form("#rename-saved-search-#{search.id}", saved_search: %{description: ""})
      |> render_submit()

      TestUtils.retry_assert(fn ->
        refute has_element?(view, "#saved-search-shortcut-#{search.id}[data-original-title]")
      end)

      view |> element("#favorite-saved-search-#{search.id}") |> render_click()

      TestUtils.retry_assert(fn ->
        refute has_element?(view, "#saved-search-shortcut-#{search.id}")
      end)

      view |> element("#edit-saved-search-name-#{unnamed.id}") |> render_click()

      view
      |> form("#rename-saved-search-#{unnamed.id}", saved_search: %{name: "Newly titled"})
      |> render_submit()

      refute has_element?(view, "#favorite-saved-search-#{unnamed.id}[disabled]")
      view |> element("#favorite-saved-search-#{unnamed.id}") |> render_click()
      TestUtils.wait_for_render(view, "#saved-search-shortcut-#{unnamed.id}")
      assert has_element?(view, "#saved-search-shortcut-#{unnamed.id}", "Newly titled")

      view |> element("#edit-saved-search-name-#{unnamed.id}") |> render_click()

      view
      |> form("#rename-saved-search-#{unnamed.id}", saved_search: %{name: ""})
      |> render_submit()

      assert has_element?(
               view,
               "#rename-saved-search-#{unnamed.id}",
               "Can’t be blank when a favorite"
             )

      assert Logflare.SavedSearches.get(unnamed.id).name == "Newly titled"
      view |> element("#cancel-saved-search-name-#{unnamed.id}") |> render_click()

      view |> element("#delete-saved-search-#{unnamed.id}") |> render_click()

      TestUtils.retry_assert(fn ->
        refute has_element?(view, "#saved-search-shortcut-#{unnamed.id}")
        assert has_element?(view, "#saved-search-shortcut-#{List.last(searches).id}")
      end)
    end
  end

  describe "dashboard single tenant" do
    TestUtils.setup_single_tenant(seed_user: true)

    setup %{conn: conn} do
      user =
        Logflare.SingleTenant.get_default_user()

      team = insert(:team, user: user)
      conn = conn |> login_user(user)
      [user: user, conn: conn, team: team]
    end

    test "renders source in dashboard", %{conn: conn, user: user, team: team} do
      source = insert(:source, user: user)

      {:ok, _view, html} = live_with_redirect(conn, ~p"/dashboard")

      assert html =~ source.name
      assert html =~ ~r/sources\/#{source.id}[^"<]*t=#{team.id}/
    end
  end

  describe "favoriting a source" do
    test "favorite a source", %{conn: conn, source: source} do
      {:ok, view, _} = live_with_redirect(conn, ~p"/dashboard")

      refute source.favorite
      assert view |> element(".favorite .far") |> has_element?()

      view
      |> element("#source-#{source.token} .favorite")
      |> render_click()

      updated_source = source |> Repo.reload()
      assert updated_source.favorite

      assert view |> element(".favorite .fas") |> has_element?()
    end

    test "unfavorite a source", %{conn: conn, source: source} do
      {:ok, favorited_source} = source |> Logflare.Sources.update_source(%{favorite: true})
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      assert favorited_source.favorite
      assert view |> element(".favorite .fas") |> has_element?()

      view
      |> element(".favorite")
      |> render_click()

      updated_source = favorited_source |> Repo.reload()
      refute updated_source.favorite
      assert view |> has_element?(".favorite .far")
    end
  end

  describe "dashboard - viewing home team as user" do
    setup %{user: user} do
      other_team = insert(:team, name: "Other Team")
      forbidden_team = insert(:team, name: "Not My Team")

      team_user = insert(:team_user, team: other_team, email: user.email)
      other_member = insert(:team_user, team: user.team)

      [
        other_team: other_team,
        forbidden_team: forbidden_team,
        other_member: other_member,
        team_user: team_user
      ]
    end

    test "team members list", %{conn: conn, user: user, other_member: other_member, team: team} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      assert view |> element("#members li", "#{user.name}") |> render =~ "owner, you"
      assert view |> has_element?("#members li", "#{other_member.name}")

      assert view
             |> has_element?(
               "a[href='/account/edit?t=#{team.id}#team-members']",
               "Invite more team members"
             )
    end

    test "never shows 'Create your home team' button to owners", %{conn: conn} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      refute view |> has_element?("#members button[phx-click='create_home_team']")
    end
  end

  describe "dashboard - viewing home team as team member" do
    setup %{conn: conn} do
      other_team = insert(:team, name: "Other Team")
      forbidden_team = insert(:team, name: "Not My Team")

      team_user = insert(:team_user, team: other_team)
      another_member = insert(:team_user, team: other_team)

      # Login as the team_user (using unique email from factory)
      conn =
        conn
        |> Plug.Test.init_test_session(%{current_email: team_user.email})

      [
        other_team: other_team,
        forbidden_team: forbidden_team,
        another_member: another_member,
        team_user: team_user,
        conn: conn
      ]
    end

    test "team members list", %{
      conn: conn,
      another_member: another_member,
      other_team: other_team
    } do
      {:ok, view, _html} = live(conn, ~p"/dashboard?t=#{other_team.id}")

      assert view |> has_element?("#members li", "#{other_team.user.name}")
      assert view |> has_element?("#members li", "#{another_member.name}")

      refute view
             |> has_element?("a[href='/account/edit#team-members']", "Invite more team members")
    end

    test "shows 'Create your home team' button when team_user has no home team", %{
      conn: conn,
      other_team: other_team
    } do
      {:ok, view, _html} = live(conn, ~p"/dashboard?t=#{other_team.id}")

      assert view
             |> has_element?(
               "#members button[phx-click='create_home_team']",
               "Create your home team"
             )
    end

    test "hides 'Create your home team' button when team_user already has a home team", %{
      conn: conn,
      other_team: other_team,
      team_user: team_user
    } do
      home_owner = insert(:user, email: team_user.email)
      insert(:team, user: home_owner, name: "Home Team")

      {:ok, view, _html} = live(conn, ~p"/dashboard?t=#{other_team.id}")

      refute view |> has_element?("#members button[phx-click='create_home_team']")
    end

    test "clicking 'Create your home team' creates a User + Team and redirects to /dashboard",
         %{conn: conn, other_team: other_team, team_user: team_user} do
      # Avoid real Google IAM updates during home team creation.
      stub(BigQueryAdaptor, :update_iam_policy, fn _user -> :ok end)

      {:ok, view, _html} = live(conn, ~p"/dashboard?t=#{other_team.id}")

      assert {:error, {:redirect, %{to: "/dashboard"}}} =
               view
               |> element("button[phx-click='create_home_team']")
               |> render_click()

      created = Logflare.Users.get_by(email: String.downcase(team_user.email))
      assert created
      assert created.provider_uid == team_user.provider_uid
      created = Repo.preload(created, :team)
      assert created.team
    end

    test "shows error flash when create_user/1 fails", %{conn: conn, other_team: other_team} do
      Mimic.expect(Logflare.Users, :create_user, fn _team_user ->
        {:error, %Ecto.Changeset{}}
      end)

      {:ok, view, _html} = live(conn, ~p"/dashboard?t=#{other_team.id}")

      html =
        view
        |> element("button[phx-click='create_home_team']")
        |> render_click()

      assert html =~ "Could not create home team"
    end
  end

  describe "displaying source metrics" do
    test "starts UserMetricsPoller when session has string user_id", %{
      conn: conn,
      user: user
    } do
      # Simulate what happens when session data is deserialized with string user_id
      conn =
        conn
        |> Plug.Test.init_test_session(%{user_id: "#{user.id}"})
        |> Plug.Conn.assign(:user, user)

      {:ok, _view, _html} = live_with_redirect(conn, ~p"/dashboard")

      # The UserMetricsPoller should be registered and running after mount
      TestUtils.retry_assert(fn ->
        assert {poller_pid, _} = :syn.lookup(:ui, {UserMetricsPoller, user.id})
        assert Process.alive?(poller_pid)
      end)

      # Should have one subscriber (the LiveView process)
      assert [_subscriber] = UserMetricsPoller.list_subscribers(user.id)
    end

    test "renders source metrics ", %{conn: conn, source: source} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      assert view |> has_element?("[id^=source-#{source.token}-inserts]", "0")
      assert view |> has_element?("span[id='#{source.token}-rate']", "0/s")
      assert view |> has_element?("span[id='#{source.token}-avg-rate']", "0")
      assert view |> has_element?("span[id='#{source.token}-max-rate']", "0")
      assert view |> has_element?("span[id='#{source.token}-rejected']", "0")

      assert view |> element("li[id=source-#{source.token}] [data-title^=Pipelines]") |> render =~
               "0"

      assert view |> element("li[id=source-#{source.token}]") |> render =~ "ttl: 3 days"
    end

    test "updates source metrics", %{conn: conn, source: source, user: user} do
      buffer = :rand.uniform(100)
      log_count = :rand.uniform(100)
      avg_rate = :rand.uniform(100)
      max_rate = :rand.uniform(100)
      last_rate = :rand.uniform(100)

      Logflare.Cluster.Utils
      |> stub(:rpc_multicall, fn
        Logflare.PubSubRates.Cache, :get_all_local_metrics, [user_id] when user_id == user.id ->
          sources = Logflare.Sources.list_sources_by_user(user_id)

          node_metrics =
            Enum.reduce(sources, %{}, fn source, acc ->
              Map.put(acc, source.token, %{
                rates: %{average_rate: avg_rate, last_rate: last_rate, max_rate: max_rate},
                buffer: %{len: buffer},
                inserts: %{"node" => %{bq_inserts: log_count, node_inserts: 0}}
              })
            end)

          {
            [node_metrics],
            []
          }
      end)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      TestUtils.retry_assert(fn ->
        assert {poller_pid, _} = :syn.lookup(:ui, {UserMetricsPoller, user.id})
        send(poller_pid, :poll_metrics)
      end)

      # wait for broadcast
      Process.sleep(100)

      assert view |> element("li[id=source-#{source.token}] [data-title^=Pipelines]") |> render =~
               to_string(buffer)

      assert view |> has_element?("span[id='#{source.token}-rate']", "#{last_rate}/s")

      assert view
             |> has_element?(
               "span[id='#{source.token}-avg-rate']",
               to_string(avg_rate)
             )

      assert view
             |> has_element?(
               "span[id='#{source.token}-max-rate']",
               to_string(max_rate)
             )

      assert view |> has_element?("[id^=source-#{source.token}-inserts]", to_string(log_count))
    end
  end

  describe "team query param preservation" do
    setup %{conn: conn} do
      user = insert(:user)
      team = insert(:team, user: user)
      team_user = insert(:team_user, team: team, email: user.email)
      source = insert(:source, user: user)

      saved_search =
        insert(:saved_search,
          source: source,
          name: "Errors and warnings",
          querystring: "error OR warning",
          favorite: true,
          tailing: false
        )

      conn = login_user(conn, user, team_user)

      [
        user: user,
        team: team,
        team_user: team_user,
        source: source,
        saved_search: saved_search,
        conn: conn
      ]
    end

    test "dashboard links preserve team param for home team", %{
      conn: conn,
      source: source,
      team: team
    } do
      {:ok, _view, html} = live_with_redirect(conn, ~p"/dashboard")

      for path <- ["sources/#{source.id}", "sources/#{source.id}/edit", "billing/edit", "account"] do
        assert html =~ ~r/t=#{team.id}/
        assert html =~ "/#{path}"
      end
    end

    test "dashboard links preserve team param", %{
      conn: conn,
      team_user: team_user,
      source: source,
      saved_search: search
    } do
      {:ok, view, html} = live(conn, ~p"/dashboard?t=#{team_user.team_id}")

      for path <- [
            "sources/#{source.id}",
            "sources/#{source.id}/edit",
            "billing/edit",
            "account"
          ] do
        assert html =~ ~r/#{path}[^"<]*t=#{team_user.team_id}/
      end

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click()

      TestUtils.wait_for_render(view, "#saved-search-#{search.id}")

      for selector <- ["#saved-search-shortcut-#{search.id}", "#saved-search-#{search.id} a"] do
        href =
          view
          |> element(selector)
          |> render()
          |> Floki.parse_fragment!()
          |> Floki.attribute("href")
          |> hd()

        uri = URI.parse(href)
        assert uri.path == "/sources/#{source.id}/search"

        assert URI.decode_query(uri.query) == %{
                 "querystring" => "error OR warning",
                 "tailing?" => "false",
                 "t" => to_string(team_user.team_id)
               }
      end
    end
  end

  describe "saved searches modal access" do
    setup {TestUtils, :attach_wait_for_render}

    setup do
      other_source = insert(:source, user: insert(:user))
      insert(:saved_search, source: other_source, querystring: "other_user_saved_query")
      [other_source: other_source]
    end

    test "lists the source's saved searches", %{conn: conn, source: source} do
      insert(:saved_search, source: source, querystring: "own_saved_query")
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click()

      TestUtils.wait_for_render(view, "#saved-searches-list")

      assert view |> has_element?("#saved-searches-list", "own_saved_query")
    end

    test "lists nothing for another user's source id", %{
      conn: conn,
      source: source,
      other_source: other_source
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click(%{"source-id" => to_string(other_source.id)})

      TestUtils.wait_for_render(view, "#saved-searches-empty")

      refute render(view) =~ "other_user_saved_query"
    end

    test "deleting an unknown saved search shows a not found message", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click()

      TestUtils.wait_for_render(view, "#saved-searches-empty")

      view
      |> with_target("#saved-searches-modal")
      |> render_click("delete_saved_search", %{"id" => -1})

      assert render(view) =~ "Saved search not found"
    end

    test "deleting a saved search does not list another user's saved searches", %{
      conn: conn,
      source: source,
      other_source: other_source
    } do
      own_saved_search = insert(:saved_search, source: source)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/dashboard")

      view
      |> element("#source-#{source.token} a[phx-click='show_live_modal']")
      |> render_click(%{"source-id" => to_string(other_source.id)})

      TestUtils.wait_for_render(view, "#saved-searches-empty")

      view
      |> with_target("#saved-searches-modal")
      |> render_click("delete_saved_search", %{"id" => own_saved_search.id})

      refute render(view) =~ "other_user_saved_query"
    end
  end

  describe "saved searches modal as a team member" do
    setup {TestUtils, :attach_wait_for_render}

    setup %{conn: conn} do
      team = insert(:team)
      team_source = insert(:source, user: team.user)
      insert(:saved_search, source: team_source, querystring: "team_saved_query")
      team_user = insert(:team_user, team: team)
      conn = Plug.Test.init_test_session(conn, %{current_email: team_user.email})

      owner_invited_team = insert(:team)
      insert(:team_user, team: owner_invited_team, email: team.user.email)
      owner_invited_source = insert(:source, user: owner_invited_team.user)
      insert(:saved_search, source: owner_invited_source, querystring: "owner_invited_query")

      [
        conn: conn,
        team: team,
        team_source: team_source,
        owner_invited_source: owner_invited_source
      ]
    end

    test "lists the team source's saved searches", %{
      conn: conn,
      team: team,
      team_source: team_source
    } do
      {:ok, view, _html} = live(conn, ~p"/dashboard?t=#{team.id}")

      view
      |> element("#source-#{team_source.token} a[phx-click='show_live_modal']")
      |> render_click()

      TestUtils.wait_for_render(view, "#saved-searches-list")

      assert view |> has_element?("#saved-searches-list", "team_saved_query")
    end

    test "lists nothing for a source only the team owner can access", %{
      conn: conn,
      team: team,
      team_source: team_source,
      owner_invited_source: owner_invited_source
    } do
      {:ok, view, _html} = live(conn, ~p"/dashboard?t=#{team.id}")

      view
      |> element("#source-#{team_source.token} a[phx-click='show_live_modal']")
      |> render_click(%{"source-id" => to_string(owner_invited_source.id)})

      TestUtils.wait_for_render(view, "#saved-searches-empty")

      refute render(view) =~ "owner_invited_query"
    end
  end
end
