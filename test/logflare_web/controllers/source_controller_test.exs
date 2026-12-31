defmodule LogflareWeb.SourceControllerTest do
  use LogflareWeb.ConnCase

  alias Logflare.Backends
  alias Logflare.Backends.SourceSup
  alias Logflare.Repo
  alias Logflare.Sources
  alias Logflare.Sources.Counters
  alias Logflare.Sources.Source.SlackHookServer
  alias Logflare.Sources.Source.Supervisor, as: SourceSupervisor
  alias Logflare.Sources.Source.WebhookNotificationServer
  alias Logflare.SystemMetrics.AllLogsLogged
  alias Logflare.Teams
  alias Logflare.TestUtils
  alias Phoenix.HTML

  require Phoenix.ChannelTest

  setup do
    start_supervised!(AllLogsLogged)
    :ok
  end

  describe "dashboard" do
    setup do
      insert(:plan, name: "Free")
      user = insert(:user)
      home_team = insert(:team, user: user)

      [invited_team1, invited_team2] = insert_pair(:team)
      team_user1 = insert(:team_user, email: user.email, team: invited_team1)
      team_user2 = insert(:team_user, email: user.email, team: invited_team2)

      {:ok,
       user: user,
       home_team: home_team,
       invited_team1: invited_team1,
       invited_team2: invited_team2,
       team_user1: team_user1,
       team_user2: team_user2}
    end

    test "navigating between teams results in correct query params being set", %{
      conn: conn,
      user: user,
      invited_team1: invited_team1
    } do
      conn
      |> login_user(user)
      |> visit(~p"/dashboard?t=#{invited_team1.id}")
      |> then(fn session ->
        html = Floki.parse_document!(session.conn.resp_body)

        links =
          html
          |> Floki.find("a[href*='?t=#{invited_team1.id}']")

        assert Enum.find(links, fn elem -> Floki.text(elem) =~ "Dashboard" end)
      end)
    end
  end

  describe "dashboard admin link in navbar" do
    setup do
      insert(:plan, name: "Free")
      user = insert(:user, admin: true)
      admin_team = insert(:team, user: user)

      # user1 has home team
      user1 = insert(:user)
      insert(:team, user: user1)
      team_user1 = insert(:team_user, email: user1.email, team: admin_team)

      # user2 has no home tema
      team_user2 = insert(:team_user, email: "some@email.com", team: admin_team)

      {:ok, user: user, admin_team: admin_team, team_user1: team_user1, team_user2: team_user2}
    end

    defp nav_and_assert_admin_link(conn, team_name, team_id, expected? \\ true) do
      conn
      |> visit(~p"/")
      |> then(fn session ->
        try do
          click_link(session, team_name)
        rescue
          _ -> session
        end
      end)
      |> then(fn session ->
        html = Floki.parse_document!(session.conn.resp_body)

        links =
          html
          |> Floki.find("a[href*='?t=#{team_id}']")

        assert links != []
        assert Enum.any?(links, fn elem -> Floki.text(elem) =~ "Admin" end) == expected?
      end)
    end

    test "viewing as invited team_user - no home team", %{
      conn: conn,
      user: user,
      team_user2: team_user,
      admin_team: admin_team
    } do
      conn
      |> login_user(user, team_user)
      |> nav_and_assert_admin_link(admin_team.name, admin_team.id, false)
    end

    test "viewing as invited team_user - with home team", %{
      conn: conn,
      user: user,
      team_user1: team_user,
      admin_team: admin_team
    } do
      conn
      |> login_user(user, team_user)
      |> nav_and_assert_admin_link(admin_team.name, admin_team.id, false)
    end

    test "invited team_user cannot open another user's source", %{
      conn: conn,
      user: user,
      team_user1: team_user,
      admin_team: admin_team
    } do
      foreign = insert(:source, user: insert(:user))

      conn
      |> login_user(user, team_user)
      |> get(~p"/sources/#{foreign.id}/edit?t=#{admin_team.id}")
      |> html_response(404)
    end

    test "invited team_user's socket token cannot join another user's source channel", %{
      conn: conn,
      user: user,
      team_user1: team_user,
      admin_team: admin_team
    } do
      foreign = insert(:source, user: insert(:user))
      conn = login_user(conn, user, team_user)

      assert {:error, %{reason: "Not authorized!"}} =
               join_with_page_socket_token(conn, admin_team, foreign)
    end

    test "admin user's socket token can join another user's source channel", %{
      conn: conn,
      user: user,
      admin_team: admin_team
    } do
      foreign = insert(:source, user: insert(:user))

      assert {:ok, _reply, _socket} =
               join_with_page_socket_token(login_user(conn, user), admin_team, foreign)
    end

    defp join_with_page_socket_token(conn, team, source) do
      html = conn |> get(~p"/dashboard?t=#{team.id}") |> html_response(200)
      [_, token] = Regex.run(~r/window\.userToken = "([^"]+)"/, html)

      {:ok, socket} =
        Phoenix.ChannelTest.connect(LogflareWeb.UserSocket, %{
          "token" => token,
          "public_token" => "undefined"
        })

      Phoenix.ChannelTest.subscribe_and_join(
        socket,
        LogflareWeb.SourceChannel,
        "source:#{source.token}"
      )
    end

    test "viewing as admin user", %{
      conn: conn,
      user: user,
      admin_team: admin_team
    } do
      conn |> login_user(user) |> nav_and_assert_admin_link(admin_team.name, admin_team.id)
    end
  end

  describe "list" do
    setup %{conn: conn} do
      user = insert(:user)
      insert(:plan, name: "Free")
      team = insert(:team, user: user)
      source = insert(:source, user: user)
      user = Repo.preload(user, :sources)
      [user: user, source: source, team: team, conn: login_user(conn, user)]
    end

    test "show source", %{conn: conn, source: source} do
      conn
      |> visit(~p"/sources/#{source}")
      |> assert_has("h5 > a[href='#{~p"/sources/#{source}"}']", text: source.name)
      |> assert_has("li > a", text: "Sign out", exact: true)
      |> assert_has("button > span", text: "Search", exact: true)
    end

    test "show source uses default search LQL as search input value", %{conn: conn, user: user} do
      source = insert(:source, user: user, default_search_lql: "level:error")

      html =
        conn
        |> get(~p"/sources/#{source}")
        |> html_response(200)

      assert html =~ ~s|id="source-search-querystring"|
      assert html =~ ~s|value="level:error "|
    end

    test "show source's recent logs", %{conn: conn, source: source} do
      start_supervised!({SourceSup, source})
      le = build(:log_event, level: "debug", source: source)
      Backends.ingest_logs([le], source)

      conn
      |> visit(~p"/sources/#{source}")
      |> assert_has("li > a", text: "event body", exact: true)
      |> assert_has("li mark.log-level-debug", text: "debug")
      |> assert_has("pre > code",
        text: Logflare.JSON.encode!(le.body["event_message"], pretty: true)
      )
    end

    test "show source's recent logs when log is a plain map without :via_rule_id", %{
      conn: conn,
      source: source
    } do
      le = build(:log_event, source: source)

      plain_map_log =
        le
        |> Map.from_struct()
        |> Map.drop([:via_rule_id])

      Backends
      |> expect(:list_recent_logs, fn _source -> [plain_map_log] end)

      html =
        conn
        |> get(~p"/sources/#{source}")
        |> html_response(200)

      assert html =~ le.body["event_message"]
    end

    test "renders inputs for recommended query fields", %{
      conn: conn,
      user: user
    } do
      source =
        insert(:source,
          user: user,
          suggested_keys: "metadata.level!,m.user_id",
          bigquery_clustering_fields: "session_id"
        )

      conn
      |> visit(~p"/sources/#{source}")
      |> assert_has("label", text: "session_id")
      |> assert_has("label", text: "metadata.level")
      |> assert_has("label", text: "m.user_id")
      |> assert_has(".required-field-indicator", text: "required")
      |> assert_has("input.form-control[id='recent-logs-field-session_id']")
      |> assert_has("input.form-control[id='recent-logs-field-metadata.level']")
      |> assert_has("input.form-control[id='recent-logs-field-m.user_id']")
    end

    test "shows source schema modal trigger and content", %{conn: conn, source: source} do
      insert(:source_schema,
        source: source,
        bigquery_schema: TestUtils.build_bq_schema(%{"metadata" => %{"status" => 200}})
      )

      conn
      |> visit(~p"/sources/#{source}")
      |> assert_has("a[data-target='#sourceSchemaModal']", text: "schema")
      |> assert_has("div#sourceSchemaModal")
      |> assert_has("h5", text: "Source Schema")
      |> assert_has("#source-schema-modal-table button[title='Copy markdown to clipboard']",
        text: "Copy markdown"
      )
      |> assert_has("kbd", text: "metadata.status")
    end

    test "invalid source", %{conn: conn, source: source} do
      html =
        conn
        |> get(~p"/sources/12345")
        |> html_response(404)

      # main nav
      assert html =~ "Sign out"
      refute html =~ "Sign in"
      # subnav
      refute html =~ source.name
      refute html =~ "scroll down"
      refute html =~ "Search"
    end

    test "forbidden source", %{conn: conn} do
      other_source = insert(:source, user: build(:user))

      html =
        conn
        |> get(~p"/sources/#{other_source}")
        |> html_response(404)

      # main nav
      assert html =~ "Sign out"
      refute html =~ "Sign in"
      # error content
      assert html =~ "404"
      assert html =~ "not found"
    end
  end

  describe "Premium only features" do
    setup %{conn: conn} do
      insert(:plan, name: "Free")
      paid_user = insert(:user, billing_enabled: true)
      plan = insert(:plan, name: "Paid", stripe_id: "stripe-id")
      insert(:billing_account, user: paid_user, stripe_plan_id: plan.stripe_id)
      insert(:team, user: paid_user)

      free_user = insert(:user)
      insert(:team, user: free_user)

      [conn: conn, paid_user: paid_user, free_user: free_user]
    end

    test "can see SMS alert options", %{conn: conn, paid_user: paid_user} do
      source = insert(:source, user: paid_user)

      conn
      |> login_user(paid_user)
      |> visit(~p"/sources/#{source}/edit")
      |> assert_has("button", text: "Update SMS preferences", exact: true)
      |> refute_has("p", text: "SMS alerts are not available with the Free plan.")
    end

    test "free user", %{conn: conn, free_user: free_user} do
      source = insert(:source, user: free_user)

      conn
      |> login_user(free_user)
      |> visit(~p"/sources/#{source}/edit")
      |> refute_has("button", text: "Update SMS preferences", exact: true)
      |> assert_has("p", text: "SMS alerts are not available with the Free plan.")
    end
  end

  describe "edit" do
    setup %{conn: conn} do
      insert(:plan, name: "Free")
      free_user = insert(:user)
      insert(:team, user: free_user)

      [conn: conn, free_user: free_user]
    end

    test "monitoring labels help describes the exclude bytes directive", %{
      conn: conn,
      free_user: user
    } do
      user = Repo.update!(Ecto.Changeset.change(user, system_monitoring: true))
      source = insert(:source, user: user)

      conn
      |> login_user(user)
      |> visit(~p"/sources/#{source}/edit")
      |> assert_has("h5", text: "Monitoring Labels")
      |> assert_has("small", text: "Directive label __LF_MONITORING_EXCLUDE_BYTES=field.path")
    end

    test "pipeline", %{conn: conn, free_user: user} do
      source = insert(:source, user: user)

      conn
      |> login_user(user)
      |> visit(~p"/sources/#{source}/edit")
      |> assert_has("h3", text: "Pipeline Rules", exact: true)
      |> assert_has("h5", text: "Copy fields")
      |> assert_has("button", text: "Update field copying rules", exact: true)

      conn =
        conn
        |> login_user(user)
        |> patch(~p"/sources/#{source}", %{
          source: %{
            transform_copy_fields: """
            test:123
            123:1234
            """
          }
        })

      assert html_response(conn, 302) =~ "redirected"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Source updated!"

      assert Sources.get_by(id: source.id).transform_copy_fields
    end
  end

  describe "show" do
    setup [:create_plan, :old_setup]

    test "returns 404 for a source not owned by the user", %{
      conn: conn,
      users: [_u1, u2 | _],
      sources: [s1 | _]
    } do
      conn =
        conn
        |> login_user(u2)
        |> get(~p"/sources/#{s1}")

      assert html_response(conn, 404) =~ "not found"
    end
  end

  describe "new" do
    setup [:create_plan]

    setup do
      user = insert(:user)

      team = insert(:team, user: user)
      [user: user, team: team]
    end

    test "logged user can create a new source", %{conn: conn, user: user} do
      plan = Repo.get_by!(Logflare.Billing.Plan, name: "Free")

      plan
      |> Ecto.Changeset.change(limit_source_ttl: :timer.hours(24) * 3)
      |> Repo.update!()

      conn
      |> login_user(user)
      |> visit(~p"/dashboard")
      |> click_link("New source")
      |> assert_path(~p"/sources/new")
      |> assert_has("h5", text: "~/logs/new")
      |> assert_has("form")
      |> assert_has("input[name='source[retention_days]'][placeholder='3']")
      |> fill_in("Source Name", with: "MyApp.Logs")
      |> fill_in("Backend TTL", with: "2")
      |> submit()
      |> assert_path(~p"/sources/*", query_params: %{new: true})

      assert %{bigquery_table_ttl: 2} = Sources.get_by(name: "MyApp.Logs")
    end

    test "new sources default to the account's default ingest backend", %{
      conn: conn,
      user: user
    } do
      conn
      |> login_user(user)
      |> visit(~p"/sources/new")
      |> assert_has(
        "input[type='checkbox'][name='source[default_ingest_backend_enabled?]'][checked]"
      )
      |> fill_in("Source Name", with: "MyApp.DefaultIngest")
      |> submit()
      |> assert_path(~p"/sources/*", query_params: %{new: true})

      assert %{default_ingest_backend_enabled?: true} =
               Sources.get_by(name: "MyApp.DefaultIngest")
    end

    test "unticking default ingest creates the source opted out", %{conn: conn, user: user} do
      conn
      |> login_user(user)
      |> visit(~p"/sources/new")
      |> fill_in("Source Name", with: "MyApp.NoDefaultIngest")
      |> uncheck("Send this source's events to the account's default ingest backend")
      |> submit()
      |> assert_path(~p"/sources/*", query_params: %{new: true})

      assert %{default_ingest_backend_enabled?: false} =
               Sources.get_by(name: "MyApp.NoDefaultIngest")
    end

    test "keeps an unticked default ingest checkbox when the form is re-rendered with errors", %{
      conn: conn,
      user: user
    } do
      conn
      |> login_user(user)
      |> visit(~p"/sources/new")
      |> uncheck("Send this source's events to the account's default ingest backend")
      |> submit()
      |> assert_path(~p"/sources")
      |> assert_has(".help-block", text: "can't be blank")
      |> assert_has("input[type='checkbox'][name='source[default_ingest_backend_enabled?]']")
      |> refute_has(
        "input[type='checkbox'][name='source[default_ingest_backend_enabled?]'][checked]"
      )
    end

    test "hides the default ingest checkbox without the multibackend flag and still opts in", %{
      conn: conn,
      user: user
    } do
      stub(Logflare.Utils, :flag, fn
        "multibackend", _ -> false
        _feature, _identifier -> true
      end)

      conn
      |> login_user(user)
      |> visit(~p"/sources/new")
      |> refute_has("input[name='source[default_ingest_backend_enabled?]']")
      |> fill_in("Source Name", with: "MyApp.HiddenDefaultIngest")
      |> submit()
      |> assert_path(~p"/sources/*", query_params: %{new: true})

      assert %{default_ingest_backend_enabled?: true} =
               Sources.get_by(name: "MyApp.HiddenDefaultIngest")
    end

    test "shows an error when the retention exceeds the plan limit", %{
      conn: conn,
      user: user
    } do
      conn
      |> login_user(user)
      |> visit(~p"/sources/new")
      |> fill_in("Source Name", with: "MyApp.OverLimit")
      |> fill_in("Backend TTL", with: "4")
      |> submit()
      |> assert_path(~p"/sources")
      |> assert_has(".help-block", text: "ttl is over your plan limit")

      refute Sources.get_by(name: "MyApp.OverLimit")
    end

    test "team user can create a new source", %{conn: conn, user: user} do
      team = insert(:team, name: "Team1")
      team_user = insert(:team_user, email: user.email, team: team)

      conn
      |> login_user(team.user, team_user)
      |> visit(~p"/dashboard?t=#{team.id}")
      |> click_link("New source")
      |> assert_path(~p"/sources/new", query_params: %{t: team.id})
      |> assert_has("h5", text: "~/logs/new")
      |> assert_has("form")
      |> fill_in("Source Name", with: "MyApp.Logs")
      |> submit()
      |> assert_path(~p"/sources/*", query_params: %{new: true})
      |> assert_has(~s(a[href="#{~p"/dashboard?t=#{team.id}"}"]))
    end

    test "returns 403 for a user not logged in", %{conn: conn} do
      assert conn
             |> visit(~p"/sources/new")
             |> assert_path(~p"/auth/login")
    end
  end

  describe "update" do
    setup [:create_plan, :old_setup]

    test "source details form includes current description value", %{
      conn: conn,
      users: [u1, _u2],
      sources: [s1, _s2 | _]
    } do
      description = "Current source description"
      source = Repo.update!(Ecto.Changeset.change(s1, description: description))

      html =
        conn
        |> login_user(u1)
        |> get(~p"/sources/#{source}/edit")
        |> html_response(200)
        |> Floki.parse_document!()

      assert [_textarea] = Floki.find(html, "textarea[name='source[description]']")

      assert html
             |> Floki.find("textarea[name='source[description]']")
             |> Floki.text()
             |> String.trim() == description
    end

    test "returns 200 with valid params", %{conn: conn, users: [u1, _u2], sources: [s1, _s2 | _]} do
      new_name = TestUtils.random_string()
      new_description = TestUtils.random_string()

      params = %{
        "id" => s1.id,
        "source" => %{
          "favorite" => true,
          "name" => new_name,
          "description" => new_description
        }
      }

      conn =
        conn
        |> login_user(u1)
        |> patch(~p"/sources/#{s1}", params)

      s1_new = Sources.get_by(token: s1.token)

      assert html_response(conn, 302) =~ "redirected"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Source updated!"
      assert s1_new.name == new_name
      assert s1_new.description == new_description
      assert s1_new.favorite == true

      conn =
        conn
        |> recycle()
        |> login_user(u1)
        |> get(~p"/sources/#{s1}")

      assert conn.assigns.source.name == new_name
      assert conn.assigns.source.description == new_description
    end

    test "able to update labels", %{conn: conn, users: [u1, _u2], sources: [s1, _s2 | _]} do
      params = %{
        "id" => s1.id,
        "source" => %{
          "labels" => "test=some_label"
        }
      }

      conn =
        conn
        |> login_user(u1)
        |> patch(~p"/sources/#{s1}", params)

      s1_new = Sources.get_by(token: s1.token)

      assert html_response(conn, 302) =~ "redirected"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Source updated!"
      assert s1_new.labels == "test=some_label"
    end

    test "returns 406 with invalid params", %{
      conn: conn,
      users: [u1, _u2],
      sources: [s1, _s2 | _]
    } do
      new_name = "this should never be inserted"

      params = %{
        "id" => s1.id,
        "source" => %{
          "favorite" => 123,
          "name" => new_name
        }
      }

      conn =
        conn
        |> login_user(u1)
        |> patch(~p"/sources/#{s1}", params)

      s1_new = Sources.get_by(token: s1.token)

      assert s1_new.name != new_name
      assert Phoenix.Flash.get(conn.assigns.flash, :error) == "Something went wrong!"
      assert html_response(conn, 406) =~ "Source Name"
    end

    test "shows the plan limit error when retention days exceeds the plan", %{
      conn: conn,
      users: [u1, _u2],
      sources: [s1, _s2 | _]
    } do
      conn =
        conn
        |> login_user(u1)
        |> patch(~p"/sources/#{s1}", %{
          "source" => %{"retention_days" => "7"}
        })

      assert html_response(conn, 406) =~ "ttl is over your plan limit"
      assert Sources.get(s1.id).retention_days == 3
    end

    test "updates description when valid", %{
      conn: conn,
      users: [u1, _u2],
      sources: [s1, _s2 | _]
    } do
      new_description = "  valid description  "

      conn =
        conn
        |> login_user(u1)
        |> patch(~p"/sources/#{s1}", %{
          "id" => s1.id,
          "source" => %{
            "description" => new_description
          }
        })

      s1_new = Sources.get_by(id: s1.id)

      assert html_response(conn, 302) =~ "redirected"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Source updated!"
      assert s1_new.description == "valid description"
    end

    test "returns 200 but doesn't change restricted params", %{
      conn: conn,
      users: [u1, _u2],
      sources: [s1, _s2 | _]
    } do
      nope_token = TestUtils.gen_uuid()
      nope_api_quota = 1337
      nope_user_id = 1

      params = %{
        "id" => s1.id,
        "source" => %{
          "name" => s1.name,
          "token" => nope_token,
          "api_quota" => nope_api_quota,
          "user_id" => nope_user_id
        }
      }

      conn =
        conn
        |> login_user(u1)
        |> patch(~p"/sources/#{s1}", params)

      s1_new = Sources.get_by(id: s1.id)

      refute conn.assigns[:changeset]
      refute s1_new.token == nope_token
      refute s1_new.api_quota == nope_api_quota
      refute s1_new.user_id == nope_user_id
      assert redirected_to(conn, 302) =~ source_path(conn, :edit, s1.id)
    end

    test "returns 404 when user is not an owner of source", %{
      conn: conn,
      users: [u1, _u2],
      sources: [s1, _s2, u2s1 | _]
    } do
      conn =
        conn
        |> login_user(u1)
        |> patch(
          ~p"/sources/#{u2s1}",
          %{
            "source" => %{
              "name" => "it's mine now!"
            }
          }
        )

      s1_new = Sources.get_by(id: s1.id)

      refute s1_new.name === "it's mine now!"
      assert conn.halted === true
      assert html_response(conn, 404) =~ "not found"
    end
  end

  describe "create" do
    setup [:create_plan, :old_setup]

    test "returns 200 with valid params", %{conn: conn, users: [u1 | _]} do
      name = TestUtils.random_string()

      conn =
        conn
        |> login_user(u1)
        |> post(~p"/sources", %{
          "source" => %{
            "name" => name
          }
        })

      source = Sources.get_by(name: name)

      refute conn.assigns[:changeset]
      assert redirected_to(conn, 302) === source_path(conn, :show, source.id) <> "?new=true"
    end

    test "renders error flash and redirects for missing name", %{conn: conn, users: [u1 | _]} do
      conn =
        conn
        |> login_user(u1)
        |> post(~p"/sources", %{
          "source" => %{
            "name" => ""
          }
        })

      assert conn.assigns[:changeset].errors === [
               name: {"can't be blank", [validation: :required]}
             ]

      assert Phoenix.Flash.get(conn.assigns.flash, :error) === "Something went wrong!"
    end

    test "renders error flash for source with empty name", %{conn: conn, users: [u1 | _]} do
      conn =
        conn
        |> login_user(u1)
        |> post(~p"/sources", %{
          "source" => %{
            "name" => ""
          }
        })

      assert conn.assigns[:changeset].errors === [
               name: {"can't be blank", [validation: :required]}
             ]

      assert Phoenix.Flash.get(conn.assigns.flash, :error) === "Something went wrong!"
    end
  end

  describe "ingest examples" do
    setup do
      insert(:plan)
      user = insert(:user)
      team = insert(:team, user: user)
      source = insert(:source, user: user, public_token: TestUtils.random_string())
      [user: user, team: team, source: source]
    end

    test "use the API key for the owner and a placeholder for others", %{
      conn: conn,
      user: user,
      team: team,
      source: source
    } do
      team_user = insert(:team_user, team: team, email: "member@example.com")
      owner_conn = login_user(conn, user)
      member_conn = login_user(conn, user, team_user)

      html = owner_conn |> get(~p"/sources/#{source.id}") |> html_response(200)
      assert html =~ "?api_key=#{user.api_key}&"
      refute html =~ "YOUR_ACCESS_TOKEN"

      for path <- [~p"/sources/#{source.id}", ~p"/sources/public/#{source.public_token}"] do
        html = member_conn |> get(path) |> html_response(200)
        refute html =~ user.api_key
        assert html =~ "?api_key=YOUR_ACCESS_TOKEN&"
      end

      html = conn |> get(~p"/sources/public/#{source.public_token}") |> html_response(200)
      refute html =~ user.api_key
      assert html =~ "?api_key=SIGN_IN_FIRST&"
    end
  end

  describe "public" do
    setup [:create_plan, :old_setup]

    test "shows a source page", %{conn: conn, sources: [s1 | _]} do
      conn
      |> visit(~p"/sources/public/#{s1.public_token}")
      |> assert_has("h5 > a", text: s1.name)
      |> assert_has("span#source-id", text: to_string(s1.token))
    end
  end

  describe "delete" do
    setup [:create_plan, :old_setup]

    test "deletes a source", %{conn: conn, sources: [s1 | _], users: [u1 | _]} do
      conn
      |> login_user(u1)
      |> visit(~p"/dashboard")
      |> assert_has(~s(a[href^="#{~p"/sources/#{s1}"}"]), text: s1.name)

      assert conn
             |> login_user(u1)
             |> delete(~p"/sources/#{s1}/force-delete")
             |> redirected_to(302) =~ "/dashboard"

      refute Sources.get(s1.id)

      conn
      |> login_user(u1)
      |> visit(~p"/dashboard")
      |> refute_has(~s(a[href^="#{~p"/sources/#{s1}"}"]), text: s1.name)
    end

    test "deletes a source attached to a backend", %{
      conn: conn,
      sources: [s1 | _],
      users: [u1 | _]
    } do
      backend = insert(:backend, user: u1, sources: [s1])

      assert conn
             |> login_user(u1)
             |> delete(~p"/sources/#{s1}/force-delete")
             |> redirected_to(302) =~ "/dashboard"

      refute Sources.get(s1.id)
      assert Repo.reload(backend)
    end
  end

  describe "update pipeline" do
    setup :create_plan

    setup do
      Logflare.Google.BigQuery
      |> stub(:init_table!, fn _, _, _, _, _, _ -> :ok end)

      on_exit(fn ->
        for {_id, child, _, _} <- DynamicSupervisor.which_children(Backends.SourcesSup) do
          DynamicSupervisor.terminate_child(Backends.SourcesSup, child)
        end
      end)

      [user: insert(:user)]
    end
  end

  describe "team context links" do
    setup %{conn: conn} do
      user = insert(:user)
      insert(:plan, name: "Free")
      team = insert(:team, user: user)
      team_user = insert(:team_user, team: team, email: user.email)
      source = insert(:source, user: user)

      [
        conn: login_user(conn, user, team_user),
        user: user,
        team: team,
        team_user: team_user,
        source: source
      ]
    end

    test "source show page links include team query param", %{
      conn: conn,
      source: source,
      team_user: team_user
    } do
      html =
        conn
        |> get(~p"/sources/#{source}?t=#{team_user.team_id}")
        |> html_response(200)

      for path <- ~w(explore rules clear edit) do
        assert html =~
                 ~r/href="[^"]*\/sources\/#{source.id}\/#{path}[^"]*[?&]t=#{team_user.team_id}/
      end
    end

    test "source search form includes team query param", %{
      conn: conn,
      source: source,
      team_user: team_user
    } do
      html =
        conn
        |> get(~p"/sources/#{source}?t=#{team_user.team_id}")
        |> html_response(200)

      # Check search form has hidden input with team param
      assert html =~ ~r/<input[^>]*name="t"/
    end

    test "source edit page has Rules link with team query param", %{
      conn: conn,
      source: source,
      team_user: team_user
    } do
      html =
        conn
        |> get(~p"/sources/#{source}/edit?t=#{team_user.team_id}")
        |> html_response(200)

      assert html =~ ~r/sources\/#{source.id}\/rules/ or html =~ ~r/RulesLive/
      assert html =~ "?t=#{team_user.team_id}" or html =~ "&amp;t=#{team_user.team_id}"
    end
  end

  describe "test_alerts" do
    setup [:create_plan]

    setup %{conn: conn} do
      user = insert(:user)
      insert(:team, user: user)
      source = insert(:source, user: user, webhook_notification_url: "https://example.com/hook")

      [conn: login_user(conn, user), user: user, source: source]
    end

    test "success", %{conn: conn, source: source} do
      expect(WebhookNotificationServer, :test_post, fn %{id: id} ->
        assert id == source.id
        {:ok, %Tesla.Env{status: 200}}
      end)

      conn = get(conn, ~p"/sources/#{source}/test-alerts")

      assert redirected_to(conn, 302) =~ ~p"/sources/#{source}/edit"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Webhook test successful!"
    end

    test "error with Tesla.Env response", %{conn: conn, source: source} do
      expect(WebhookNotificationServer, :test_post, fn _ -> {:error, %Tesla.Env{status: 500}} end)

      conn = get(conn, ~p"/sources/#{source}/test-alerts")

      assert redirected_to(conn, 302) =~ ~p"/sources/#{source}/edit"
      assert Phoenix.Flash.get(conn.assigns.flash, :error) =~ "status code was 500"
    end

    test "error with non-Tesla response", %{conn: conn, source: source} do
      expect(WebhookNotificationServer, :test_post, fn _ -> {:error, "connection refused"} end)

      conn = get(conn, ~p"/sources/#{source}/test-alerts")

      assert redirected_to(conn, 302) =~ ~p"/sources/#{source}/edit"
      assert Phoenix.Flash.get(conn.assigns.flash, :error) =~ "connection refused"
    end
  end

  describe "test_slack_hook" do
    setup [:create_plan]

    setup %{conn: conn} do
      user = insert(:user)
      insert(:team, user: user)
      source = insert(:source, user: user, slack_hook_url: "https://hooks.slack.com/test")

      [conn: login_user(conn, user), user: user, source: source]
    end

    test "success", %{conn: conn, source: source} do
      expect(SlackHookServer, :test_post, fn %{id: id} ->
        assert id == source.id
        {:ok, %Tesla.Env{status: 200}}
      end)

      conn = get(conn, ~p"/sources/#{source}/test-slack-hook")

      assert redirected_to(conn, 302) =~ ~p"/sources/#{source}/edit"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Slack hook test successful!"
    end

    test "error with Tesla.Env response", %{conn: conn, source: source} do
      expect(SlackHookServer, :test_post, fn _ -> {:error, %Tesla.Env{status: 403}} end)

      conn = get(conn, ~p"/sources/#{source}/test-slack-hook")

      assert redirected_to(conn, 302) =~ ~p"/sources/#{source}/edit"
      assert Phoenix.Flash.get(conn.assigns.flash, :error) =~ "status code was 403"
    end
  end

  describe "delete_slack_hook" do
    setup [:create_plan]

    setup %{conn: conn} do
      user = insert(:user)
      insert(:team, user: user)
      source = insert(:source, user: user, slack_hook_url: "https://hooks.slack.com/test")

      [conn: login_user(conn, user), user: user, source: source]
    end

    test "success", %{conn: conn, source: source} do
      conn = get(conn, ~p"/sources/#{source}/delete-slack-hook")

      assert redirected_to(conn, 302) =~ ~p"/sources/#{source}/edit"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Slack hook deleted!"

      updated = Sources.get_by(id: source.id)
      assert updated.slack_hook_url == nil
    end

    test "does not delete a victim's slack hook when source_id query param points to an attacker-owned source",
         %{conn: conn, source: attacker_source} do
      victim = insert(:user)
      insert(:team, user: victim)

      victim_source =
        insert(:source, user: victim, slack_hook_url: "https://hooks.slack.com/victim")

      conn =
        get(
          conn,
          ~p"/sources/#{attacker_source}/delete-slack-hook?source_id=#{victim_source.id}"
        )

      assert redirected_to(conn, 302) =~ ~p"/sources/#{attacker_source}/edit"

      assert Sources.get_by(id: victim_source.id).slack_hook_url ==
               "https://hooks.slack.com/victim"
    end
  end

  describe "delete with recent events check" do
    setup [:create_plan]

    setup %{conn: conn} do
      user = insert(:user)
      insert(:team, user: user)
      source = insert(:source, user: user)

      [conn: login_user(conn, user), user: user, source: source]
    end

    test "redirects with error when events are less than 24h old", %{conn: conn, source: source} do
      recent_timestamp = DateTime.utc_now() |> DateTime.to_unix(:microsecond)
      Counters.create(source.token)
      Counters.increment_source_changed_at_unix_ts(source.token, recent_timestamp)

      conn = delete(conn, ~p"/sources/#{source}")

      assert redirected_to(conn, 302) =~ "/dashboard"
      flash = Phoenix.Flash.get(conn.assigns.flash, :error)
      assert is_list(flash)
      assert Enum.any?(flash, &(is_binary(&1) and &1 =~ "less than 24 hours"))
    end

    test "deletes source when events are older than 24h", %{conn: conn, source: source} do
      Counters.create(source.token)
      expect(SourceSupervisor, :delete_source, fn _ -> {:ok, source.token} end)

      conn = delete(conn, ~p"/sources/#{source}")

      assert redirected_to(conn, 302) =~ "/dashboard"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Source deleted!"
      refute Sources.get(source.id)
    end
  end

  describe "clear_logs" do
    setup [:create_plan]

    setup %{conn: conn} do
      user = insert(:user)
      insert(:team, user: user)
      source = insert(:source, user: user)

      [conn: login_user(conn, user), user: user, source: source]
    end

    test "clears logs and redirects", %{conn: conn, source: source} do
      expect(SourceSupervisor, :reset_source, fn _ -> {:ok, source.token} end)

      conn = get(conn, ~p"/sources/#{source}/clear")

      assert redirected_to(conn, 302) =~ ~p"/sources/#{source}"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Logs cleared!"
    end
  end

  describe "rejected_logs" do
    setup [:create_plan]

    setup %{conn: conn} do
      user = insert(:user)
      insert(:team, user: user)
      source = insert(:source, user: user)

      [conn: login_user(conn, user), user: user, source: source]
    end

    test "renders rejected logs page", %{conn: conn, source: source} do
      conn = get(conn, ~p"/sources/#{source}/rejected")

      html = html_response(conn, 200)
      assert html =~ source.name
      assert html =~ "clear cache"
    end
  end

  describe "explore" do
    setup [:create_plan]

    setup %{conn: conn} do
      user = insert(:user, provider: "email")
      insert(:team, user: user)
      source = insert(:source, user: user)

      [conn: login_user(conn, user), user: user, source: source]
    end

    test "free plan user gets upgrade message", %{conn: conn, source: source} do
      conn = get(conn, ~p"/sources/#{source}/explore")

      assert redirected_to(conn, 302) =~ ~p"/sources/#{source}"
      flash = Phoenix.Flash.get(conn.assigns.flash, :error)
      assert is_list(flash)
      flash_text = flash |> HTML.Safe.to_iodata() |> IO.iodata_to_binary()
      assert flash_text =~ "upgrade to explore"
    end

    test "non-google provider user gets sign-in message", %{conn: conn, user: user} do
      plan = insert(:plan, name: "Paid", stripe_id: "stripe-paid")
      insert(:billing_account, user: user, stripe_plan_id: plan.stripe_id)
      source = insert(:source, user: user)

      conn = get(conn, ~p"/sources/#{source}/explore")

      assert redirected_to(conn, 302) =~ ~p"/sources/#{source}"
      flash = Phoenix.Flash.get(conn.assigns.flash, :error)
      assert is_list(flash)
      flash_text = flash |> HTML.Safe.to_iodata() |> IO.iodata_to_binary()
      assert flash_text =~ "Sign in with Google"
    end
  end

  describe "update with notifications_every" do
    setup [:create_plan]

    setup %{conn: conn} do
      user = insert(:user)
      insert(:team, user: user)
      source = insert(:source, user: user)

      [conn: login_user(conn, user), user: user, source: source]
    end

    test "updates notification frequency", %{conn: conn, source: source} do
      conn =
        patch(conn, ~p"/sources/#{source}", %{"source" => %{"notifications_every" => "3600000"}})

      assert redirected_to(conn, 302) =~ ~p"/sources/#{source}/edit"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Source updated!"
    end

    test "returns upgrade error when frequency exceeds plan limit", %{conn: conn, source: source} do
      conn =
        patch(conn, ~p"/sources/#{source}", %{"source" => %{"notifications_every" => "1000"}})

      assert redirected_to(conn, 302) =~ ~p"/sources/#{source}/edit"
      flash = Phoenix.Flash.get(conn.assigns.flash, :error)
      assert is_list(flash)
      flash_text = flash |> HTML.Safe.to_iodata() |> IO.iodata_to_binary()
      assert flash_text =~ "upgrade"
    end
  end

  describe "update with drop_lql_string" do
    setup [:create_plan]

    setup %{conn: conn} do
      user = insert(:user)
      insert(:team, user: user)
      source = insert(:source, user: user)
      insert(:source_schema, source: source)

      [conn: login_user(conn, user), user: user, source: source]
    end

    test "updates drop LQL filters successfully", %{conn: conn, source: source} do
      conn =
        patch(conn, ~p"/sources/#{source}", %{
          "source" => %{"drop_lql_string" => "event_message:~\"test\""}
        })

      assert redirected_to(conn, 302) =~ ~p"/sources/#{source}/edit"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Source updated!"
    end

    test "shows error for unknown field in LQL", %{conn: conn, source: source} do
      conn =
        patch(conn, ~p"/sources/#{source}", %{
          "source" => %{"drop_lql_string" => "nonexistent_field:value"}
        })

      assert redirected_to(conn, 302) =~ ~p"/sources/#{source}/edit"
      assert Phoenix.Flash.get(conn.assigns.flash, :error)
    end
  end

  describe "default_search_lql" do
    setup [:create_plan]

    setup %{conn: conn} do
      user = insert(:user)
      insert(:team, user: user)
      source = insert(:source, user: user)
      insert(:source_schema, source: source)

      [conn: login_user(conn, user), user: user, source: source]
    end

    test "updates default search LQL successfully", %{conn: conn, source: source} do
      conn =
        patch(conn, ~p"/sources/#{source}", %{
          "source" => %{"default_search_lql" => "s:m.level"}
        })

      assert redirected_to(conn, 302) =~ ~p"/sources/#{source}/edit"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Source updated!"
      assert Repo.reload(source).default_search_lql == "s:m.level"
    end

    test "shows error for unknown field in default search LQL", %{conn: conn, source: source} do
      conn =
        patch(conn, ~p"/sources/#{source}", %{
          "source" => %{"default_search_lql" => "nonexistent_field:value"}
        })

      assert redirected_to(conn, 302) =~ ~p"/sources/#{source}/edit"

      [flash | _] = Phoenix.Flash.get(conn.assigns.flash, :error)

      assert flash =~ "LQL parser error: path `nonexistent_field`"
    end
  end

  describe "create with session params" do
    setup [:create_plan]

    setup %{conn: conn} do
      user = insert(:user)
      insert(:team, user: user)

      [conn: login_user(conn, user), user: user]
    end

    test "redirects for oauth when oauth_params in session", %{conn: conn, user: _user} do
      conn =
        conn
        |> Plug.Conn.put_session(:oauth_params, %{some: "params"})
        |> post(~p"/sources", %{"source" => %{"name" => "OAuth Source"}})

      assert redirected_to(conn, 302)
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Source created!"
      assert Sources.get_by(name: "OAuth Source")
    end
  end

  describe "managed by IaC" do
    @notice "Managed by logflare-iac. Change it in code, not here."

    setup [:create_plan]

    setup %{conn: conn} do
      user = insert(:user)
      insert(:team, user: user)

      source =
        insert(:source,
          user: user,
          managed_by: "logflare-iac",
          slack_hook_url: "https://hooks.slack.com/test"
        )

      [conn: login_user(conn, user), user: user, source: source]
    end

    test "edit page shows the notice, disables the forms and hides delete", %{
      conn: conn,
      source: source
    } do
      html =
        conn
        |> get(~p"/sources/#{source}/edit")
        |> html_response(200)
        |> Floki.parse_document!()

      assert html |> Floki.find("#managed-notice") |> Floki.text() =~ @notice
      assert [_, _] = Floki.find(html, "fieldset[disabled]")
      assert [unlock] = Floki.find(html, "#managed-unlock[data-confirm]")
      assert Floki.attribute(unlock, "data-method") == ["post"]
      assert Floki.attribute(unlock, "data-to") == [~p"/sources/#{source}/unlock"]
      assert Floki.find(html, "fieldset[disabled] #managed-unlock") == []
      assert Floki.find(html, "img[alt='Add to Slack']") == []
      refute Floki.text(html) =~ "Delete Source"
      refute Floki.text(html) =~ "Delete Slack webhook"
    end

    for source_params <- [
          %{"name" => "changed"},
          %{"notifications_every" => "60000"},
          %{"drop_lql_string" => "testing"},
          %{"default_search_lql" => "testing"},
          %{"lock_schema" => "true"}
        ] do
      test "update with #{inspect(Map.keys(source_params))} is refused", %{
        conn: conn,
        source: source
      } do
        conn =
          patch(conn, ~p"/sources/#{source}", %{"source" => unquote(Macro.escape(source_params))})

        assert redirected_to(conn, 302) == ~p"/sources/#{source}/edit"
        assert error_flash(conn) == @notice

        reloaded = Sources.get_by(id: source.id)
        assert reloaded.name == source.name
        assert reloaded.notifications_every == source.notifications_every
        assert reloaded.lock_schema == source.lock_schema
        assert reloaded.drop_lql_string == source.drop_lql_string
        assert reloaded.default_search_lql == source.default_search_lql
      end
    end

    test "delete and force delete are refused", %{user: user, source: source} do
      for path <- [~p"/sources/#{source}", ~p"/sources/#{source}/force-delete"] do
        conn = build_conn() |> login_user(user) |> delete(path)

        assert redirected_to(conn, 302) == ~p"/sources/#{source}/edit"
        assert error_flash(conn) == @notice
      end

      assert Sources.get(source.id)
    end

    test "delete Slack hook is refused", %{conn: conn, source: source} do
      conn = get(conn, ~p"/sources/#{source}/delete-slack-hook")

      assert error_flash(conn) == @notice
      assert Sources.get_by(id: source.id).slack_hook_url == source.slack_hook_url
    end

    test "the copy path button is not disabled", %{conn: conn, user: user} do
      source = insert(:source, user: user, managed_by: "logflare-iac", public_token: "public")

      html =
        conn
        |> get(~p"/sources/#{source}/edit")
        |> html_response(200)
        |> Floki.parse_document!()

      assert [_button] = Floki.find(html, "button#copy-path")
      assert Floki.find(html, "fieldset[disabled] #copy-path") == []
      assert Floki.find(html, "fieldset[disabled] input[name='source[public_token]']") != []
    end

    test "the notice links managed_by_url", %{conn: conn, user: user} do
      source =
        insert(:source,
          user: user,
          managed_by: "logflare-iac",
          managed_by_url: "https://github.com/acme/infra"
        )

      html =
        conn
        |> get(~p"/sources/#{source}/edit")
        |> html_response(200)
        |> Floki.parse_document!()

      assert [link] = Floki.find(html, "#managed-notice a[target=_blank]")
      assert Floki.attribute(link, "href") == ["https://github.com/acme/infra"]
      assert Floki.attribute(link, "rel") == ["noopener noreferrer"]
    end

    test "unlock clears the fields, then the source can be edited", %{conn: conn, user: user} do
      source =
        insert(:source,
          user: user,
          managed_by: "logflare-iac",
          managed_by_url: "https://github.com/acme/infra"
        )

      conn = post(conn, ~p"/sources/#{source}/unlock")

      assert redirected_to(conn, 302) == ~p"/sources/#{source}/edit"
      assert %{managed_by: nil, managed_by_url: nil} = Sources.get_by(id: source.id)

      html =
        build_conn()
        |> login_user(user)
        |> get(~p"/sources/#{source}/edit")
        |> html_response(200)
        |> Floki.parse_document!()

      assert Floki.find(html, "#managed-notice") == []
      assert Floki.find(html, "fieldset[disabled]") == []

      build_conn()
      |> login_user(user)
      |> patch(~p"/sources/#{source}", %{"source" => %{"name" => "renamed"}})

      assert Sources.get_by(id: source.id).name == "renamed"
    end

    test "unlock is refused for a source of another user", %{source: source} do
      other = insert(:user)
      insert(:team, user: other)

      conn = build_conn() |> login_user(other) |> post(~p"/sources/#{source}/unlock")

      assert conn.status == 404
      assert Sources.get_by(id: source.id).managed_by == "logflare-iac"
    end

    test "an unmanaged source has no Unlock button", %{conn: conn, user: user} do
      source = insert(:source, user: user)

      html =
        conn
        |> get(~p"/sources/#{source}/edit")
        |> html_response(200)
        |> Floki.parse_document!()

      assert Floki.find(html, "#managed-notice") == []
      assert Floki.find(html, "#managed-unlock") == []
    end

    test "delete of an unmanaged sink is refused while a managed source routes into it", %{
      user: user,
      source: managed
    } do
      Repo.update!(
        Ecto.Changeset.change(managed, managed_by_url: "https://github.com/acme/infra")
      )

      sink = insert(:source, user: user)
      rule = insert(:rule, source: managed, sink: sink.token, lql_string: "testing")

      reject(&SourceSupervisor.delete_source/1)

      for path <- [~p"/sources/#{sink}", ~p"/sources/#{sink}/force-delete"] do
        conn = build_conn() |> login_user(user) |> delete(path)

        assert redirected_to(conn, 302) == ~p"/sources/#{sink}/edit"
        message = error_flash(conn)

        assert message =~
                 "Managed resources depend on this source: source &quot;#{managed.name}&quot;"

        assert message =~ ~s(<a href="https://github.com/acme/infra")
      end

      assert Sources.get(sink.id)
      assert Logflare.Rules.get_rule(rule.id)
    end

    test "a managed source in another account does not block the delete of a sink", %{
      user: user
    } do
      sink = insert(:source, user: user)
      foreign = insert(:source, user: insert(:user), managed_by: "other-tool")
      insert(:rule, source: foreign, sink: sink.token, lql_string: "testing")

      expect(SourceSupervisor, :delete_source, fn _token -> {:ok, sink.token} end)

      conn = build_conn() |> login_user(user) |> delete(~p"/sources/#{sink}/force-delete")

      assert redirected_to(conn, 302) == ~p"/dashboard"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Source deleted!"
      refute Sources.get(sink.id)
    end

    test "the UI cannot set managed_by on an unmanaged source", %{conn: conn, user: user} do
      source = insert(:source, user: user)

      patch(conn, ~p"/sources/#{source}", %{
        "source" => %{"name" => "renamed", "managed_by" => "someone"}
      })

      reloaded = Sources.get_by(id: source.id)
      assert reloaded.name == "renamed"
      assert reloaded.managed_by == nil
    end
  end

  defp error_flash(conn) do
    conn.assigns.flash
    |> Phoenix.Flash.get(:error)
    |> HTML.safe_to_string()
  end

  defp create_plan(_) do
    insert(:plan, name: "Free")

    :ok
  end

  defp old_setup(_) do
    u1 = insert(:user)
    u2 = insert(:user)
    Teams.create_team(u1, %{name: "u1 team"})
    Teams.create_team(u2, %{name: "u2 team"})

    s1 = insert(:source, public_token: TestUtils.random_string(), user_id: u1.id)
    s2 = insert(:source, user_id: u1.id)
    s3 = insert(:source, user_id: u2.id)

    users = [u1, u2]
    sources = [s1, s2, s3]

    {:ok, users: users, sources: sources}
  end
end
