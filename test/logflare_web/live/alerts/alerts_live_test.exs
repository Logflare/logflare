defmodule LogflareWeb.AlertsLiveTest do
  use LogflareWeb.ConnCase

  alias Logflare.Alerting
  alias Logflare.Backends.Adaptor.WebhookAdaptor
  alias Logflare.Backends.Adaptor.SlackAdaptor

  @update_attrs %{
    name: "some updated name",
    description: "some updated description",
    cron: "2 * * * * *",
    query: "select another from `my-source`",
    slack_hook_url: "some updated slack_hook_url",
    webhook_notification_url: "some updated webhook_notification_url"
  }

  setup %{conn: conn} do
    insert(:plan, name: "Free")
    user = insert(:user)
    team = insert(:team, user: user)
    conn = login_user(conn, user)
    [user: user, team: team, conn: conn]
  end

  defp create_alert_query(%{user: user}) do
    %{alert_query: insert(:alert, user_id: user.id)}
  end

  describe "unauthorized" do
    test "redirects when accessing alert that doesn't belong to user", %{conn: conn} do
      user = insert(:user)
      other_user = insert(:user)
      alert = insert(:alert, user: other_user)

      conn =
        conn
        |> login_user(user)
        |> get(~p"/alerts/#{alert.id}")

      assert redirected_to(conn, 302) =~ "/alerts"
    end

    test "attacker cannot delete another user's alert", %{conn: conn} do
      attacker = insert(:user, endpoints_beta: true)
      victim = insert(:user)
      alert = insert(:alert, user: victim)

      {:ok, view, _html} =
        conn
        |> login_user(attacker)
        |> live_with_redirect(~p"/alerts")

      render_hook(view, "delete", %{"alert_id" => to_string(alert.id)})

      assert Logflare.Alerting.get_alert_query!(alert.id)
    end

    test "attacker cannot attach another user's backend to their own alert", %{conn: conn} do
      attacker = insert(:user)
      victim = insert(:user)
      attacker_alert = insert(:alert, user: attacker)
      victim_backend = insert(:backend, user: victim, type: :incidentio)

      {:ok, view, _html} =
        conn
        |> login_user(attacker)
        |> live_with_redirect(~p"/alerts/#{attacker_alert.id}")

      render_hook(view, "add-backend", %{
        "backend" => %{"backend_id" => to_string(victim_backend.id)}
      })

      alert =
        Logflare.Alerting.get_alert_query!(attacker_alert.id)
        |> Logflare.Alerting.preload_alert_query()

      refute Enum.any?(alert.backends, &(&1.id == victim_backend.id))
      assert alert.backends == []
    end

    test "attacker cannot detach another user's backend by id", %{conn: conn} do
      attacker = insert(:user)
      victim = insert(:user)
      attacker_alert = insert(:alert, user: attacker)
      victim_backend = insert(:backend, user: victim, type: :incidentio)
      victim_alert = insert(:alert, user: victim, backends: [victim_backend])

      {:ok, view, _html} =
        conn
        |> login_user(attacker)
        |> live_with_redirect(~p"/alerts/#{attacker_alert.id}")

      render_hook(view, "remove-backend", %{"backend_id" => to_string(victim_backend.id)})

      victim_alert =
        Logflare.Alerting.get_alert_query!(victim_alert.id)
        |> Logflare.Alerting.preload_alert_query()

      assert Enum.any?(victim_alert.backends, &(&1.id == victim_backend.id))
      assert length(victim_alert.backends) == 1
    end
  end

  describe "team member access" do
    setup %{conn: conn} do
      owner = insert(:user)
      team = insert(:team, user: owner)
      member = insert(:team_user, team: team)
      alert = insert(:alert, user: owner)

      invited_team = insert(:team)
      insert(:team_user, team: invited_team, email: owner.email)

      {:ok, view, _html} =
        conn |> login_user(owner, member) |> live(~p"/alerts/#{alert.id}?t=#{team.id}")

      [
        view: view,
        owner: owner,
        member: member,
        alert: alert,
        invited_team: invited_team
      ]
    end

    test "can attach a team backend", %{view: view, owner: owner, alert: alert} do
      team_backend = insert(:backend, user: owner, type: :incidentio)

      add_backend(view, team_backend)

      assert alert_backend_ids(alert) == [team_backend.id]
    end

    test "cannot attach a backend only the team owner can access", %{
      view: view,
      alert: alert,
      invited_team: invited_team
    } do
      invited_backend = insert(:backend, user: invited_team.user, type: :incidentio)

      assert add_backend(view, invited_backend) =~ "Backend not found"
      assert alert_backend_ids(alert) == []
    end

    test "can attach a backend from another team the member belongs to", %{
      view: view,
      member: member,
      alert: alert
    } do
      member_team = insert(:team)
      insert(:team_user, team: member_team, email: member.email)
      member_team_backend = insert(:backend, user: member_team.user, type: :incidentio)

      add_backend(view, member_team_backend)

      assert alert_backend_ids(alert) == [member_team_backend.id]
    end

    test "an owner viewing a team they were invited to can attach its backends", %{
      conn: conn,
      owner: owner,
      invited_team: invited_team
    } do
      invited_alert = insert(:alert, user: invited_team.user)
      invited_backend = insert(:backend, user: invited_team.user, type: :incidentio)

      {:ok, view, _html} =
        conn
        |> login_user(owner)
        |> live(~p"/alerts/#{invited_alert.id}?t=#{invited_team.id}")

      add_backend(view, invited_backend)

      assert alert_backend_ids(invited_alert) == [invited_backend.id]
    end

    test "an owner on their home team can attach a backend from a team they were invited to", %{
      conn: conn,
      owner: owner,
      alert: alert,
      invited_team: invited_team
    } do
      invited_backend = insert(:backend, user: invited_team.user, type: :incidentio)

      {:ok, view, _html} =
        conn
        |> login_user(owner)
        |> live_with_redirect(~p"/alerts/#{alert.id}")

      add_backend(view, invited_backend)

      assert alert_backend_ids(alert) == [invited_backend.id]
    end

    test "can remove a backend attached from another team the member belongs to", %{
      view: view,
      member: member,
      alert: alert
    } do
      member_team = insert(:team)
      insert(:team_user, team: member_team, email: member.email)
      member_team_backend = insert(:backend, user: member_team.user, type: :incidentio)
      add_backend(view, member_team_backend)

      render_hook(view, "remove-backend", %{"backend_id" => to_string(member_team_backend.id)})

      assert alert_backend_ids(alert) == []
    end

    test "removing a backend that is not attached to the alert shows a not found message", %{
      view: view,
      owner: owner,
      alert: alert
    } do
      team_backend = insert(:backend, user: owner, type: :incidentio)

      assert render_hook(view, "remove-backend", %{"backend_id" => to_string(team_backend.id)}) =~
               "Backend not found"

      assert alert_backend_ids(alert) == []
    end

    test "submitting without choosing a backend shows a not found message", %{
      view: view,
      alert: alert
    } do
      assert render_hook(view, "add-backend", %{"backend" => %{"backend_id" => ""}}) =~
               "Backend not found"

      assert alert_backend_ids(alert) == []
    end

    defp add_backend(view, backend) do
      render_hook(view, "add-backend", %{"backend" => %{"backend_id" => to_string(backend.id)}})
    end

    defp alert_backend_ids(alert) do
      alert.id
      |> Alerting.get_alert_query!()
      |> Alerting.preload_alert_query()
      |> Map.fetch!(:backends)
      |> Enum.map(& &1.id)
    end
  end

  describe "Index" do
    setup [:create_alert_query]

    test "mounts successfully with user_id from session", %{conn: conn, user: user} do
      # This reproduces a bug where list_sources_by_user/1 expects an integer
      conn = Plug.Test.init_test_session(conn, %{"user_id" => Integer.to_string(user.id)})

      assert {:ok, _view, html} = live_with_redirect(conn, ~p"/alerts")
      assert html =~ "Alerts"
    end

    test "lists all alert_queries", %{conn: conn, alert_query: alert_query, team: team} do
      {:ok, view, html} = live_with_redirect(conn, ~p"/alerts")
      assert html =~ alert_query.name
      assert html =~ "Alerts"
      # link to show
      view
      |> element("ul li a", alert_query.name)
      |> render_click()

      assert_patched(view, "/alerts/#{alert_query.id}?t=#{team.id}")
      assert has_element?(view, "h1,h2,h3,h4,h5", alert_query.name)
      assert has_element?(view, "p", alert_query.description)
      assert has_element?(view, "code", alert_query.query)
    end

    test "can attach new backend to the alert query", %{
      conn: conn,
      user: user,
      team: team,
      alert_query: alert_query
    } do
      backend = insert(:backend, user: user)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      # toggle open the backend form
      view
      |> element("button", "Add Backend")
      |> render_click()

      assert view
             |> element("form#backend")
             |> render_submit(%{
               backend: %{backend_id: backend.id}
             }) =~ "Backend added successfully"

      html = render(view)
      assert html =~ backend.name

      # nav to show backend page
      view
      |> element("a", backend.name)
      |> render_click()

      assert_patched(view, ~p"/backends/#{backend.id}?t=#{team.id}")
      assert render(view) =~ alert_query.name
    end

    test "validates query", %{conn: conn} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/new")

      valid_query = "select current_timestamp() as my_time"
      invalid_query = "bad_query"

      assert view
             |> element("form#alert")
             |> render_change(%{
               alert: %{
                 query: invalid_query
               }
             }) =~ "SQL Parse error!"

      refute view
             |> element("form#alert")
             |> render_change(%{
               alert: %{
                 query: valid_query
               }
             }) =~ "SQL Parse error!"

      unformatted_query = "select @my_param as valid"
      {:ok, formatted_query} = Logflare.Sql.format(unformatted_query)

      assert view
             |> element("form#alert")
             |> render_submit(%{
               action: "format",
               alert: %{
                 name: "draft alert",
                 cron: "*/5 * * * *",
                 description: "draft description",
                 query: unformatted_query
               }
             }) =~ formatted_query

      refute render(view) =~ "can't be blank"
      assert changeset_field(view, :name) == "draft alert"
      assert changeset_field(view, :cron) == "*/5 * * * *"
      assert changeset_field(view, :description) == "draft description"
    end

    test "show for nonexistent query", %{conn: conn, team: team, alert_query: alert_query} do
      assert {:ok, _} = Logflare.Alerting.delete_alert_query(alert_query)

      assert {:error, {:live_redirect, %{flash: %{"info" => "Alert not found" <> _}}}} =
               live(conn, ~p"/alerts/#{alert_query.id}?t=#{team.id}")
    end

    test "adds team param from alert resource", %{conn: conn, user: user} do
      other_user = insert(:user)
      other_team = insert(:team, user: other_user)
      insert(:team_user, team: other_team, email: user.email)
      alert_query = insert(:alert, user: other_user)
      expected_path = "/alerts/#{alert_query.id}?t=#{other_team.id}"

      assert {:error, {:live_redirect, %{to: ^expected_path}}} =
               live(conn, ~p"/alerts/#{alert_query.id}")
    end

    test "updates team param from alert resource", %{conn: conn, user: user, team: team} do
      other_user = insert(:user)
      other_team = insert(:team, user: other_user)
      alert_query = insert(:alert, user: other_user)
      insert(:team_user, team: other_team, email: user.email)

      expected_path = "/alerts/#{alert_query.id}?t=#{other_team.id}"

      assert {:error, {:live_redirect, %{to: ^expected_path}}} =
               live(conn, ~p"/alerts/#{alert_query.id}?t=#{team.id}")
    end

    test "can remove backend from the alert query", %{
      conn: conn,
      user: user,
      alert_query: alert_query
    } do
      backend = insert(:backend, user: user, alert_queries: [alert_query])
      {:ok, view, html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")
      assert html =~ backend.name

      view
      |> element("button", "Remove backend")
      |> render_click() =~ "Backend removed successfully"

      refute has_element?(view, "*", backend.name)
    end

    test "saves new alert_query", %{conn: conn, user: user} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts")
      user = Logflare.Repo.preload(user, :team)

      assert view
             |> element("a", "New alert")
             |> render_click() =~ ~r/\~\/.+alerts.+\/new/

      assert_patch(view, "/alerts/new?t=#{user.team.id}")

      new_query = "select current_timestamp() as my_time"

      assert view
             |> element("form#alert")
             |> render_submit(%{
               alert: %{
                 description: "some description",
                 name: "some alert query",
                 query: new_query,
                 cron: "0 0 * * * *",
                 language: "bq_sql"
               }
             }) =~ "Successfully created alert"

      # redirected to :show
      assert assert_patch(view) =~ ~r/\/alerts\/\S+/
      html = render(view)
      assert html =~ "some description"
      assert html =~ "some alert query"
      assert html =~ new_query
    end

    test "saves new alert_query with errors, shows flash message", %{conn: conn, user: user} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts")
      user = Logflare.Repo.preload(user, :team)

      assert view
             |> element("a", "New alert")
             |> render_click() =~ ~r/\~\/.+alerts.+\/new/

      assert_patch(view, "/alerts/new?t=#{user.team.id}")

      assert view
             |> element("form#alert")
             |> render_submit(%{
               alert: %{
                 description: "some description",
                 name: "some alert query",
                 query: "select current_timestamp() from `error query",
                 cron: "0 0 * * * *",
                 language: "bq_sql"
               }
             }) =~ "Could not create alert"

      assert view |> has_element?("form#alert")
    end

    test "update alert_query", %{conn: conn, alert_query: alert_query} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts")

      view
      |> element("li a", alert_query.name)
      |> render_click()

      view
      |> element("a", "edit")
      |> render_click()

      view
      |> element("form#alert")
      |> render_submit(%{
        alert: @update_attrs
      }) =~ "updated successfully"

      html = render(view)
      assert html =~ @update_attrs.name
      assert html =~ @update_attrs.query
      refute html =~ alert_query.name
      refute html =~ alert_query.query
    end

    test "deletes alert_query in listing", %{conn: conn, alert_query: alert_query, team: team} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}/edit")

      assert {:error, {:live_redirect, %{to: "/alerts?t=" <> _}}} =
               view
               |> element("button", "Delete")
               |> render_click()

      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts?t=#{team.id}")
      refute view |> has_element?("li", alert_query.name)
    end

    test "remove slack hook", %{conn: conn, alert_query: alert_query} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      assert view
             |> element("button", "Remove Slack")
             |> render_click() =~ "Slack notifications have been removed"

      assert view
             |> element("img[alt='Add to Slack']")
             |> has_element?()
    end
  end

  describe "running alerts" do
    setup [:create_alert_query]

    setup do
      WebhookAdaptor.Client
      |> stub(:send, fn _ -> {:ok, %Tesla.Env{}} end)

      SlackAdaptor.Client
      |> stub(:send, fn _, _ -> {:ok, %Tesla.Env{}} end)

      :ok
    end

    test "run query - results returned", %{conn: conn, alert_query: alert_query} do
      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response([%{"testing" => "results-123"}])}
      end)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      assert view
             |> element("button", "Run query")
             |> render_click() =~ "Query executed successfully. Alert will fire."
    end

    test "run query - no results", %{conn: conn, alert_query: alert_query} do
      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response([])}
      end)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      html =
        view
        |> element("button", "Run query")
        |> render_click()

      assert html =~ "No results from query. Alert will not fire."
    end

    test "unclassified BQ errors display a generic message", %{
      conn: conn,
      alert_query: alert_query
    } do
      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:error, TestUtils.gen_bq_error("some error")}
      end)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      html =
        view
        |> element("button", "Run query")
        |> render_click()

      assert html =~ "Backend error! Retry your query. Please contact support if this continues."
      refute html =~ "some error"
    end
  end

  describe "run query" do
    setup [:create_alert_query]

    test "rows are displayed", %{conn: conn, alert_query: alert_query} do
      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, opts ->
        assert [body: %_{useQueryCache: false}] = opts
        {:ok, TestUtils.gen_bq_response([%{"testing" => "results-123"}])}
      end)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      assert view
             |> element("button", "Run query")
             |> render_click() =~ "results-123"

      assert view |> render() =~ ~r/1 .+ processed/
    end

    test "missing field errors are displayed with user-facing message", %{
      conn: conn,
      alert_query: alert_query
    } do
      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:error, TestUtils.gen_bq_error("Unrecognized name: notthere at [1:8]")}
      end)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      assert view
             |> element("button", "Run query")
             |> render_click() =~
               "Field &quot;notthere&quot; does not exist."
    end

    test "test query from edit page uses the submitted query", %{
      conn: conn,
      alert_query: alert_query
    } do
      test_query = "select current_timestamp() as test_col"

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, opts ->
        assert [body: %_{query: query}] = opts
        assert query =~ "current_timestamp()"
        {:ok, TestUtils.gen_bq_response([%{"test_col" => "edit-results"}])}
      end)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}/edit")

      html =
        view
        |> element("form#alert")
        |> render_submit(%{
          action: "test-query",
          alert: %{
            name: "draft edit alert",
            cron: "*/5 * * * *",
            query: test_query
          }
        })

      assert html =~ "Query executed successfully"
      assert html =~ "edit-results"
      assert html =~ test_query
      assert changeset_field(view, :name) == "draft edit alert"
      assert changeset_field(view, :cron) == "*/5 * * * *"
    end

    test "test query from edit page handles SQL validation errors", %{
      conn: conn,
      alert_query: alert_query
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}/edit")

      html =
        view
        |> element("form#alert")
        |> render_submit(%{
          action: "test-query",
          alert: %{query: "select * from `my-source`"}
        })

      assert html =~ "Error when running query: restricted wildcard (*) in a result column"
    end

    test "test query from new page uses the submitted query", %{conn: conn} do
      test_query = "select current_timestamp() as test_col"

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, opts ->
        assert [body: %_{query: query}] = opts
        assert query =~ "current_timestamp()"
        {:ok, TestUtils.gen_bq_response([%{"test_col" => "new-results"}])}
      end)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/new")

      html =
        view
        |> element("form#alert")
        |> render_submit(%{
          action: "test-query",
          alert: %{
            name: "draft new alert",
            cron: "*/5 * * * *",
            query: test_query
          }
        })

      assert html =~ "Query executed successfully"
      assert html =~ "new-results"
      assert html =~ test_query
      assert changeset_field(view, :name) == "draft new alert"
      assert changeset_field(view, :cron) == "*/5 * * * *"
    end

    test "No rows returned", %{conn: conn, alert_query: alert_query} do
      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response([])}
      end)

      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      assert view
             |> element("button", "Run query")
             |> render_click() =~ "No results from query"
    end
  end

  describe "execution history" do
    setup [:create_alert_query]

    defp insert_oban_job(alert_query, attrs) do
      now = DateTime.utc_now()

      defaults = %{
        state: "completed",
        queue: "alerts",
        worker: "Logflare.Alerting.AlertWorker",
        args: %{"alert_query_id" => alert_query.id, "scheduled_at" => DateTime.to_iso8601(now)},
        meta: %{},
        attempted_at: now,
        completed_at: now,
        scheduled_at: now,
        attempted_by: ["test_node"],
        max_attempts: 1
      }

      merged = Map.merge(defaults, attrs)

      %Oban.Job{}
      |> Ecto.Changeset.change(merged)
      |> Logflare.Repo.insert!()
    end

    test "displays past executions with results", %{
      conn: conn,
      alert_query: alert_query
    } do
      _job =
        insert_oban_job(alert_query, %{
          meta: %{
            "result" => %{
              "fired" => true,
              "rows" => [%{"col_a" => "val1", "col_b" => "val2"}],
              "total_bytes_processed" => 1_073_741_824,
              "total_rows" => 1
            }
          }
        })

      {:ok, view, html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      assert html =~ "Past Executions"
      assert html =~ "Fired"
      assert html =~ "1"
      assert html =~ "1.00 GB"

      # Click View Results to open modal
      view
      |> element("button", "View Results")
      |> render_click()

      html = render(view)
      assert html =~ "Execution Results"
      assert html =~ "col_a"
      assert html =~ "col_b"
      assert html =~ "val1"
      assert html =~ "val2"
      # show oban job attempted by node name
      assert html =~ "test_node"
    end

    test "displays not fired status", %{conn: conn, alert_query: alert_query} do
      insert_oban_job(alert_query, %{
        meta: %{"result" => %{"fired" => false, "rows" => []}}
      })

      {:ok, _view, html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      assert html =~ "Not Fired"
    end

    test "hides scheduled jobs toggle when no future jobs exist", %{
      conn: conn,
      alert_query: alert_query
    } do
      # Only insert a past job, no future jobs
      insert_oban_job(alert_query, %{
        state: "completed",
        meta: %{"result" => %{"fired" => false, "rows" => []}}
      })

      {:ok, _view, html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      assert html =~ "Past Executions"
      refute html =~ "Show scheduled jobs"
    end

    test "displays scheduled (future) jobs", %{conn: conn, alert_query: alert_query} do
      future_time = DateTime.add(DateTime.utc_now(), 3600, :second)

      insert_oban_job(alert_query, %{
        state: "scheduled",
        scheduled_at: future_time,
        completed_at: nil,
        attempted_at: nil,
        attempted_by: nil
      })

      {:ok, view, html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      assert html =~ "Execution History"

      # Toggle to show scheduled jobs
      view
      |> element("button", "Show scheduled jobs")
      |> render_click()

      html = render(view)
      assert html =~ "Upcoming Jobs"
      assert html =~ "scheduled"
    end

    test "displays error reason for failed jobs", %{
      conn: conn,
      alert_query: alert_query
    } do
      insert_oban_job(alert_query, %{
        state: "discarded",
        meta: %{"reason" => "BigQuery error: table not found"}
      })

      {:ok, _view, html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      assert html =~ "BigQuery error: table not found"
    end

    test "truncates long error reason with popover", %{
      conn: conn,
      alert_query: alert_query
    } do
      long_reason = String.duplicate("a", 120)

      insert_oban_job(alert_query, %{
        state: "discarded",
        meta: %{"reason" => long_reason}
      })

      {:ok, _view, html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      # Should show truncated text
      assert html =~ String.slice(long_reason, 0, 80) <> "..."
      # Full reason should be in data-content for popover
      assert html =~ "data-content=\"#{long_reason}\""
    end

    test "pagination works for past executions", %{
      conn: conn,
      alert_query: alert_query,
      team: team
    } do
      # Insert 25 completed jobs (page size is 20, so 2 pages)
      for i <- 1..25 do
        scheduled_at = DateTime.add(DateTime.utc_now(), -i * 60, :second)

        insert_oban_job(alert_query, %{
          args: %{
            "alert_query_id" => alert_query.id,
            "scheduled_at" => DateTime.to_iso8601(scheduled_at)
          },
          scheduled_at: scheduled_at,
          completed_at: DateTime.add(scheduled_at, 5, :second),
          attempted_at: scheduled_at,
          meta: %{"result" => %{"fired" => false, "rows" => [], "total_rows" => 0}}
        })
      end

      {:ok, view, html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      # Should show pagination and 25 total entries
      assert html =~ "Past Executions (25)"
      # Should have pagination links
      assert html =~ "page-item"

      view
      |> element("a.page-link", "2")
      |> render_click()

      # Navigate to page 2 via live_patch
      assert_patch(view, ~p"/alerts/#{alert_query.id}?t=#{team.id}&page=2")
    end
  end

  describe "enabled field" do
    setup [:create_alert_query]

    for {operation, attrs, expected_count} <- [
          {:disable, %{"enabled" => "false"}, 0},
          {:reschedule, %{"cron" => "7 */6 * * *"}, 5}
        ] do
      @save_attrs attrs
      @expected_count expected_count

      test "#{operation} saves read upcoming jobs from primary and past jobs from a replica", %{
        conn: conn,
        alert_query: alert_query
      } do
        :ok = Alerting.schedule_alert(alert_query)
        old_jobs = Alerting.list_future_jobs(alert_query.id)
        assert length(old_jobs) == 5
        old_ids = MapSet.new(old_jobs, & &1.id)

        {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}/edit")
        observer = self()
        liveview_pid = view.pid
        telemetry_ref = make_ref()

        :ok =
          :telemetry.attach(
            telemetry_ref,
            [:logflare, :repo, :replica_route],
            fn _event, _measurements, _metadata, _config ->
              send(observer, {telemetry_ref, self()})
            end,
            nil
          )

        on_exit(fn -> :telemetry.detach(telemetry_ref) end)

        view
        |> element("form#alert")
        |> render_submit(%{"alert" => @save_attrs})

        assert_patch(view)
        html = render(view)
        assert html =~ "Successfully updated alert"
        jobs = Alerting.list_future_jobs(alert_query.id)
        assert length(jobs) == @expected_count
        assert Enum.all?(jobs, fn job -> not MapSet.member?(old_ids, job.id) end)

        if jobs == [] do
          refute html =~ "Upcoming Jobs"
        else
          html = view |> element("button[phx-click='toggle-execution-history']") |> render_click()

          for job <- jobs do
            assert html =~ Calendar.strftime(job.scheduled_at, "%Y-%m-%d %H:%M:%S UTC")
          end
        end

        assert_received {^telemetry_ref, ^liveview_pid}
        refute_received {^telemetry_ref, ^liveview_pid}
      end
    end

    test "edit form shows enabled checkbox", %{conn: conn, alert_query: alert_query} do
      {:ok, _view, html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}/edit")
      assert html =~ "enabled-checkbox"
      assert html =~ "Enabled"
    end

    test "show page displays Enabled badge", %{conn: conn, alert_query: alert_query} do
      {:ok, _view, html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")
      assert html =~ "Enabled"
    end

    test "show page toggle disables an enabled alert and unschedules its jobs", %{
      conn: conn,
      alert_query: alert_query
    } do
      :ok = Alerting.schedule_alert(alert_query)
      assert length(Alerting.list_future_jobs(alert_query.id)) == 5

      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      html = view |> element("input[phx-click='toggle-enabled']") |> render_click()

      assert html =~ "Alert disabled"
      refute view |> element("input[phx-click='toggle-enabled'][checked]") |> has_element?()
      refute Alerting.get_alert_query_by(id: alert_query.id).enabled
      assert Alerting.list_future_jobs(alert_query.id) == []
    end

    test "show page toggle enables a disabled alert and schedules its jobs", %{
      conn: conn,
      user: user
    } do
      alert_query = insert(:alert, user_id: user.id, enabled: false)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      refute view |> element("input[phx-click='toggle-enabled'][checked]") |> has_element?()

      html = view |> element("input[phx-click='toggle-enabled']") |> render_click()

      assert html =~ "Alert enabled"
      assert view |> element("input[phx-click='toggle-enabled'][checked]") |> has_element?()
      assert Alerting.get_alert_query_by(id: alert_query.id).enabled
      assert length(Alerting.list_future_jobs(alert_query.id)) == 5
    end

    test "toggle checkbox carries the target state and renders from @alert.enabled", %{
      conn: conn,
      alert_query: alert_query
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      assert has_element?(
               view,
               "input[phx-click='toggle-enabled'][phx-value-enabled='false'][checked]"
             )
    end

    test "toggle applies the clicked target, not the inverse of the stored state", %{
      conn: conn,
      alert_query: alert_query
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")
      {:ok, _} = Alerting.update_alert_query(alert_query, %{enabled: false})

      html = render_hook(view, "toggle-enabled", %{"enabled" => "false"})

      assert html =~ "Alert disabled"
      refute Alerting.get_alert_query_by(id: alert_query.id).enabled
      refute has_element?(view, "input[phx-click='toggle-enabled'][checked]")
    end

    test "toggle ignores a missing or invalid target", %{conn: conn, alert_query: alert_query} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      render_hook(view, "toggle-enabled", %{})
      render_hook(view, "toggle-enabled", %{"enabled" => "nope"})

      assert Alerting.get_alert_query_by(id: alert_query.id).enabled
      assert has_element?(view, "input[phx-click='toggle-enabled'][checked]")
    end

    test "toggle flashes instead of crashing when the alert was deleted", %{
      conn: conn,
      alert_query: alert_query
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")
      {:ok, _} = Alerting.delete_alert_query(alert_query)

      assert render_hook(view, "toggle-enabled", %{"enabled" => "false"}) =~ "Alert not found."
    end

    test "failed toggle flashes the error and keeps the checkbox state", %{
      conn: conn,
      alert_query: alert_query
    } do
      alert_query |> Ecto.Changeset.change(query: nil) |> Logflare.Repo.update!()
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      html = render_hook(view, "toggle-enabled", %{"enabled" => "false"})

      assert html =~ "Failed to update alert"
      assert Alerting.get_alert_query_by(id: alert_query.id).enabled

      assert has_element?(
               view,
               "input[phx-click='toggle-enabled'][phx-value-enabled='false'][checked]"
             )
    end

    test "index shows the enabled state of each alert", %{
      conn: conn,
      user: user,
      alert_query: enabled_alert
    } do
      disabled_alert = insert(:alert, user_id: user.id, enabled: false)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts")

      assert view |> element("#alert-#{enabled_alert.id} .badge", "Enabled") |> has_element?()
      refute view |> element("#alert-#{enabled_alert.id} .badge", "Disabled") |> has_element?()
      assert view |> element("#alert-#{disabled_alert.id} .badge", "Disabled") |> has_element?()
      refute view |> element("#alert-#{disabled_alert.id} .badge", "Enabled") |> has_element?()
    end

    test "index shows Disabled badge for disabled alert", %{conn: conn, user: user} do
      _disabled_alert = insert(:alert, user_id: user.id, enabled: false, name: "Disabled Alert")
      {:ok, _view, html} = live_with_redirect(conn, ~p"/alerts")
      assert html =~ "Disabled Alert"
      assert html =~ "Disabled"
    end
  end

  describe "resolving team context" do
    setup %{user: user, team: team} do
      team_user = insert(:team_user, team: team)
      alert_query = insert(:alert, user_id: user.id)

      [team_user: team_user, alert_query: alert_query]
    end

    test "team user can list alerts", %{
      conn: conn,
      user: user,
      team_user: team_user,
      alert_query: alert_query
    } do
      {:ok, _view, html} =
        conn
        |> login_user(user, team_user)
        |> live_with_redirect(~p"/alerts", bypass_team_param: true)

      assert html =~ alert_query.name
    end

    test "team user can view alert", %{
      conn: conn,
      user: user,
      team_user: team_user,
      alert_query: alert_query
    } do
      {:ok, _view, html} =
        conn
        |> login_user(user, team_user)
        |> live_with_redirect(~p"/alerts/#{alert_query.id}", bypass_team_param: true)

      assert html =~ alert_query.name
    end

    test "alerts links preserve team param", %{
      conn: conn,
      user: user,
      team_user: team_user,
      alert_query: alert_query
    } do
      {:ok, _view, html} =
        conn
        |> login_user(user, team_user)
        |> live_with_redirect(~p"/alerts", bypass_team_param: true)

      assert html =~ ~r/alerts\/#{alert_query.id}[^"<]*t=#{team_user.team_id}/
    end

    test "alert show links preserve team param", %{
      conn: conn,
      user: user,
      team_user: team_user,
      alert_query: alert_query
    } do
      {:ok, _view, html} =
        conn
        |> login_user(user, team_user)
        |> live_with_redirect(~p"/alerts/#{alert_query}", bypass_team_param: true)

      assert html =~ ~r/alerts\/#{alert_query.id}\/edit[^"<]*t=#{team_user.team_id}/
    end
  end

  describe "trigger now and job polling" do
    setup [:create_alert_query]

    test "trigger-now enqueues a job and shows the running state", %{
      conn: conn,
      alert_query: alert_query
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      assert view
             |> element("button", "Trigger now")
             |> render_click() =~ "Running..."
    end

    test "poll_job clears the running state once the job is finished", %{
      conn: conn,
      alert_query: alert_query
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      job = insert_oban_job(alert_query, %{state: "completed"})
      liveview_pid = view.pid
      telemetry_ref = make_ref()

      :ok =
        :telemetry.attach(
          telemetry_ref,
          [:logflare, :repo, :replica_route],
          fn _event, _measurements, _metadata, observer ->
            send(observer, {:replica_read, self()})
          end,
          self()
        )

      on_exit(fn -> :telemetry.detach(telemetry_ref) end)

      send(view.pid, {:poll_job, job.id, 0})

      refute render(view) =~ "Running..."
      refute_received {:replica_read, ^liveview_pid}
    end

    test "poll_job reschedules while the job is still pending", %{
      conn: conn,
      alert_query: alert_query
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      send(view.pid, {:poll_job, 0, 0})

      assert render(view)
    end

    test "poll_job warns when the max attempts are exceeded", %{
      conn: conn,
      alert_query: alert_query
    } do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      send(view.pid, {:poll_job, 0, 60})

      assert render(view) =~ "taking longer than expected"
    end
  end

  describe "result and history events" do
    setup [:create_alert_query]

    test "clear-results clears the query run results", %{conn: conn, alert_query: alert_query} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      assert render_hook(view, "clear-results", %{}) =~ "Query run results has been cleared"
    end

    test "close-results-modal closes the results modal", %{conn: conn, alert_query: alert_query} do
      insert_oban_job(alert_query, %{
        meta: %{
          "result" => %{"fired" => true, "rows" => [%{"col_a" => "val1"}], "total_rows" => 1}
        }
      })

      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      view |> element("button", "View Results") |> render_click()
      assert render(view) =~ "Execution Results"

      render_hook(view, "close-results-modal", %{})
      refute render(view) =~ "Execution Results"
    end

    test "refresh-execution-history reloads history for an alert", %{
      conn: conn,
      alert_query: alert_query
    } do
      insert_oban_job(alert_query, %{meta: %{"result" => %{"fired" => false, "rows" => []}}})
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      render_hook(view, "refresh-execution-history", %{})
      assert render(view) =~ "Past Executions"
    end

    test "refresh-execution-history is a no-op on the index", %{conn: conn} do
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts")

      render_hook(view, "refresh-execution-history", %{})
      assert render(view) =~ "Alerts"
    end
  end

  describe "execution history rendering" do
    setup [:create_alert_query]

    test "renders badge classes for past job states", %{conn: conn, alert_query: alert_query} do
      insert_oban_job(alert_query, %{
        state: "cancelled",
        meta: %{"result" => %{"fired" => false, "rows" => []}}
      })

      insert_oban_job(alert_query, %{
        state: "retryable",
        meta: %{"result" => %{"fired" => false, "rows" => []}}
      })

      {:ok, _view, html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      assert html =~ "badge-warning"
      assert html =~ "retryable"
    end

    test "renders badge classes for scheduled (future) jobs", %{
      conn: conn,
      alert_query: alert_query
    } do
      future_time = DateTime.add(DateTime.utc_now(), 3600, :second)

      for state <- ["executing", "available"] do
        insert_oban_job(alert_query, %{
          state: state,
          scheduled_at: future_time,
          completed_at: nil,
          attempted_at: nil,
          attempted_by: nil
        })
      end

      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      view
      |> element("button", "Show scheduled jobs")
      |> render_click()

      html = render(view)
      assert html =~ "badge-info"
      assert html =~ "badge-primary"
    end

    test "formats byte sizes across units", %{conn: conn, alert_query: alert_query} do
      sizes = [
        {1_099_511_627_776, "1.00 TB"},
        {1_048_576, "1.00 MB"},
        {1_024, "1.00 KB"},
        {500, "500 B"}
      ]

      for {bytes, _label} <- sizes do
        insert_oban_job(alert_query, %{
          meta: %{
            "result" => %{
              "fired" => true,
              "rows" => [],
              "total_bytes_processed" => bytes,
              "total_rows" => 1
            }
          }
        })
      end

      {:ok, _view, html} = live_with_redirect(conn, ~p"/alerts/#{alert_query.id}")

      for {_bytes, label} <- sizes do
        assert html =~ label
      end
    end
  end

  describe "managed by IaC" do
    @notice "Managed by logflare-iac. Change it in code, not here."

    setup %{user: user} do
      backend = insert(:backend, user: user, type: :incidentio)
      alert = insert(:alert, user_id: user.id, managed_by: "logflare-iac", backends: [backend])
      [alert: alert, backend: backend]
    end

    test "index shows who manages the alert", %{conn: conn} do
      {:ok, _view, html} = live_with_redirect(conn, ~p"/alerts")

      assert html =~ "managed by logflare-iac"
    end

    test "show page has the notice and no edit, Slack or backend actions", %{
      conn: conn,
      alert: alert
    } do
      {:ok, view, html} = live_with_redirect(conn, ~p"/alerts/#{alert.id}")

      assert html =~ @notice
      refute has_element?(view, "a", "edit")
      refute has_element?(view, "button", "Remove Slack")
      refute has_element?(view, "button", "Add Backend")
      refute has_element?(view, "button", "Remove backend")
      refute has_element?(view, "input[phx-click='toggle-enabled']")
      assert has_element?(view, "#alert-enabled-state", "Enabled")
      assert has_element?(view, "button", "Run query")
      assert has_element?(view, "button", "Trigger now")
    end

    test "edit page has the notice and no form or delete button", %{conn: conn, alert: alert} do
      {:ok, view, html} = live_with_redirect(conn, ~p"/alerts/#{alert.id}/edit")

      assert html =~ @notice
      refute has_element?(view, "form#alert")
      refute has_element?(view, "button", "Delete")
    end

    test "mutating events are refused and change nothing", %{
      conn: conn,
      user: user,
      alert: alert,
      backend: backend
    } do
      other_backend = insert(:backend, user: user, type: :incidentio)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert.id}")

      assert render_hook(view, "save", %{"alert" => %{"name" => "changed"}}) =~ @notice
      assert render_hook(view, "remove-slack", %{}) =~ @notice

      assert render_hook(view, "add-backend", %{"backend" => %{"backend_id" => other_backend.id}}) =~
               @notice

      assert render_hook(view, "remove-backend", %{"backend_id" => backend.id}) =~ @notice
      assert render_hook(view, "delete", %{"alert_id" => to_string(alert.id)}) =~ @notice
      assert render_hook(view, "toggle-enabled", %{"enabled" => "false"}) =~ @notice

      reloaded = alert.id |> Alerting.get_alert_query!() |> Alerting.preload_alert_query()
      assert reloaded.name == alert.name
      assert reloaded.slack_hook_url == alert.slack_hook_url
      assert Enum.map(reloaded.backends, & &1.id) == [backend.id]
      assert reloaded.managed_by == "logflare-iac"
      assert reloaded.enabled
    end

    test "a page loaded before the lock cannot toggle enabled", %{conn: conn, user: user} do
      alert = insert(:alert, user_id: user.id)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert.id}")

      {:ok, _alert} = Alerting.update_alert_query(alert, %{managed_by: "logflare-iac"})

      assert view |> element("input[phx-click='toggle-enabled']") |> render_click() =~ @notice
      assert Alerting.get_alert_query!(alert.id).enabled
    end

    test "a page loaded before the lock cannot save", %{conn: conn, user: user} do
      alert = insert(:alert, user_id: user.id)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert.id}/edit")

      {:ok, _alert} = Alerting.update_alert_query(alert, %{managed_by: "logflare-iac"})

      assert view
             |> element("form#alert")
             |> render_submit(%{alert: %{name: "changed"}}) =~ @notice

      assert Alerting.get_alert_query!(alert.id).name == alert.name
    end

    test "the UI form cannot set managed_by", %{conn: conn, user: user} do
      alert = insert(:alert, user_id: user.id)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert.id}/edit")

      view
      |> element("form#alert")
      |> render_submit(%{
        alert: %{name: "renamed", managed_by: "someone", managed_by_url: "https://example.com"}
      })

      reloaded = Alerting.get_alert_query!(alert.id)
      assert reloaded.name == "renamed"
      assert reloaded.managed_by == nil
      assert reloaded.managed_by_url == nil
    end

    test "the notice links managed_by_url and the lock error flash does too", %{
      conn: conn,
      user: user
    } do
      alert =
        insert(:alert,
          user_id: user.id,
          managed_by: "logflare-iac",
          managed_by_url: "https://github.com/acme/infra"
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert.id}")

      assert has_element?(
               view,
               "#managed-notice a[href='https://github.com/acme/infra'][target='_blank'][rel='noopener noreferrer']"
             )

      render_hook(view, "remove-slack", %{})

      assert has_element?(view, ".alert-danger a[href='https://github.com/acme/infra']")
    end

    test "unlock clears the fields, then the alert can be edited", %{conn: conn, user: user} do
      alert =
        insert(:alert,
          user_id: user.id,
          managed_by: "logflare-iac",
          managed_by_url: "https://github.com/acme/infra"
        )

      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert.id}/edit")

      assert view |> element("#managed-unlock") |> render() =~
               "next apply locks the resource again"

      view |> element("#managed-unlock") |> render_click()

      assert %{managed_by: nil, managed_by_url: nil} = Alerting.get_alert_query!(alert.id)
      refute has_element?(view, "#managed-notice")

      view
      |> element("form#alert")
      |> render_submit(%{alert: %{name: "renamed"}})

      assert Alerting.get_alert_query!(alert.id).name == "renamed"
    end

    test "an unmanaged alert has no Unlock button", %{conn: conn, user: user} do
      alert = insert(:alert, user_id: user.id)
      {:ok, view, _html} = live_with_redirect(conn, ~p"/alerts/#{alert.id}")

      refute has_element?(view, "#managed-notice")
      refute has_element?(view, "#managed-unlock")
    end
  end

  defp changeset_field(view, field) do
    view.pid
    |> :sys.get_state()
    |> get_in([Access.key!(:socket), Access.key!(:assigns), Access.key!(:changeset)])
    |> Ecto.Changeset.get_field(field)
  end
end
