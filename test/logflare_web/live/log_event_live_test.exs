defmodule LogflareWeb.LogEventLiveTest do
  use LogflareWeb.ConnCase
  alias GoogleApi.BigQuery.V2.Api.Jobs, as: BigQueryJobs
  alias Logflare.Logs.LogEvents
  alias Logflare.Utils

  import ExUnit.CaptureLog

  setup %{conn: conn} do
    insert(:plan)
    user = insert(:user, preferences: build(:user_preferences, timezone: "Singapore"))
    source = insert(:source, user: user)
    insert(:source_schema, source: source)
    conn = login_user(conn, user)

    on_exit(fn ->
      Cachex.clear(LogEvents.Cache)
    end)

    %{user: user, source: source, conn: conn}
  end

  test "show by uuid with timestamp param", %{conn: conn, source: source} do
    le = build(:log_event, source: source, message: "some message")

    pid = self()
    ref = make_ref()

    expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 1, fn _conn, _proj_id, opts ->
      send(pid, {:query, ref, opts[:body]})

      {:ok,
       TestUtils.gen_bq_response([%{"id" => le.id, "event_message" => le.body["event_message"]}])}
    end)

    {:ok, view, _html} =
      live(
        conn,
        ~p"/sources/#{source.id}/event?#{%{timestamp: "2024-01-10T20:13:03Z", uuid: le.id}}"
      )

    assert view |> element("a", "inspect") |> render() =~ "tz=Singapore"

    TestUtils.retry_assert(fn ->
      assert_receive {:query, ^ref, body}
      assert Enum.any?(body.queryParameters, &(&1.parameterValue.value =~ "2024-01-"))
    end)
  end

  test "bug: :pseudo query includes streaming buffer", %{conn: conn, user: user} do
    source = insert(:source, user: user, bq_table_partition_type: :pseudo)
    le = build(:log_event, source: source, message: "some message")

    pid = self()
    ref = make_ref()

    expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 1, fn _conn, _proj_id, opts ->
      send(pid, {:query, ref, opts[:body].query})

      {:ok,
       TestUtils.gen_bq_response([%{"id" => le.id, "event_message" => le.body["event_message"]}])}
    end)

    {:ok, _view, _html} =
      live(
        conn,
        ~p"/sources/#{source.id}/event?#{%{timestamp: "2024-01-10T20:13:03Z", uuid: le.id}}"
      )

    TestUtils.retry_assert(fn ->
      assert_receive {:query, ^ref, query}
      assert query =~ "_PARTITIONDATE IS NULL"
    end)
  end

  test "load from event cache", %{conn: conn, source: source} do
    reject(&BigQueryJobs.bigquery_jobs_query/3)

    le = build(:log_event, message: "some new message")
    LogEvents.Cache.put(source.token, le.id, le)

    {:ok, view, _html} =
      live(
        conn,
        ~p"/sources/#{source.id}/event?#{%{timestamp: "2024-01-10T20:13:03Z", uuid: le.id}}"
      )

    timestamp = le.body["timestamp"] |> Utils.iso_timestamp() |> URI.encode_www_form()

    assert render(view) =~ le.body["event_message"]
    assert render(view) =~ le.id

    assert view |> element("a", "permalink") |> render() =~
             "sources/#{source.id}/event?timestamp=#{timestamp}"
  end

  test "mounted, query returned error", %{conn: conn, source: source} do
    le = build(:log_event, message: "some err message")

    expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
      {:error, TestUtils.gen_bq_error("Unrecognized name: notthere at [1:8]")}
    end)

    logs =
      capture_log(fn ->
        {:ok, view, _html} =
          live(
            conn,
            ~p"/sources/#{source.id}/event?#{%{timestamp: "2024-01-10T20:13:03Z", uuid: le.id}}"
          )

        TestUtils.retry_assert(fn ->
          assert render(view) =~ "Oops, something went wrong"
          refute render(view) =~ "some error"
          refute render(view) =~ "some err message"
        end)
      end)

    assert logs =~ "Error loading log event"
    assert logs =~ "Unrecognized name: notthere"
  end

  describe "live navigation between event pages" do
    setup do
      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response([])}
      end)

      :ok
    end

    test "redirects to the dashboard when the source isn't found", %{
      conn: conn,
      source: source
    } do
      other_source = insert(:source, user: insert(:user))
      {:ok, view, _html} = live(conn, event_path(source))

      assert {:error, {:redirect, %{to: "/dashboard" <> _}}} =
               live_redirect(view, to: event_path(other_source))
    end

    test "opens an event on another of the user's own sources", %{
      conn: conn,
      user: user,
      source: source
    } do
      other_source = insert(:source, user: user)
      {:ok, view, _html} = live(conn, event_path(source))

      assert {:ok, _view, _html} = live_redirect(view, to: event_path(other_source))
    end

    test "an admin opens an event on another account's source" do
      admin = insert(:user, admin: true)
      admin_source = insert(:source, user: admin)
      other_source = insert(:source, user: insert(:user))
      conn = login_user(build_conn(), admin)
      {:ok, view, _html} = live(conn, event_path(admin_source))

      assert {:ok, _view, _html} = live_redirect(view, to: event_path(other_source))
    end
  end

  defp event_path(source) do
    ~p"/sources/#{source.id}/event?#{%{timestamp: "2024-01-10T20:13:03Z", uuid: Ecto.UUID.generate()}}"
  end
end
