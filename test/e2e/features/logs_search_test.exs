defmodule E2e.Features.LogsSearchTest do
  use Logflare.FeatureCase, async: false

  alias Ecto.Changeset
  alias Logflare.Backends
  alias Logflare.Lql
  alias Logflare.NaturalLanguageLql.AnthropicClient
  alias Logflare.Repo
  alias Logflare.SingleTenant
  alias PlaywrightEx.Frame
  alias PlaywrightEx.Page

  setup do
    start_supervised!(Logflare.SystemMetrics.AllLogsLogged)

    :ok
  end

  describe "logs search" do
    TestUtils.setup_single_tenant(seed_user: true, backend_type: :postgres)

    setup do
      user = SingleTenant.get_default_user()
      source = insert(:source, user: user)

      matching_message = "featuresearchmatch#{System.unique_integer([:positive])}"
      non_matching_message = "featuresearchmiss#{System.unique_integer([:positive])}"

      bq_schema =
        TestUtils.build_bq_schema(%{
          "event_message" => matching_message,
          "metadata" => %{"level" => "warning", "response" => %{"status_code" => 200}}
        })

      insert(:source_schema, source: source, bigquery_schema: bq_schema)

      :ok = Backends.ensure_source_sup_started(source)

      {:ok, 2} =
        [
          build(:log_event,
            source: source,
            message: matching_message,
            metadata: %{"level" => "warning", "response" => %{"status_code" => 200}}
          ),
          build(:log_event,
            source: source,
            message: non_matching_message,
            metadata: %{"level" => "warning", "response" => %{"status_code" => 200}}
          )
        ]
        |> Backends.ingest_logs(source)

      %{
        source: source,
        user: user,
        matching_message: matching_message,
        non_matching_message: non_matching_message
      }
    end

    @tag browser_context_opts: [timezone_id: "Australia/Brisbane"]
    test "recent log timestamps switch between local and UTC on repeated toggles", %{
      conn: conn,
      source: source
    } do
      now = DateTime.utc_now()
      timestamps = [DateTime.add(now, -90_061), DateTime.add(now, -73)]

      events =
        for timestamp <- timestamps do
          build(:log_event,
            source: source,
            timestamp: DateTime.to_iso8601(timestamp),
            message: "recent timestamp #{DateTime.to_unix(timestamp, :microsecond)}"
          )
        end

      assert {:ok, 2} = Backends.ingest_logs(events, source)

      expected =
        for timestamp <- timestamps do
          %{
            selector:
              "#logs-list .log-datestamp[data-timestamp='#{DateTime.to_unix(timestamp, :microsecond)}']",
            local:
              timestamp
              |> DateTime.shift_zone!("Australia/Brisbane")
              |> Calendar.strftime("%a %b %-d %Y %H:%M:%S"),
            utc: Calendar.strftime(timestamp, "%a %b %-d %Y %H:%M:%S") <> " UTC"
          }
        end

      session =
        conn
        |> visit(~p"/auth/login/single_tenant")
        |> assert_path(~p"/dashboard")
        |> visit(~p"/sources/#{source.id}")
        |> evaluate("Intl.DateTimeFormat().resolvedOptions().timeZone", fn timezone ->
          assert timezone == "Australia/Brisbane"
        end)

      session =
        Enum.reduce(expected, session, fn row, session ->
          assert_has(session, row.selector, text: row.local, exact: true)
        end)

      Enum.reduce([:utc, :local, :utc], session, fn format, session ->
        session = click(session, "#swap-date")

        Enum.reduce(expected, session, fn row, session ->
          assert_has(session, row.selector, text: Map.fetch!(row, format), exact: true)
        end)
      end)
    end

    test "dashboard timestamps are reformatted after repeated LiveView metrics updates", %{
      conn: conn,
      source: source,
      user: user
    } do
      session =
        conn
        |> visit(~p"/auth/login/single_tenant")
        |> assert_has(".phx-connected #source-list")

      now = DateTime.utc_now()

      for {seconds_ago, expected} <- [{7_200, "about 2 hours ago"}, {259_200, "3 days ago"}] do
        timestamp = now |> DateTime.add(-seconds_ago) |> DateTime.to_unix(:microsecond)

        Phoenix.PubSub.broadcast(
          Logflare.PubSub,
          "dashboard_user_metrics:#{user.id}",
          {:metrics_update, %{source.token => %{latest: timestamp}}}
        )

        assert_has(session, "[id='#{source.token}-latest'][data-timestamp='#{timestamp}']",
          text: expected,
          exact: true
        )
      end
    end

    test "searches logs from the search page", %{
      conn: conn,
      source: source,
      matching_message: matching_message,
      non_matching_message: non_matching_message
    } do
      conn
      |> visit(~p"/auth/login/single_tenant")
      |> assert_path(~p"/dashboard")
      |> visit(
        ~p"/sources/#{source.id}/search?#{%{querystring: "event_message:#{matching_message}"}}"
      )
      |> assert_has("#logs-list-container", text: matching_message)
      |> refute_has("#logs-list-container", text: non_matching_message)
    end

    test "filters timezone options, remembers a selection, and resets to UTC", %{
      conn: conn,
      source: source,
      user: user
    } do
      conn
      |> visit(~p"/auth/login/single_tenant")
      |> visit(~p"/sources/#{source.id}/search?#{%{tz: "Etc/UTC"}}")
      |> assert_has("#results-actions_search_timezone-combobox input",
        label: "Display timezone",
        value: "Etc/UTC (+00:00)"
      )
      |> fill_in("#results-actions_search_timezone-combobox input", "Display timezone",
        with: "Brisbane"
      )
      |> assert_has("[role='option']", text: "Australia/Brisbane (+10:00)")
      |> refute_has("[role='option']", text: "Europe/London")
      |> click("[role='option']", "Australia/Brisbane (+10:00)")
      |> assert_search_timezone("Australia/Brisbane")
      |> assert_has("#results-actions_search_timezone-combobox input",
        label: "Display timezone",
        value: "Australia/Brisbane (+10:00)"
      )
      |> check("Remember")
      |> assert_has("*", text: "Timezone preference saved")
      |> refute_has("#results-actions_remember_timezone")
      |> click_button("UTC")
      |> assert_search_timezone("Etc/UTC")
      |> assert_has("#results-actions_search_timezone-combobox input",
        label: "Display timezone",
        value: "Etc/UTC (+00:00)"
      )

      assert Repo.reload!(user).preferences.timezone == "Australia/Brisbane"
    end

    test "Cmd/Ctrl+Enter submits the editor value to AI Assist", %{
      conn: conn,
      source: source
    } do
      parent = self()

      source =
        source
        |> Changeset.change(suggested_keys: "metadata.level")
        |> Repo.update!()

      stub(AnthropicClient, :configured?, fn -> true end)

      stub(AnthropicClient, :generate, fn prompt ->
        send(parent, {:anthropic_prompt, prompt})

        {:ok,
         %{
           text: ~s({"kind":"query","lql":"event_message:error","error":null}),
           request_id: "request-e2e-shortcut"
         }}
      end)

      conn =
        conn
        |> visit(~p"/auth/login/single_tenant")
        |> assert_path(~p"/dashboard")
        |> visit(~p"/sources/#{source.id}/search?#{%{querystring: "warning"}}")
        |> assert_has("#ai-search-button")
        |> fill_in("metadata.level", with: " error ")
        |> wait_for_selector(".monaco-editor textarea.inputarea")

      conn = press(conn, ".monaco-editor textarea.inputarea", "Control+Enter")

      assert_receive {:anthropic_prompt, prompt}, 5_000
      assert prompt =~ "<request>\nwarning"
      assert prompt =~ "\n</request>"

      querystring = wait_for_editor_querystring(conn, ~s|~"(?i)error"|)
      assert querystring =~ ~s|~"(?i)error"|
      assert querystring =~ "m.level:error"
    end

    test "Enter submits a regular search from the editor", %{
      conn: conn,
      source: source,
      non_matching_message: non_matching_message
    } do
      stub(AnthropicClient, :configured?, fn -> true end)
      reject(AnthropicClient, :generate, 1)

      conn =
        conn
        |> visit(~p"/auth/login/single_tenant")
        |> assert_path(~p"/dashboard")
        |> visit(~p"/sources/#{source.id}/search?#{%{querystring: "warning"}}")
        |> wait_for_selector(".monaco-editor textarea.inputarea")
        |> fill_editor("event_message:#{non_matching_message}")
        |> press(".monaco-editor textarea.inputarea", "Enter")

      assert wait_for_editor_querystring(conn, non_matching_message) =~ non_matching_message
    end

    test "Tab focuses the AI Assist button and Enter activates it", %{
      conn: conn,
      source: source
    } do
      parent = self()
      stub(AnthropicClient, :configured?, fn -> true end)

      stub(AnthropicClient, :generate, fn prompt ->
        send(parent, {:anthropic_prompt, prompt})
        {:error, :unavailable}
      end)

      conn
      |> visit(~p"/auth/login/single_tenant")
      |> assert_path(~p"/dashboard")
      |> visit(~p"/sources/#{source.id}/search?#{%{querystring: "warning"}}")
      |> wait_for_selector(".monaco-editor textarea.inputarea")
      |> press(".monaco-editor textarea.inputarea", "Tab")
      |> wait_for_selector("#ai-search-button:focus")
      |> press("#ai-search-button", "Enter")

      assert_receive {:anthropic_prompt, prompt}, 5_000
      assert prompt =~ "<request>\nwarning"
      assert prompt =~ "\n</request>"
    end

    test "loads the remaining previous page of search results", %{
      conn: conn,
      source: source,
      user: user
    } do
      pagination_message = "featuresearchpagination#{System.unique_integer([:positive])}"

      log_events =
        for index <- 1..105 do
          build(:log_event, source: source, message: "#{pagination_message}-#{index}")
        end

      assert {:ok, 105} = Backends.ingest_logs(log_events, source)
      assert :ok = TestUtils.wait_for_postgres_events(source, user, pagination_message, 105)

      conn
      |> visit(~p"/auth/login/single_tenant")
      |> assert_path(~p"/dashboard")
      |> visit(
        ~p"/sources/#{source.id}/search?#{%{querystring: ~s|event_message:~\"^#{pagination_message}-\"|, tailing?: false}}"
      )
      |> assert_has("#logs-list li[data-event-id]", count: 100)
      |> click("#load-more-events-top")
      |> assert_has("#logs-list li[data-event-id]", count: 105)
      |> assert_has("#load-more-events-top:not([disabled])")
    end

    @scroll_anchor_tail "at Module.handleRequest (/srv/app/lib/handler.js:142:19) -> at Router.dispatch (/srv/app/node_modules/router/index.js:88:7) -> at Layer.handle (/srv/app/node_modules/router/layer.js:95:5)"

    test "an older page keeps the row the reader is on in place", %{
      conn: conn,
      source: source,
      user: user
    } do
      prefix = "featurescrollanchor#{System.unique_integer([:positive])}"

      log_events =
        for index <- 1..150 do
          build(:log_event,
            source: source,
            message: "#{prefix}-#{index} request failed with status 503 #{@scroll_anchor_tail}"
          )
        end

      assert {:ok, 150} = Backends.ingest_logs(log_events, source)
      assert :ok = TestUtils.wait_for_postgres_events(source, user, prefix, 150)

      conn =
        conn
        |> visit(~p"/auth/login/single_tenant")
        |> assert_path(~p"/dashboard")
        |> visit(
          ~p"/sources/#{source.id}/search?#{%{querystring: ~s|event_message:~\"^#{prefix}-\"|, tailing?: false}}"
        )
        |> assert_has("#logs-list li[data-event-id]", count: 100)
        |> assert_has("#load-more-events-top:not([disabled])")
        |> scroll_top_button_into_view()

      before = read_anchor(conn)

      assert before.top > 0, "no row was visible to anchor on"

      conn
      |> click("#load-more-events-top")
      |> assert_has("#logs-list li[data-event-id]", count: 150)
      |> settle_scroll()

      after_click = read_anchor(conn, before.id)

      assert after_click.present, "the anchor row left the page"

      drift = round(after_click.top - before.top)

      assert abs(drift) <= 4,
             "the reader's row moved #{drift}px. An older page must not move the viewport."
    end

    test "shows a missing field error from the search page", %{conn: conn, source: source} do
      conn
      |> visit(~p"/auth/login/single_tenant")
      |> assert_path(~p"/dashboard")
      |> visit(~p"/sources/#{source.id}/search?#{%{querystring: "s:nonexistent"}}")
      |> wait_for_selector(".message .alert", state: "attached")
      |> assert_has(".message .alert p", text: "nonexistent")
      |> assert_has(".message .alert p", text: "does not exist")
    end

    test "cancelling the datepicker resumes tailing", %{
      conn: conn,
      source: source
    } do
      conn
      |> visit(~p"/auth/login/single_tenant")
      |> assert_path(~p"/dashboard")
      |> visit(~p"/sources/#{source.id}/search")
      |> assert_has(".live-pause", text: "Pause")
      |> click("#daterangepicker")
      |> wait_for_selector(".daterangepicker", state: "attached")
      |> click_date_range_cancel()
      |> assert_has(".live-pause", text: "Pause")
    end

    test "applying a preset date range updates the search query", %{
      conn: conn,
      source: source
    } do
      conn =
        conn
        |> visit(~p"/auth/login/single_tenant")
        |> assert_path(~p"/dashboard")
        |> visit(~p"/sources/#{source.id}/search")
        |> click("#daterangepicker")
        |> click_date_range_preset("Last 15 Minutes")
        |> assert_has(".live-pause", text: "Live")

      querystring =
        wait_for_editor_querystring(conn, "t:last@15")

      assert querystring =~ "t:last@15"
    end

    test "changing chart period updates the search query", %{
      conn: conn,
      source: source
    } do
      conn =
        conn
        |> visit(~p"/auth/login/single_tenant")
        |> assert_path(~p"/dashboard")
        |> visit(~p"/sources/#{source.id}/search")
        |> wait_for_selector("#source-logs-search-list")

      wait_for_editor_querystring(conn, "")

      conn
      |> unwrap(fn %{frame_id: frame_id} ->
        {:ok, _} =
          PlaywrightEx.Frame.select_option(frame_id,
            selector: "#search_chart_period",
            options: [%{label: "hour"}],
            timeout: 5_000
          )
      end)

      querystring =
        wait_for_editor_querystring(conn, "t::hour")

      assert querystring =~ "c:group_by(t::hour)"
    end

    test "clicking a rendered chart bar narrows the search datetime", %{
      conn: conn,
      source: source,
      user: user,
      matching_message: matching_message
    } do
      bar_selector = ~s|.recharts-bar-rectangle [height]:not([height="0"])|
      chart_selector = ".recharts-wrapper"

      assert :ok = TestUtils.wait_for_postgres_events(source, user, matching_message, 1)

      conn =
        conn
        |> visit(~p"/auth/login/single_tenant")
        |> assert_path(~p"/dashboard")
        |> visit(~p"/sources/#{source.id}/search")
        |> wait_for_selector(bar_selector)

      conn
      |> unwrap(fn %{frame_id: frame_id} ->
        {:ok, %{"x" => x, "y" => y}} =
          Frame.evaluate(frame_id,
            expression: """
            ({ barSelector, chartSelector }) => {
              const bar = document.querySelector(barSelector).getBoundingClientRect()
              const chart = document.querySelector(chartSelector).getBoundingClientRect()

              return {
                x: bar.left - chart.left + bar.width / 2,
                y: bar.top - chart.top + bar.height / 2
              }
            }
            """,
            is_function: true,
            arg: %{barSelector: bar_selector, chartSelector: chart_selector},
            timeout: 5_000
          )

        {:ok, _} =
          Frame.click(frame_id,
            selector: chart_selector,
            position: %{x: x, y: y},
            timeout: 5_000
          )
      end)

      querystring = wait_for_editor_querystring(conn, "..")

      assert querystring =~ ~r/t:\S+\.\.\S+/
    end
  end

  describe "chart interactions" do
    TestUtils.setup_single_tenant(seed_user: true, backend_type: :postgres)

    setup do
      user = SingleTenant.get_default_user()
      source = insert(:source, user: user)
      message = "chartinteraction#{System.unique_integer([:positive])}"
      schema = TestUtils.default_bq_schema()
      insert(:source_schema, source: source, bigquery_schema: schema)

      start =
        DateTime.utc_now()
        |> DateTime.truncate(:second)
        |> Map.put(:second, 0)
        |> DateTime.add(-300, :second)

      events =
        Enum.flat_map(0..3, fn minute ->
          build_list(minute + 1, :log_event,
            source: source,
            message: message,
            timestamp: start |> DateTime.add(minute * 60 + 15, :second) |> DateTime.to_iso8601()
          )
        end)

      :ok = Backends.ensure_source_sup_started(source)
      assert {:ok, 10} = Backends.ingest_logs(events, source)
      assert :ok = TestUtils.wait_for_postgres_events(source, user, message, 10)

      first_bucket = start |> DateTime.to_naive() |> NaiveDateTime.to_iso8601()

      second_bucket =
        start |> DateTime.add(60, :second) |> DateTime.to_naive() |> NaiveDateTime.to_iso8601()

      last_second =
        start |> DateTime.add(239, :second) |> DateTime.to_naive() |> NaiveDateTime.to_iso8601()

      range_end =
        start |> DateTime.add(180, :second) |> DateTime.to_naive() |> NaiveDateTime.to_iso8601()

      %{
        source: source,
        query: "event_message:#{message} t:#{first_bucket}..#{last_second} c:group_by(t::minute)",
        bar_selected_range:
          "t:#{first_bucket}..#{range_end}" |> Lql.decode!(schema) |> Lql.encode!(),
        aggregate_selected_range:
          "t:#{second_bucket}..#{range_end}" |> Lql.decode!(schema) |> Lql.encode!()
      }
    end

    test "dragging triggers a time range search for bars", %{
      conn: conn,
      source: source,
      query: query,
      bar_selected_range: selected_range
    } do
      conn
      |> visit_chart_search(source, "#{query} c:count(*)")
      |> drag_chart()
      |> assert_time_range_search(selected_range, 6)
    end

    test "dragging triggers a time range search for multiple aggregates", %{
      conn: conn,
      source: source,
      query: query,
      aggregate_selected_range: selected_range
    } do
      conn
      |> visit_chart_search(source, "#{query} c:count(*) c:countd(id)")
      |> drag_chart()
      |> assert_time_range_search(selected_range, 5)
    end

    test "the legend toggles aggregates without changing the search", %{
      conn: conn,
      source: source,
      query: query
    } do
      query = "#{query} c:count(*) c:countd(id)"

      conn =
        conn
        |> visit_chart_search(source, query)
        |> assert_visible_aggregates(["count(*)", "countd(id)"])

      original_query = wait_for_editor_querystring(conn, "c:")

      conn =
        conn
        |> toggle_aggregate("count(*)")
        |> assert_visible_aggregates(["countd(id)"])
        |> toggle_aggregate("countd(id)")
        |> assert_visible_aggregates([])
        |> toggle_aggregate("count(*)")
        |> assert_visible_aggregates(["count(*)"])

      assert wait_for_editor_querystring(conn, "c:") == original_query
    end
  end

  @spec visit_chart_search(map(), Logflare.Sources.Source.t(), String.t()) :: map()
  defp visit_chart_search(conn, source, query) do
    conn
    |> visit(~p"/auth/login/single_tenant")
    |> visit(
      ~p"/sources/#{source.id}/search?#{%{querystring: query, tz: "Etc/UTC", tailing?: false}}"
    )
    |> assert_has("#logs-list li[data-event-id]", count: 10)
    |> wait_for_selector("#log-events-chart-plot")
  end

  @spec drag_chart(map()) :: map()
  defp drag_chart(conn) do
    unwrap(conn, fn %{frame_id: frame_id, page_id: page_id} ->
      {:ok, _} =
        Frame.hover(frame_id,
          selector: "#log-events-chart-plot",
          timeout: 5_000
        )

      {:ok, %{"x" => x, "y" => y, "width" => width}} =
        Frame.evaluate(frame_id,
          expression: """
          () => {
            const bounds = document.querySelector("#log-events-chart-plot").getBoundingClientRect()
            return { x: bounds.x, y: bounds.y + bounds.height / 2, width: bounds.width }
          }
          """,
          is_function: true,
          timeout: 5_000
        )

      {:ok, _} = Page.mouse_move(page_id, x: x + width * 0.2, y: y, timeout: 5_000)
      {:ok, _} = Page.mouse_down(page_id, timeout: 5_000)
      {:ok, _} = Page.mouse_move(page_id, x: x + width * 0.7, y: y, steps: 10, timeout: 5_000)
      {:ok, _} = Page.mouse_up(page_id, timeout: 5_000)

      {:ok, _} =
        Frame.evaluate(frame_id,
          expression:
            "new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)))",
          timeout: 5_000
        )
    end)
  end

  @spec assert_time_range_search(map(), String.t(), pos_integer()) :: map()
  defp assert_time_range_search(conn, selected_range, expected_count) do
    querystring = wait_for_editor_querystring(conn, selected_range)
    assert querystring =~ selected_range
    assert querystring =~ "c:group_by(t::second)"
    assert_has(conn, "#logs-list li[data-event-id]", count: expected_count)
  end

  @spec toggle_aggregate(map(), String.t()) :: map()
  defp toggle_aggregate(conn, label) do
    click_button(conn, "#log-events-chart-legend button", label)
  end

  @spec assert_visible_aggregates(map(), [String.t()]) :: map()
  defp assert_visible_aggregates(conn, labels) do
    Enum.reduce(Enum.with_index(["count(*)", "countd(id)"]), conn, fn {label, index}, conn ->
      selector = "#log-events-chart-series-aggregate_#{index}"

      if label in labels do
        assert_has(conn, selector)
      else
        refute_has(conn, selector)
      end
    end)
  end

  @spec assert_search_timezone(map(), String.t()) :: map()
  defp assert_search_timezone(conn, timezone) do
    conn
    |> unwrap(fn %{frame_id: frame_id} ->
      {:ok, _} =
        Frame.wait_for_function(frame_id,
          expression: """
          (timezone) =>
            new URL(window.location.href).searchParams.get("tz") === timezone &&
            document.querySelector("#results-actions_search_timezone").value === timezone
          """,
          is_function: true,
          arg: timezone,
          timeout: 5_000
        )
    end)
  end

  defp scroll_top_button_into_view(conn) do
    conn
    |> unwrap(fn %{frame_id: frame_id} ->
      {:ok, _} =
        Frame.evaluate(frame_id,
          expression: """
          () => {
            const button = document.getElementById("load-more-events-top")
            const target = window.scrollY + button.getBoundingClientRect().top - 300
            window.scrollTo(0, Math.max(0, Math.round(target)))
          }
          """,
          is_function: true,
          timeout: 5_000
        )
    end)
  end

  defp settle_scroll(conn) do
    conn
    |> unwrap(fn %{frame_id: frame_id} ->
      {:ok, _} =
        Frame.wait_for_function(frame_id,
          expression: """
          () => {
            const y = Math.round(window.scrollY)
            window.__stableFor = window.__lastY === y ? (window.__stableFor || 0) + 1 : 0
            window.__lastY = y
            return window.__stableFor >= 8
          }
          """,
          is_function: true,
          polling: 100,
          timeout: 20_000
        )
    end)
  end

  defp read_anchor(conn, id \\ nil) do
    ref = make_ref()

    conn
    |> unwrap(fn %{frame_id: frame_id} ->
      {:ok, anchor} =
        Frame.evaluate(frame_id,
          expression: """
          ({ id }) => {
            if (id) {
              const known = document.getElementById(id)
              return known
                ? { id, top: known.getBoundingClientRect().top, present: true }
                : { id, top: 0, present: false }
            }

            const middle = window.innerHeight / 2
            const row = [...document.querySelectorAll("#logs-list li[data-event-id]")]
              .map((element) => ({ element, top: element.getBoundingClientRect().top }))
              .filter(({ top }) => top > 0 && top < window.innerHeight)
              .sort((a, b) => Math.abs(a.top - middle) - Math.abs(b.top - middle))[0]

            return row
              ? { id: row.element.id, top: row.top, present: true }
              : { id: null, top: 0, present: false }
          }
          """,
          is_function: true,
          arg: %{id: id},
          timeout: 5_000
        )

      send(self(), {ref, anchor})
    end)

    assert_receive {^ref, anchor}

    %{id: anchor["id"], top: anchor["top"], present: anchor["present"]}
  end

  def wait_for_selector(conn, selector, opts \\ []) do
    opts = opts |> Keyword.merge(selector: selector, timeout: 10_000)

    conn
    |> unwrap(fn %{frame_id: frame_id} ->
      Frame.wait_for_selector(frame_id, opts)
    end)
  end

  defp click_date_range_preset(conn, preset) do
    trigger_click_event(conn, ~s|.daterangepicker .ranges li[data-range-key="#{preset}"]|)
  end

  defp click_date_range_cancel(conn) do
    trigger_click_event(conn, ".daterangepicker .cancelBtn")
  end

  defp trigger_click_event(conn, selector) do
    conn
    |> unwrap(fn %{frame_id: frame_id} ->
      {:ok, _event} =
        Frame.dispatch_event(frame_id,
          selector: selector,
          type: "click",
          event_init: %{bubbles: true, cancelable: true},
          timeout: 5_000
        )
    end)
  end

  defp fill_editor(conn, value) do
    conn
    |> unwrap(fn %{frame_id: frame_id} ->
      Frame.fill(frame_id,
        selector: ".monaco-editor textarea.inputarea",
        value: value,
        timeout: 5_000
      )
    end)
  end

  defp wait_for_editor_querystring(conn, expected_fragment, timeout_ms \\ 10_000) do
    ref = make_ref()

    conn
    |> unwrap(fn %{frame_id: frame_id} ->
      {:ok, _} =
        Frame.wait_for_function(frame_id,
          expression: """
          ({ expectedFragment }) => {
            const querystring =
              document.querySelector("#lql-editor-hook")?.dataset.querystring ?? ""

            if (expectedFragment === "") return querystring !== ""

            return querystring.includes(expectedFragment)
          }
          """,
          is_function: true,
          arg: %{expectedFragment: expected_fragment},
          timeout: timeout_ms
        )

      {:ok, querystring} =
        Frame.evaluate(
          frame_id,
          expression: ~S|document.querySelector("#lql-editor-hook")?.dataset.querystring ?? ""|,
          timeout: 5_000
        )

      send(self(), {ref, querystring})
    end)

    assert_receive {^ref, querystring}
    querystring
  end
end
