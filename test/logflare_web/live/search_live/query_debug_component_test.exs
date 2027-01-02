defmodule LogflareWeb.Search.QueryDebugComponentTest do
  use ExUnit.Case, async: true

  import Phoenix.LiveViewTest

  alias Logflare.Logs.SearchOperation
  alias Logflare.Sources.Source
  alias Logflare.TeamUsers.TeamUser
  alias Logflare.User
  alias LogflareWeb.Search.QueryDebugComponent

  for {modal_id, total_rows} <- [
        {"modal_debug_error_link", 101},
        {"modal_debug_log_events_link", 202},
        {"modal_debug_log_aggregates_link", 303}
      ] do
    test "#{modal_id} renders the matching search operation" do
      html = render_debug(unquote(modal_id))

      assert [rows] = Regex.run(~r/Total rows: <span[^>]*>(\d+)</, html, capture: :all_but_first)
      assert rows == Integer.to_string(unquote(total_rows))
    end
  end

  test "an unknown id renders no search operation" do
    html = render_debug("modal_debug_unknown_link")

    assert html =~ ~s|id="search-query-debug"|
    refute html =~ "Total rows"
  end

  test "admin-only details render for an admin acting as themselves" do
    html = render_debug("modal_debug_log_events_link", user: %User{id: 1, admin: true})

    assert html =~ "Viewable by Logflare admin only."
  end

  test "admin-only details are hidden from a team member of an admin-owned team" do
    html =
      render_debug("modal_debug_log_events_link",
        user: %User{id: 1, admin: true},
        team_user: %TeamUser{id: 2}
      )

    refute html =~ "Viewable by Logflare admin only."
  end

  defp render_debug(modal_id, assigns \\ []) do
    render_component(
      QueryDebugComponent,
      [
        id: modal_id,
        user: %{admin: false},
        team: nil,
        search_op_error: search_op(101),
        search_op_log_events: search_op(202),
        search_op_log_aggregates: search_op(303)
      ]
      |> Keyword.merge(assigns)
    )
  end

  defp search_op(total_rows) do
    %SearchOperation{
      partition_by: :timestamp,
      querystring: "",
      tailing?: false,
      chart_data_shape_id: nil,
      sql_string: "select 1",
      sql_params: [],
      source: %Source{token: :"00000000-0000-0000-0000-000000000000"},
      stats: %{total_rows: total_rows}
    }
  end
end
