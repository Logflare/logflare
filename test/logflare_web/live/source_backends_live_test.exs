defmodule LogflareWeb.SourceBackendsLiveTest do
  @moduledoc false
  use LogflareWeb.ConnCase
  import Phoenix.LiveViewTest
  alias Logflare.Sources
  alias LogflareWeb.SourceBackendsLive

  setup do
    insert(:plan)
    user = insert(:user)
    source = insert(:source, user_id: user.id)

    [source: source, user: user]
  end

  test "renders and attaches backend types beyond the previously hardcoded list", %{
    conn: conn,
    user: user,
    source: source
  } do
    backend =
      insert(:backend,
        type: :elastic,
        user: user,
        config: %{transport: "logstash", url: "http://logstash.example.com:8080"}
      )

    {:ok, view, _html} =
      live_isolated(conn, SourceBackendsLive, session: %{"source_id" => source.id})

    assert render(view) =~ "Elastic"
    assert render(view) =~ backend.name

    assert view
           |> element("form")
           |> render_submit(%{source: %{backends: [backend.id]}}) =~ "connected: 1"
  end

  test "able to add/remove additional backends", %{conn: conn, user: user, source: source} do
    backend = insert(:postgres_backend, user: user)

    {:ok, view, _html} =
      live_isolated(conn, SourceBackendsLive, session: %{"source_id" => source.id})

    # create
    assert render(view) =~ "Postgres"
    assert render(view) =~ "BigQuery"
    assert render(view) =~ backend.name
    assert render(view) =~ "Save"

    assert view
           |> element("form")
           |> render_submit(%{
             source: %{
               backends: [backend.id]
             }
           }) =~ "connected: 1"

    #  remove
    refute view
           |> element("form")
           |> render_submit(%{
             source: %{
               backends: [backend.id]
             }
           }) =~ "connected: 0"
  end

  test "a managed source disables save and refuses a backend change", %{conn: conn, user: user} do
    source = insert(:source, user_id: user.id, managed_by: "logflare-iac")
    backend = insert(:postgres_backend, user: user)

    {:ok, view, _html} =
      live_isolated(conn, SourceBackendsLive, session: %{"source_id" => source.id})

    assert has_element?(view, "button[type=submit][disabled]", "Save")

    assert render_hook(view, "save", %{"source" => %{"backends" => [to_string(backend.id)]}}) =~
             "Managed by logflare-iac"

    assert Sources.get(source.id)
           |> Sources.preload_backends()
           |> Map.get(:backends) ==
             []
  end
end
