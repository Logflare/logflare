defmodule LogflareWeb.Backends.ReadClusterOverridesLiveTest do
  use LogflareWeb.ConnCase

  alias Logflare.Backends

  @rule %{"match" => %{"endpoint_id" => 42}, "read_cluster" => "quarantine"}
  @other_rule %{"match" => %{"endpoint_name" => "logs"}, "read_cluster" => "quarantine"}
  @form "#read-routing-rules-form"

  setup %{conn: conn} do
    insert(:plan)
    owner = insert(:user, admin: false)
    insert(:team, user: owner)

    backend =
      insert(:backend,
        user: owner,
        type: :clickhouse,
        config: %{url: "http://localhost:8123", port: 8123, database: "default"}
      )

    %{conn: login_user(conn, owner), owner: owner, backend: backend}
  end

  test "adds, validates, reorders and clears rules without saving the connection form",
       %{conn: conn, backend: backend, owner: owner} do
    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(owner, backend, [@rule, @other_rule])

    {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")
    assert has_element?(view, @form)
    reject(Backends, :update_backend, 2)

    view |> element(~s(button[aria-label="Move rule 2 up"])) |> render_click()
    view |> form(@form) |> render_submit()
    assert has_element?(view, "[role=status]", "Read routing rules saved")
    assert Backends.get_backend(backend.id).config.read_cluster_overrides == [@other_rule, @rule]

    view |> element("button", "Add rule") |> render_click()
    view |> form(@form, row_fields(view, 3, %{"read_cluster" => "missing"})) |> render_submit()
    assert has_element?(view, "#read-routing-rules-error", "Rule 3:")

    view
    |> form(
      @form,
      row_fields(view, 3, %{"read_cluster" => "quarantine", "labels" => "project=example"})
    )
    |> render_submit()

    assert [@other_rule, @rule, %{"match" => %{"project" => "example"}}] =
             Backends.get_backend(backend.id).config.read_cluster_overrides

    for _ <- 1..3 do
      view |> element(~s(button[aria-label="Remove rule 1"])) |> render_click()
    end

    view |> form(@form) |> render_submit()
    assert Backends.get_backend(backend.id).config.read_cluster_overrides == []
  end

  test "warns without rejecting a rule for a missing endpoint label", context do
    endpoint =
      insert(:endpoint, user: context.owner, backend: context.backend, labels: "project=@ref")

    {:ok, view, _html} =
      live_with_redirect(context.conn, ~p"/backends/#{context.backend.id}/edit")

    view |> element("button", "Add rule") |> render_click()

    view
    |> form(
      @form,
      row_fields(view, 1, %{
        "endpoint_id" => to_string(endpoint.id),
        "read_cluster" => "quarantine",
        "labels" => "project=example\ncaller_agent=datadog\nendpoint_version=2"
      })
    )
    |> render_submit()

    assert has_element?(view, "[role=status]", "Read routing rules saved")
    assert has_element?(view, "[id$='-warning']", "will not match: caller_agent.")
    refute has_element?(view, "[id$='-warning']", "project")
    refute has_element?(view, "[id$='-warning']", "endpoint_version")
  end

  test "saving a class refreshes suggestions without resetting a draft or its save baseline",
       context do
    {:ok, view, _html} =
      live_with_redirect(context.conn, ~p"/backends/#{context.backend.id}/edit")

    refute has_element?(view, "datalist option[value='api_paid']")
    view |> element("button", "Add rule") |> render_click()

    view
    |> form(
      @form,
      row_fields(view, 1, %{"endpoint_name" => "draft", "read_cluster" => "api_paid"})
    )
    |> render_change()

    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(context.owner, context.backend, [@rule])

    view
    |> form("#query-class-settings-form",
      query_class_settings: %{
        "default" => %{"priority" => "5"},
        "api_paid" => %{"priority" => "10"}
      }
    )
    |> render_submit()

    TestUtils.retry_assert(fn ->
      assert has_element?(view, "datalist option[value='api_paid']")
    end)

    assert has_element?(view, "#{@form} input[value='draft']")

    view |> form(@form) |> render_submit()
    assert has_element?(view, "#read-routing-rules-error", "Reload this page")
    assert Backends.get_backend(context.backend.id).config.read_cluster_overrides == [@rule]
  end

  test "a stale browser draft cannot overwrite another save", %{
    conn: conn,
    backend: backend,
    owner: owner
  } do
    {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")
    assert {:ok, _} = Backends.configure_read_cluster_overrides(owner, backend, [@rule])

    view |> element("button", "Add rule") |> render_click()

    view
    |> form(
      @form,
      row_fields(view, 1, %{"endpoint_name" => "logs", "read_cluster" => "quarantine"})
    )
    |> render_submit()

    assert has_element?(view, "#read-routing-rules-error", "Reload this page")
    assert Backends.get_backend(backend.id).config.read_cluster_overrides == [@rule]
  end

  defp row_fields(view, index, fields) do
    id =
      view
      |> render()
      |> Floki.parse_fragment!()
      |> Floki.find("#{@form} fieldset")
      |> Enum.at(index - 1)
      |> Floki.attribute("id")
      |> List.first()
      |> String.replace_prefix("routing-rule-", "")

    %{"rules" => %{id => fields}}
  end
end
