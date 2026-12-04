defmodule LogflareWeb.ModalLiveHelpersTest do
  use LogflareWeb.ConnCase, async: true

  import Phoenix.Component

  alias LogflareWeb.ModalLiveHelpers
  alias Phoenix.LiveView.JS

  @modal_opts [
    id: "test_id",
    key: "test_key",
    alert_class: "error",
    return_to: "/",
    title: "Title"
  ]

  describe "custom click commands" do
    test "live_modal_show_link" do
      assigns = %{
        component: LogflareWeb.SearchLive.EventContextComponent,
        modal_id: "1",
        title: "Test"
      }

      assert rendered_to_string(~H"""
             <ModalLiveHelpers.modal_link {assigns}>test</ModalLiveHelpers.modal_link>
             """) =~
               ~s|phx-click="show_live_modal"|

      assert rendered_to_string(~H"""
             <ModalLiveHelpers.modal_link
             click={JS.push("custom_event")} {assigns}>test</ModalLiveHelpers.modal_link>
             """) =~
               ~r/phx-click=.*custom_event.*show_live_modal/
    end

    test "render the modal with close action" do
      attrs =
        ModalLiveHelpers.live_modal(LogflareWeb.AlertComponent, @modal_opts)

      html = render_component(attrs.component, attrs.assigns)

      assert html =~ ~s|phx-click-away="close"|
      assert html =~ ~s|phx-window-keydown="close"|
      assert html =~ ~s|phx-click="close"|
    end

    test "render the modal with custom close command" do
      attrs =
        ModalLiveHelpers.live_modal(
          LogflareWeb.AlertComponent,
          @modal_opts ++ [close: JS.push("custom_close")]
        )

      html = render_component(attrs.component, attrs.assigns)

      assert html =~ ~r|phx-click-away.*custom_close|
      assert html =~ ~r|phx-window-keydown.*custom_close|
      assert html =~ ~r|phx-click.*custom_close|
    end
  end

  describe "show_live_modal" do
    setup %{conn: conn} do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user)
      {:ok, view, _html} = conn |> login_user(user) |> live(~p"/sources/#{source}/rules")

      {:ok, view: view}
    end

    test "opens the LQL help template from its link", %{view: view} do
      view |> element(".log-settings a[phx-value-id=lql_help_link]") |> render_click()

      assert has_element?(view, ".modal-title", "Logflare Query Language")
    end

    test "opens the source schema component from its link", %{view: view} do
      view |> element(".log-settings a[phx-value-id=bq_schema_link]") |> render_click()

      assert has_element?(view, ".modal-title", "Source Schema")
    end

    test "ignores a component name that is not a loaded module", %{view: view} do
      render_hook(
        view,
        "show_live_modal",
        modal_params("component", "Elixir.LogflareWeb.NoSuchComponent")
      )

      refute has_element?(view, ".modal-title")
    end

    test "ignores a loaded component that is not a known modal", %{view: view} do
      render_hook(
        view,
        "show_live_modal",
        modal_params("component", "Elixir.LogflareWeb.AlertComponent")
      )

      refute has_element?(view, ".modal-title")
    end

    test "ignores a template that is not a known modal", %{view: view} do
      params =
        Map.put(modal_params("template", "loader.html"), "view", "Elixir.LogflareWeb.SharedView")

      render_hook(view, "show_live_modal", params)

      refute has_element?(view, ".modal-title")
    end

    test "ignores a known template sent with another view", %{view: view} do
      params =
        Map.put(
          modal_params("template", "lql_help.html"),
          "view",
          "Elixir.LogflareWeb.SourceView"
        )

      render_hook(view, "show_live_modal", params)

      refute has_element?(view, ".modal-title")
    end

    test "ignores a request without the modal fields", %{view: view} do
      render_hook(view, "show_live_modal", %{"id" => "modal"})

      refute has_element?(view, ".modal-title")
    end

    test "ignores a title that is not a string", %{view: view} do
      render_hook(view, "show_live_modal", Map.put(lql_help_params(), "title", %{"a" => 1}))

      refute has_element?(view, ".modal-title")
    end

    test "opens a known modal after ignoring an unknown one", %{view: view} do
      render_hook(
        view,
        "show_live_modal",
        modal_params("component", "Elixir.LogflareWeb.NoSuchComponent")
      )

      view |> element(".log-settings a[phx-value-id=lql_help_link]") |> render_click()

      assert has_element?(view, ".modal-title", "Logflare Query Language")
    end

    test "keeps an open modal open when an unknown one is requested", %{view: view} do
      view |> element(".log-settings a[phx-value-id=lql_help_link]") |> render_click()

      render_hook(
        view,
        "show_live_modal",
        modal_params("component", "Elixir.LogflareWeb.NoSuchComponent")
      )

      assert has_element?(view, ".modal-title", "Logflare Query Language")
    end
  end

  describe "modal_link" do
    test "raises for a component that is not on the modal allowlist" do
      assigns = %{component: LogflareWeb.AlertComponent, modal_id: "alert", title: "Alert"}

      assert_raise ArgumentError, ~r/LogflareWeb.AlertComponent/, fn ->
        rendered_to_string(~H"""
        <ModalLiveHelpers.modal_link {assigns}>alert</ModalLiveHelpers.modal_link>
        """)
      end
    end

    test "raises for a known template paired with another view" do
      assigns = %{
        template: "lql_help.html",
        view: LogflareWeb.SourceView,
        modal_id: "lql",
        title: "LQL"
      }

      assert_raise ArgumentError, fn ->
        rendered_to_string(~H"""
        <ModalLiveHelpers.modal_link {assigns}>lql</ModalLiveHelpers.modal_link>
        """)
      end
    end
  end

  defp lql_help_params do
    "template"
    |> modal_params("lql_help.html")
    |> Map.put("view", "Elixir.LogflareWeb.SharedView")
  end

  defp modal_params(type, module_or_template) do
    %{
      "type" => type,
      "module-or-template" => module_or_template,
      "id" => "modal",
      "title" => "Modal"
    }
  end
end
