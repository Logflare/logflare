defmodule LogflareWeb.ManagedByHelpersTest do
  use LogflareWeb.ConnCase, async: true

  alias Logflare.Alerting.AlertQuery
  alias Logflare.Sources.Source
  alias LogflareWeb.ManagedByHelpers

  doctest LogflareWeb.ManagedByHelpers

  describe "notice/1" do
    test "has no link when managed_by_url is nil" do
      html =
        Phoenix.HTML.safe_to_string(ManagedByHelpers.notice(%Source{managed_by: "logflare-iac"}))

      assert html == "Managed by logflare-iac. Change it in code, not here."
      refute html =~ "<a"
    end

    test "links to managed_by_url in a new tab" do
      html =
        %AlertQuery{managed_by: "logflare-iac", managed_by_url: "https://github.com/acme/infra"}
        |> ManagedByHelpers.notice()
        |> Phoenix.HTML.safe_to_string()

      assert [link] = html |> Floki.parse_fragment!() |> Floki.find("a")
      assert Floki.attribute(link, "href") == ["https://github.com/acme/infra"]
      assert Floki.attribute(link, "target") == ["_blank"]
      assert Floki.attribute(link, "rel") == ["noopener noreferrer"]
    end

    test "escapes HTML in the URL and the tool name" do
      html =
        %{
          managed_by: "<b>tool</b>",
          managed_by_url: ~s{https://example.com/"><script>alert(1)</script>}
        }
        |> ManagedByHelpers.notice()
        |> Phoenix.HTML.safe_to_string()

      refute html =~ "<script>"
      refute html =~ "<b>"
      assert html =~ "&lt;script&gt;"
      assert html =~ ~s(href="https://example.com/&quot;&gt;&lt;script&gt;)
      assert [_link] = html |> Floki.parse_fragment!() |> Floki.find("a")
    end
  end

  describe "account_notice/1" do
    test "links managed_by_url and escapes it" do
      html =
        %{managed_by: "logflare-iac", managed_by_url: "https://github.com/acme/infra?a=1&b=2"}
        |> ManagedByHelpers.account_notice()
        |> Phoenix.HTML.safe_to_string()

      assert html =~ "This account is managed by logflare-iac."
      assert html =~ ~s(href="https://github.com/acme/infra?a=1&amp;b=2")
      assert html =~ ~s(rel="noopener noreferrer")
    end
  end

  describe "dependents_notice/2" do
    test "links each dependent that has a managed_by_url" do
      html =
        {[{:alert, "prod.errors", "https://github.com/acme/infra"}, {:source, "logs", nil}], 2}
        |> ManagedByHelpers.dependents_notice("source")
        |> Phoenix.HTML.safe_to_string()

      assert html =~ "Managed resources depend on this source: alert &quot;prod.errors&quot; ("
      assert html =~ ~s(<a href="https://github.com/acme/infra")
      assert html =~ "source &quot;logs&quot;. Change them in code before you delete the source."
    end

    test "counts the dependents that it does not list" do
      html =
        {[{:endpoint, "a", nil}], 12}
        |> ManagedByHelpers.dependents_notice("backend")
        |> Phoenix.HTML.safe_to_string()

      assert html =~ "endpoint &quot;a&quot; and 11 more."
    end

    test "escapes the names" do
      html =
        {[{:source, "<b>x</b>", nil}], 1}
        |> ManagedByHelpers.dependents_notice("source")
        |> Phoenix.HTML.safe_to_string()

      refute html =~ "<b>"
    end
  end

  describe "put_managed_flash/2" do
    @lock %{managed_by: "logflare-iac", managed_by_url: nil}

    test "puts the notice as the error flash on a conn", %{conn: conn} do
      conn =
        conn
        |> Phoenix.ConnTest.init_test_session(%{})
        |> Phoenix.Controller.fetch_flash([])
        |> ManagedByHelpers.put_managed_flash(@lock)

      assert Phoenix.HTML.safe_to_string(Phoenix.Flash.get(conn.assigns.flash, :error)) ==
               "Managed by logflare-iac. Change it in code, not here."
    end

    test "puts the notice as the error flash on a socket" do
      socket =
        ManagedByHelpers.put_managed_flash(
          %Phoenix.LiveView.Socket{assigns: %{__changed__: %{}, flash: %{}}},
          @lock
        )

      assert Phoenix.HTML.safe_to_string(Phoenix.Flash.get(socket.assigns.flash, :error)) ==
               "Managed by logflare-iac. Change it in code, not here."
    end
  end
end
