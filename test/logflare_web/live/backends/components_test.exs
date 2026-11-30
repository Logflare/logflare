defmodule LogflareWeb.Backends.ComponentsTest do
  use ExUnit.Case

  import Phoenix.LiveViewTest

  alias LogflareWeb.Backends.Components
  alias Phoenix.LiveView.AsyncResult

  describe "status_indicator/1" do
    test "renders a spinner while the async result is loading" do
      html = render_component(&Components.status_indicator/1, %{status: AsyncResult.loading()})

      assert html =~ "fa-spinner"
      assert html =~ "tw-animate-spin"
      refute html =~ "fa-times"
      refute html =~ "fa-check"
    end

    test "renders a generic query error message when the async result failed" do
      result = AsyncResult.failed(AsyncResult.loading(), {:error, "boom"})
      html = render_component(&Components.status_indicator/1, %{status: result})

      assert html =~ "fa-times"
      assert html =~ "tw-text-red-500"
      assert html =~ "Backend error! Retry your query."
      refute html =~ "fa-spinner"
      refute html =~ "fa-check"
    end

    test "renders a generic query error message on non-error failure" do
      result = AsyncResult.failed(AsyncResult.loading(), {:exit, :boom})
      html = render_component(&Components.status_indicator/1, %{status: result})

      assert html =~ "fa-times"
      assert html =~ "Backend error! Retry your query."
      refute html =~ "fa-spinner"
      refute html =~ "fa-check"
    end

    test "explains that BigQuery connection tests require a source" do
      result = AsyncResult.failed(AsyncResult.loading(), :source_required)
      html = render_component(&Components.status_indicator/1, %{status: result})

      assert html =~ "fa-times"
      assert html =~ "Attach a source or add a drain rule before testing this connection."
      refute html =~ "Backend error!"
    end

    test "renders a check icon when the async result is ok" do
      result = AsyncResult.ok(AsyncResult.loading(), :connected)
      html = render_component(&Components.status_indicator/1, %{status: result})

      assert html =~ "fa-check"
      assert html =~ "tw-text-green-500"
      refute html =~ "fa-spinner"
      refute html =~ "fa-times"
    end

    test "renders the accepted REST insert target and escapes the source name" do
      result =
        AsyncResult.ok(AsyncResult.loading(), %{
          source_name: "<strong>source</strong>",
          destination: "test-project.test_dataset.source_table"
        })

      html = render_component(&Components.status_indicator/1, %{status: result})

      assert html =~ "REST insert accepted."
      assert html =~ "&lt;strong&gt;source&lt;/strong&gt;"
      assert html =~ "test-project.test_dataset.source_table"
      refute html =~ "<strong>source</strong>"
    end
  end
end
