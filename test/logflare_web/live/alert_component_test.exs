defmodule LogflareWeb.AlertComponentTest do
  use ExUnit.Case
  alias LogflareWeb.AlertComponent
  import Phoenix.LiveViewTest

  test "renders alert component" do
    assert render_component(AlertComponent, %{
             key: "test",
             alert_class: "alert_class",
             id: "alert_test"
           }) =~ "div"
  end

  test "close event sends a :clear_flash message with the flash key as a string" do
    {:noreply, _socket} =
      AlertComponent.handle_event("close", %{"flash_key" => "info"}, %Phoenix.LiveView.Socket{})

    assert_received {:clear_flash, "info"}
  end

  test "close event with an unknown flash key creates no atom" do
    key = "unknown_flash_#{System.unique_integer([:positive])}"

    {:noreply, _socket} =
      AlertComponent.handle_event("close", %{"flash_key" => key}, %Phoenix.LiveView.Socket{})

    assert_received {:clear_flash, ^key}
    assert_raise ArgumentError, fn -> String.to_existing_atom(key) end
  end

  test "close event with an empty flash key sends it through as an empty string" do
    {:noreply, _socket} =
      AlertComponent.handle_event("close", %{"flash_key" => ""}, %Phoenix.LiveView.Socket{})

    assert_received {:clear_flash, ""}
  end

  test "close event without a string flash key is ignored" do
    socket = %Phoenix.LiveView.Socket{}

    for params <- [%{}, %{"flash_key" => 123}] do
      assert {:noreply, ^socket} = AlertComponent.handle_event("close", params, socket)
      refute_received {:clear_flash, _}
    end
  end
end
