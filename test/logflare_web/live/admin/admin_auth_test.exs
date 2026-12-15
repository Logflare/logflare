defmodule LogflareWeb.AdminLive.AdminAuthTest do
  use Logflare.DataCase, async: true

  alias LogflareWeb.AdminLive.AdminAuth

  setup do
    insert(:plan)
    :ok
  end

  test "on_mount :ensure_admin allows an admin through" do
    assert {:cont, _socket} = mount(%{"current_email" => insert(:user, admin: true).email})
  end

  test "on_mount :ensure_admin re-checks the DB so a revoked admin is redirected" do
    admin = insert(:user, admin: true)
    Logflare.Repo.update!(Ecto.Changeset.change(admin, admin: false))

    assert {:halt, %{redirected: {:redirect, %{to: "/"}}}} =
             mount(%{"current_email" => admin.email})
  end

  test "on_mount :ensure_admin redirects when session has no email" do
    assert {:halt, %{redirected: {:redirect, %{to: "/"}}}} = mount(%{})
  end

  defp mount(session) do
    socket = %Phoenix.LiveView.Socket{
      private: %{lifecycle: %Phoenix.LiveView.Lifecycle{}, live_temp: %{}}
    }

    AdminAuth.on_mount(:ensure_admin, %{}, session, socket)
  end
end
