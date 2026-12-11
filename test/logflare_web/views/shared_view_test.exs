defmodule LogflareWeb.SharedViewTest do
  use ExUnit.Case, async: false

  import Phoenix.Template, only: [render_to_string: 4]

  alias LogflareWeb.SharedView

  setup do
    original = Application.get_env(:logflare, :show_commit_sha)

    on_exit(fn ->
      System.delete_env("LOGFLARE_COMMIT_SHA")

      if is_nil(original),
        do: Application.delete_env(:logflare, :show_commit_sha),
        else: Application.put_env(:logflare, :show_commit_sha, original)
    end)
  end

  defp render_logo, do: render_to_string(SharedView, "logo", "html", [])

  test "shows the commit sha when enabled and set" do
    Application.put_env(:logflare, :show_commit_sha, true)
    System.put_env("LOGFLARE_COMMIT_SHA", "abc1234")

    assert render_logo() =~ "(abc1234)"
  end

  test "hides the commit sha when not enabled" do
    Application.put_env(:logflare, :show_commit_sha, false)
    System.put_env("LOGFLARE_COMMIT_SHA", "abc1234")

    refute render_logo() =~ "abc1234"
  end

  test "hides the commit sha when enabled but empty or unset" do
    Application.put_env(:logflare, :show_commit_sha, true)

    System.put_env("LOGFLARE_COMMIT_SHA", "")
    refute render_logo() =~ "commit-sha"

    System.delete_env("LOGFLARE_COMMIT_SHA")
    refute render_logo() =~ "commit-sha"
  end
end
