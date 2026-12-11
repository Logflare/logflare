defmodule LogflareWeb.SharedView do
  @moduledoc false
  use LogflareWeb, :view

  @spec commit_sha() :: String.t() | nil
  def commit_sha do
    if Application.get_env(:logflare, :show_commit_sha, false) do
      commit_sha(System.get_env("LOGFLARE_COMMIT_SHA"))
    end
  end

  defp commit_sha(sha) when is_binary(sha) and sha != "", do: sha
  defp commit_sha(_sha), do: nil
end
