defmodule Logflare.Repo.Migrations.UpgradeObanToV14 do
  use Ecto.Migration

  alias Logflare.Repo.Migrator

  def up do
    Migrator.with_replicated_execute(fn ->
      Oban.Migration.up(version: 14, prefix: oban_prefix())
    end)
  end

  def down do
    Migrator.with_replicated_execute(fn ->
      Oban.Migration.down(version: 13, prefix: oban_prefix())
    end)
  end

  defp oban_prefix do
    :logflare
    |> Application.get_env(Logflare.Repo, [])
    |> Keyword.get(:schema)
    |> Kernel.||("public")
  end
end
