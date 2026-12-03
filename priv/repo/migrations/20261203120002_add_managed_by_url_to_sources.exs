defmodule Logflare.Repo.Migrations.AddManagedByUrlToSources do
  use Ecto.Migration

  def change do
    alter table(:sources) do
      add :managed_by_url, :text
    end
  end
end
