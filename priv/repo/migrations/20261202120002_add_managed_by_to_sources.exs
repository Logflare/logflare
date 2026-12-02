defmodule Logflare.Repo.Migrations.AddManagedByToSources do
  use Ecto.Migration

  def change do
    alter table(:sources) do
      add :managed_by, :string
    end
  end
end
