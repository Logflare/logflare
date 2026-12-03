defmodule Logflare.Repo.Migrations.AddManagedByToUsers do
  use Ecto.Migration

  def change do
    alter table(:users) do
      add :managed_by, :string
      add :managed_by_url, :text
    end
  end
end
