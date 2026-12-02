defmodule Logflare.Repo.Migrations.AddManagedByToAlertQueries do
  use Ecto.Migration

  def change do
    alter table(:alert_queries) do
      add :managed_by, :string
    end
  end
end
