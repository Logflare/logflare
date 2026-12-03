defmodule Logflare.Repo.Migrations.AddManagedByUrlToAlertQueries do
  use Ecto.Migration

  def change do
    alter table(:alert_queries) do
      add :managed_by_url, :text
    end
  end
end
