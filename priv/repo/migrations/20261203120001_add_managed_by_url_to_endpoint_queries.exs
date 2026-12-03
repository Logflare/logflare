defmodule Logflare.Repo.Migrations.AddManagedByUrlToEndpointQueries do
  use Ecto.Migration

  def change do
    alter table(:endpoint_queries) do
      add :managed_by_url, :text
    end
  end
end
