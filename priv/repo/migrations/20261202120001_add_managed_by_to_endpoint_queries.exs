defmodule Logflare.Repo.Migrations.AddManagedByToEndpointQueries do
  use Ecto.Migration

  def change do
    alter table(:endpoint_queries) do
      add :managed_by, :string
    end
  end
end
