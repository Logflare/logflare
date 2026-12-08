defmodule Logflare.Repo.Migrations.AddManagedByToResources do
  use Ecto.Migration

  def change do
    for table <- [:alert_queries, :endpoint_queries, :sources] do
      alter table(table) do
        add :managed_by, :string
        add :managed_by_url, :text
      end
    end
  end
end
