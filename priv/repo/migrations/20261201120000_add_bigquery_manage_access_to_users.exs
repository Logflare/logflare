defmodule Logflare.Repo.Migrations.AddBigqueryManageAccessToUsers do
  use Ecto.Migration

  def change do
    alter table(:users) do
      add :bigquery_manage_access, :boolean, default: true, null: false
      add :bigquery_managed_service_accounts, {:array, :string}, default: [], null: false
    end
  end
end
