defmodule Logflare.Repo.Migrations.AddIssueFieldsToAlertQueries do
  use Ecto.Migration

  def change do
    alter table(:alert_queries) do
      add :group_by_keys, {:array, :string}, null: false, default: []
      add :severity, :string
      add :category, :string
      add :title_column, :string
      add :description_column, :string
    end
  end
end
