defmodule Logflare.Repo.Migrations.AddIssueRuleFieldsToAlertQueries do
  use Ecto.Migration

  def change do
    alter table(:alert_queries) do
      add :rule_key, :string
      add :group_by_keys, {:array, :string}, null: false, default: []
      add :severity, :string
      add :category, :string
      add :title_column, :string
      add :description_column, :string
      add :check_backend_id, references(:backends, on_delete: :nilify_all)
    end
  end
end
