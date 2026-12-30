defmodule Logflare.Repo.Migrations.AddFingerprintKeysToAlertQueries do
  use Ecto.Migration

  def change do
    alter table(:alert_queries) do
      add :fingerprint_keys, :string
    end
  end
end
