defmodule Logflare.Repo.Migrations.CreateUsedEmailTokens do
  use Ecto.Migration

  def change do
    create table(:used_email_tokens, primary_key: false) do
      add :token_hash, :binary, primary_key: true
      timestamps(updated_at: false)
    end
  end
end
