defmodule Logflare.Repo.Migrations.AddCreatedByTeamUserToOauthAccessTokens do
  use Ecto.Migration

  def change do
    alter table(:oauth_access_tokens) do
      add :created_by_team_user_id, references(:team_users, on_delete: :nilify_all)
    end
  end
end
