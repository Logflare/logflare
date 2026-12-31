defmodule Logflare.Repo.Migrations.IndexOauthAccessTokensCreatedByTeamUser do
  use Ecto.Migration

  # Separate from adding the column, whose lock blocks reads until its transaction ends.
  def change do
    create index(:oauth_access_tokens, [:created_by_team_user_id])
  end
end
