defmodule Logflare.Repo.Migrations.CreateTeamInvites do
  use Ecto.Migration

  def change do
    create table(:team_invites) do
      add :email, :text, null: false
      add :team_id, references(:teams, on_delete: :delete_all), null: false

      timestamps()
    end

    create unique_index(:team_invites, [:team_id, :email])
    create index(:team_invites, [:email])
  end
end
