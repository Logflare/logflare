defmodule Logflare.Repo.Migrations.AddBackendsUpdatedAtIndex do
  use Ecto.Migration

  def change do
    create index(:backends, [:updated_at])
  end
end
