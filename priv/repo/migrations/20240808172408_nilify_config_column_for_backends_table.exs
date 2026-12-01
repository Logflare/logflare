defmodule Logflare.Repo.Migrations.NilifyConfigColumnForBackendsTable do
  use Ecto.Migration
  import Ecto.Query
  alias Logflare.Ecto.EncryptedMap

  def up do
    from(b in "backends", update: [set: [config: nil]])
    |> repo().update_all([])
  end

  def down do
    # copy configs over
    repo().all(from b in "backends", select: [:id, :config_encrypted])
    |> Enum.each(fn %{id: id} = backend ->
      {:ok, config} = EncryptedMap.load(backend.config_encrypted)

      from(b in "backends",
        where: b.id == ^id,
        update: [set: [config: ^config]]
      )
      |> repo().update_all([])
    end)
  end
end
