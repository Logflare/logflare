defmodule Logflare.Users.DeleteUserTest do
  use Logflare.DataCase

  alias Logflare.Backends.SourceSup
  alias Logflare.Google.BigQuery
  alias Logflare.Sources
  alias Logflare.Sources.Source
  alias Logflare.Sources.Source.Supervisor, as: SourceSupervisor
  alias Logflare.User
  alias Logflare.Users

  setup do
    stub(
      GoogleApi.CloudResourceManager.V1.Api.Projects,
      :cloudresourcemanager_projects_set_iam_policy,
      fn _, _project_number, [body: _body] -> {:ok, %Tesla.Env{status: 200, body: ""}} end
    )

    stub(BigQuery, :get_table, fn _source -> {:error, :not_found} end)
    start_supervised!(SourceSupervisor)

    insert(:plan)
    user = insert(:user)
    source = insert(:source, user: user)
    assert %Source{} = source = Sources.Cache.get_by(token: source.token)

    {:ok, user: Users.preload_defaults(user), source: source}
  end

  describe "delete_user/1 source supervisors" do
    test "stops them once the user is deleted", %{user: user, source: source} do
      pid = start_supervised!({SourceSup, source})
      ref = Process.monitor(pid)

      assert {:ok, _} = Users.delete_user(user)

      assert_receive {:DOWN, ^ref, :process, ^pid, _reason}, 5_000
    end

    test "stops them without looking the deleted source up again", %{user: user, source: source} do
      pid = start_supervised!({SourceSup, source})
      ref = Process.monitor(pid)
      reject(&Sources.Cache.get_by_token_or_primary/1)

      assert {:ok, _} = Users.delete_user(user)

      assert_receive {:DOWN, ^ref, :process, ^pid, _reason}, 5_000
    end

    test "keeps them when the user cannot be deleted", %{user: user, source: source} do
      pid = start_supervised!({SourceSup, source})
      changeset = Ecto.Changeset.change(user)
      stub(Logflare.Repo, :delete, fn %User{} -> {:error, changeset} end)

      assert {:error, ^changeset} = Users.delete_user(user)

      _state = :sys.get_state(SourceSupervisor)
      assert Process.alive?(pid)
    end
  end
end
