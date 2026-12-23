defmodule Logflare.Google.BigQuery.PatchDatasetAccessTest do
  # async: false so DataCase runs the Ecto sandbox in shared mode and Mimic in global mode,
  # which the spawned patch Task needs to see the test's DB connection and stubs.
  use Logflare.DataCase, async: false

  alias GoogleApi.BigQuery.V2.Api.Datasets
  alias Logflare.Google.BigQuery
  alias Logflare.Google.BigQuery.GCPConfig
  alias Logflare.User

  setup do
    insert(:plan)
    :ok
  end

  describe "patch_dataset_access/1" do
    test "uses the account's generated dataset in the shared project" do
      user = insert(:user)
      insert(:source, user: user)
      user = %{user | bigquery_dataset_id: "custom_dataset", bigquery_project_id: nil}

      own_dataset = User.generate_bq_dataset_id(user.id)
      shared_project = GCPConfig.default_project_id()
      pid = self()

      expect(Datasets, :bigquery_datasets_patch, fn _conn, project, dataset, [body: body] ->
        send(pid, {:patched, project, dataset, body.access})
        {:ok, %Tesla.Env{status: 200}}
      end)

      assert {:ok, :patch_attempted} = BigQuery.patch_dataset_access(user)

      assert_receive {:patched, ^shared_project, ^own_dataset, access}, 2_000
      assert Enum.any?(access, &(&1.role == "READER" and &1.userByEmail == user.email))
    end

    test "uses the stored dataset and project when the account has its own project" do
      user =
        insert(:user,
          bigquery_project_id: "my-own-project",
          bigquery_dataset_id: "my_dataset"
        )

      insert(:source, user: user)
      pid = self()

      expect(Datasets, :bigquery_datasets_patch, fn _conn, project, dataset, [body: _body] ->
        send(pid, {:patched, project, dataset})
        {:ok, %Tesla.Env{status: 200}}
      end)

      assert {:ok, :patch_attempted} = BigQuery.patch_dataset_access(user)

      assert_receive {:patched, "my-own-project", "my_dataset"}, 2_000
    end
  end
end
