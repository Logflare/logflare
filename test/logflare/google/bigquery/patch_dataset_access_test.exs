defmodule Logflare.Google.BigQuery.PatchDatasetAccessTest do
  # async: false so DataCase runs the Ecto sandbox in shared mode and Mimic in global mode,
  # which the spawned patch Task needs to see the test's DB connection and stubs.
  use Logflare.DataCase, async: false

  alias GoogleApi.BigQuery.V2.Api.Datasets
  alias GoogleApi.BigQuery.V2.Model.Dataset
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
      stub_dataset_labels(%{"logflare_account" => Integer.to_string(user.id)})
      pid = self()

      expect(Datasets, :bigquery_datasets_patch, fn _conn, project, dataset, [body: _body] ->
        send(pid, {:patched, project, dataset})
        {:ok, %Tesla.Env{status: 200}}
      end)

      assert {:ok, :patch_attempted} = BigQuery.patch_dataset_access(user)

      assert_receive {:patched, "my-own-project", "my_dataset"}, 2_000
    end

    test "leaves a dataset in the account's own project alone when it has no account label" do
      user =
        insert(:user,
          bigquery_project_id: "my-own-project",
          bigquery_dataset_id: "my_dataset"
        )

      insert(:source, user: user)
      stub_dataset_labels(nil)
      pid = self()

      stub(Datasets, :bigquery_datasets_patch, fn _conn, project, dataset, _opts ->
        send(pid, {:patched, project, dataset})
        {:ok, %Tesla.Env{status: 200}}
      end)

      assert {:ok, :patch_attempted} = BigQuery.patch_dataset_access(user)

      assert_receive :labels_read, 2_000
      refute_receive {:patched, _project, _dataset}, 500
    end

    test "leaves a dataset in the account's own project alone when it is labeled for another account" do
      user =
        insert(:user,
          bigquery_project_id: "my-own-project",
          bigquery_dataset_id: "my_dataset"
        )

      insert(:source, user: user)
      stub_dataset_labels(%{"logflare_account" => Integer.to_string(user.id + 1)})
      pid = self()

      stub(Datasets, :bigquery_datasets_patch, fn _conn, project, dataset, _opts ->
        send(pid, {:patched, project, dataset})
        {:ok, %Tesla.Env{status: 200}}
      end)

      assert {:ok, :patch_attempted} = BigQuery.patch_dataset_access(user)

      assert_receive :labels_read, 2_000
      refute_receive {:patched, _project, _dataset}, 500
    end
  end

  describe "patch_dataset_labels/1" do
    test "labels the account's dataset in its own project when it was created for the account" do
      user =
        insert(:user, bigquery_project_id: "my-own-project", bigquery_dataset_id: "my_dataset")

      stub_dataset_labels(%{"logflare_account" => Integer.to_string(user.id)})

      expect(Datasets, :bigquery_datasets_patch, fn _conn,
                                                    "my-own-project",
                                                    "my_dataset",
                                                    _opts ->
        {:ok, %Dataset{}}
      end)

      assert {:ok, :patched} = BigQuery.patch_dataset_labels(user)
    end

    test "leaves a dataset in the account's own project alone when it has no account label" do
      user =
        insert(:user, bigquery_project_id: "my-own-project", bigquery_dataset_id: "my_dataset")

      stub_dataset_labels(nil)
      reject(Datasets, :bigquery_datasets_patch, 4)

      assert {:error, :not_patched} = BigQuery.patch_dataset_labels(user)
    end

    test "labels the account's generated dataset in the shared project without reading labels" do
      user = insert(:user)
      own_dataset = User.generate_bq_dataset_id(user.id)
      reject(Datasets, :bigquery_datasets_get, 3)

      expect(Datasets, :bigquery_datasets_patch, fn _conn, _project, ^own_dataset, _opts ->
        {:ok, %Dataset{}}
      end)

      assert {:ok, :patched} = BigQuery.patch_dataset_labels(user)
    end
  end

  defp stub_dataset_labels(labels) do
    pid = self()

    expect(Datasets, :bigquery_datasets_get, fn _conn, "my-own-project", "my_dataset" ->
      send(pid, :labels_read)
      {:ok, %Dataset{labels: labels}}
    end)
  end
end
