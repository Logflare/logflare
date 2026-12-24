defmodule Logflare.Google.BigQuery.DeleteDatasetTest do
  use Logflare.DataCase, async: true

  alias GoogleApi.BigQuery.V2.Api.Datasets
  alias GoogleApi.BigQuery.V2.Model.Dataset
  alias Logflare.Google.BigQuery
  alias Logflare.Google.BigQuery.GCPConfig
  alias Logflare.User

  setup do
    insert(:plan)
    :ok
  end

  describe "delete_dataset/1" do
    test "uses the account's generated dataset in the shared project" do
      user = insert(:user)
      user = %{user | bigquery_dataset_id: "custom_dataset", bigquery_project_id: nil}

      own_dataset = User.generate_bq_dataset_id(user.id)
      shared_project = GCPConfig.default_project_id()
      pid = self()

      expect(Datasets, :bigquery_datasets_delete, fn _conn, project, dataset, opts ->
        send(pid, {:deleted, project, dataset, opts})
        {:ok, %Tesla.Env{status: 204}}
      end)

      BigQuery.delete_dataset(user)

      assert_received {:deleted, ^shared_project, ^own_dataset, [deleteContents: true]}
    end

    test "uses the stored dataset and project when the account has its own project" do
      user =
        insert(:user,
          bigquery_project_id: "my-own-project",
          bigquery_dataset_id: "my_dataset"
        )

      stub_dataset_labels(%{"logflare_account" => Integer.to_string(user.id)})
      pid = self()

      expect(Datasets, :bigquery_datasets_delete, fn _conn, project, dataset, opts ->
        send(pid, {:deleted, project, dataset, opts})
        {:ok, %Tesla.Env{status: 204}}
      end)

      BigQuery.delete_dataset(user)

      assert_received {:deleted, "my-own-project", "my_dataset", [deleteContents: true]}
    end

    test "treats the shared project's number as the shared project" do
      project_number = Application.get_env(:logflare, Logflare.Google)[:project_number]

      user =
        insert(:user,
          bigquery_project_id: project_number,
          bigquery_dataset_id: "custom_dataset"
        )

      own_dataset = User.generate_bq_dataset_id(user.id)
      pid = self()

      expect(Datasets, :bigquery_datasets_delete, fn _conn, project, dataset, opts ->
        send(pid, {:deleted, project, dataset, opts})
        {:ok, %Tesla.Env{status: 204}}
      end)

      BigQuery.delete_dataset(user)

      assert_received {:deleted, ^project_number, ^own_dataset, [deleteContents: true]}
    end

    test "falls back to the account's generated dataset in its own project when none is stored" do
      user = insert(:user, bigquery_project_id: "my-own-project", bigquery_dataset_id: nil)
      own_dataset = User.generate_bq_dataset_id(user.id)
      stub_dataset_labels(%{"logflare_account" => Integer.to_string(user.id)})
      pid = self()

      expect(Datasets, :bigquery_datasets_delete, fn _conn, project, dataset, opts ->
        send(pid, {:deleted, project, dataset, opts})
        {:ok, %Tesla.Env{status: 204}}
      end)

      BigQuery.delete_dataset(user)

      assert_received {:deleted, "my-own-project", ^own_dataset, [deleteContents: true]}
    end

    test "keeps a dataset in the account's own project that is labeled for another account" do
      user =
        insert(:user, bigquery_project_id: "my-own-project", bigquery_dataset_id: "my_dataset")

      stub_dataset_labels(%{"logflare_account" => Integer.to_string(user.id + 1)})
      reject(Datasets, :bigquery_datasets_delete, 4)

      assert {:error, _reason} = BigQuery.delete_dataset(user)
    end

    test "keeps a dataset in the account's own project that has no account label" do
      user =
        insert(:user, bigquery_project_id: "my-own-project", bigquery_dataset_id: "my_dataset")

      stub_dataset_labels(nil)
      reject(Datasets, :bigquery_datasets_delete, 4)

      assert {:error, _reason} = BigQuery.delete_dataset(user)
    end

    test "deletes in the shared project without reading the dataset labels" do
      user = insert(:user)
      reject(Datasets, :bigquery_datasets_get, 3)

      expect(Datasets, :bigquery_datasets_delete, fn _conn, _project, _dataset, _opts ->
        {:ok, %Tesla.Env{status: 204}}
      end)

      BigQuery.delete_dataset(user)
    end
  end

  defp stub_dataset_labels(labels) do
    expect(Datasets, :bigquery_datasets_get, fn _conn, "my-own-project", _dataset ->
      {:ok, %Dataset{labels: labels}}
    end)
  end
end
