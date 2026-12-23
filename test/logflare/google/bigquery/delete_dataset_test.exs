defmodule Logflare.Google.BigQuery.DeleteDatasetTest do
  use Logflare.DataCase, async: true

  alias GoogleApi.BigQuery.V2.Api.Datasets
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
      pid = self()

      expect(Datasets, :bigquery_datasets_delete, fn _conn, project, dataset, opts ->
        send(pid, {:deleted, project, dataset, opts})
        {:ok, %Tesla.Env{status: 204}}
      end)

      BigQuery.delete_dataset(user)

      assert_received {:deleted, "my-own-project", ^own_dataset, [deleteContents: true]}
    end
  end
end
