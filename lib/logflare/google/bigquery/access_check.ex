defmodule Logflare.Google.BigQuery.AccessCheck do
  @moduledoc """
  Checks that the service accounts that Logflare uses can work in the dataset of a BYOB account.

  Logflare runs this check when a BYOB account turns off `bigquery_manage_access`, or changes its
  selection of managed service accounts. The check uses the main Logflare service account and
  acts as each selected managed service account. Each account must read the dataset and list its
  tables. When the dataset has a table, each account must also have `bigquery.tables.getData` and
  `bigquery.tables.updateData` on that table.
  """

  alias GoogleApi.BigQuery.V2.Api.Datasets
  alias GoogleApi.BigQuery.V2.Api.Tables
  alias GoogleApi.BigQuery.V2.Model.TableList
  alias GoogleApi.BigQuery.V2.Model.TableListTables
  alias GoogleApi.BigQuery.V2.Model.TableReference
  alias GoogleApi.BigQuery.V2.Model.TestIamPermissionsRequest
  alias GoogleApi.BigQuery.V2.Model.TestIamPermissionsResponse
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Google.BigQuery.GCPConfig
  alias Logflare.Google.BigQuery.GenUtils
  alias Logflare.User

  @table_permissions ["bigquery.tables.getData", "bigquery.tables.updateData"]

  @type failure :: {account_email :: String.t(), reason :: String.t()}

  @doc """
  Runs the check for each service account that Logflare uses for the user.

  Returns `{:error, failures}` with one `{account_email, reason}` entry for each account that fails.
  """
  @spec check(User.t()) :: :ok | {:error, [failure()]}
  def check(%User{bigquery_project_id: project_id} = user) do
    dataset_id = user.bigquery_dataset_id || User.generate_bq_dataset_id(user)

    user
    |> accounts()
    |> Enum.flat_map(fn {email, conn_type} ->
      conn_type
      |> GenUtils.get_conn()
      |> check_account(project_id, dataset_id)
      |> case do
        :ok -> []
        {:error, reason} -> [{email, reason}]
      end
    end)
    |> case do
      [] -> :ok
      failures -> {:error, failures}
    end
  end

  @doc """
  Returns the service accounts that the check uses, as `{account_email, connection_type}`.

  The first entry is the main Logflare service account. The other entries are the managed service
  accounts that the user selected and that are still in the pool.
  """
  @spec accounts(User.t()) :: [{String.t(), GenUtils.conn_type()}]
  def accounts(%User{} = user) do
    managed =
      for {email, index} <- BigQueryAdaptor.selected_managed_service_accounts(user),
          do: {email, {:managed_service_account, index}}

    [{GCPConfig.service_account(), :default} | managed]
  end

  @doc """
  Returns an error message that names each failing service account and its reason.
  """
  @spec format_failures([failure()]) :: String.t()
  def format_failures(failures) do
    details = Enum.map_join(failures, " ", fn {email, reason} -> "#{email}: #{reason}." end)

    "Logflare cannot use your dataset with these service accounts. Grant the access in Google Cloud IAM, then save again. " <>
      details
  end

  defp check_account(conn, project_id, dataset_id) do
    with :ok <- dataset_readable(conn, project_id, dataset_id),
         {:ok, tables} <- list_tables(conn, project_id, dataset_id) do
      table_permissions(conn, tables)
    end
  end

  defp dataset_readable(conn, project_id, dataset_id) do
    case Datasets.bigquery_datasets_get(conn, project_id, dataset_id) do
      {:ok, _dataset} -> :ok
      {:error, error} -> {:error, "cannot read the dataset (#{error_message(error)})"}
    end
  end

  defp list_tables(conn, project_id, dataset_id) do
    case Tables.bigquery_tables_list(conn, project_id, dataset_id, maxResults: 1) do
      {:ok, %TableList{tables: tables}} -> {:ok, tables || []}
      {:ok, _response} -> {:ok, []}
      {:error, error} -> {:error, "cannot list the tables (#{error_message(error)})"}
    end
  end

  defp table_permissions(_conn, []), do: :ok

  defp table_permissions(conn, [%TableListTables{tableReference: %TableReference{} = ref} | _]) do
    resource = "projects/#{ref.projectId}/datasets/#{ref.datasetId}/tables/#{ref.tableId}"
    body = %TestIamPermissionsRequest{permissions: @table_permissions}

    case Tables.bigquery_tables_test_iam_permissions(conn, resource, body: body) do
      {:ok, %TestIamPermissionsResponse{permissions: granted}} ->
        missing_permissions(@table_permissions -- (granted || []))

      {:ok, _response} ->
        missing_permissions(@table_permissions)

      {:error, error} ->
        {:error, "cannot test the table permissions (#{error_message(error)})"}
    end
  end

  defp missing_permissions([]), do: :ok

  defp missing_permissions(missing),
    do: {:error, "does not have #{Enum.join(missing, ", ")} on the tables"}

  defp error_message(error), do: GenUtils.get_tesla_error_message(error) || "unknown error"
end
