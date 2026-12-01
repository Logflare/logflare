defmodule Logflare.Google.BigQuery.AccessCheck do
  @moduledoc """
  Checks that the service accounts that Logflare uses can work in the dataset of a BYOB account.

  Logflare runs this check when a BYOB account turns off `bigquery_manage_access`, or changes its
  selection of managed service accounts, its project, or its dataset. The check uses the main
  Logflare service account and acts as each selected managed service account. Each account must:

  - read the dataset (`datasets.get`) and list its tables (`tables.list`). The check reads each
    page of tables until it finds a table of one of the user's sources;
  - have `bigquery.jobs.create` on the project (`projects.testIamPermissions`);
  - have `bigquery.tables.create` on the project, or a `WRITER` or `OWNER` entry for the account
    itself in the access list of the dataset. The check does not see an entry for a Google group,
    a domain, `projectWriters`, or `projectOwners`;
  - have `bigquery.tables.get`, `bigquery.tables.getData`, `bigquery.tables.update`, and
    `bigquery.tables.updateData` on a table of one of the user's sources
    (`tables.testIamPermissions`). The check skips this step when the dataset has no source table
    yet.

  When the dataset does not exist, the check stops and returns `{:error, {:dataset_not_found, id}}`.
  When Logflare has no service account, the check returns `{:error, :no_service_account}`.
  """

  alias GoogleApi.BigQuery.V2.Api.Datasets
  alias GoogleApi.BigQuery.V2.Api.Tables
  alias GoogleApi.BigQuery.V2.Model.Dataset
  alias GoogleApi.BigQuery.V2.Model.DatasetAccess
  alias GoogleApi.BigQuery.V2.Model.TableList
  alias GoogleApi.BigQuery.V2.Model.TableListTables
  alias GoogleApi.BigQuery.V2.Model.TableReference
  alias GoogleApi.BigQuery.V2.Model.TestIamPermissionsRequest
  alias GoogleApi.BigQuery.V2.Model.TestIamPermissionsResponse
  alias GoogleApi.CloudResourceManager.V1.Api.Projects
  alias GoogleApi.CloudResourceManager.V1.Model
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Google.BigQuery.GCPConfig
  alias Logflare.Google.BigQuery.GenUtils
  alias Logflare.Sources
  alias Logflare.User

  @project_permissions ["bigquery.jobs.create", "bigquery.tables.create"]
  @dataset_permission "bigquery.tables.create"
  @dataset_write_roles [
    "WRITER",
    "OWNER",
    "roles/bigquery.dataEditor",
    "roles/bigquery.dataOwner",
    "roles/bigquery.admin"
  ]
  @table_permissions [
    "bigquery.tables.get",
    "bigquery.tables.getData",
    "bigquery.tables.update",
    "bigquery.tables.updateData"
  ]
  @list_tables_page_size 1000
  @failures_lead "Logflare cannot use your dataset with these service accounts. Grant the access in Google Cloud IAM, then save again."
  @dataset_grant_hint "the account needs the role directly: a grant on the project, or a WRITER or OWNER entry on the dataset for the service account itself. A dataset entry for a Google group, a domain, projectWriters, or projectOwners does not count"

  @type failure :: {account_email :: String.t(), reason :: String.t()}
  @type error ::
          {:dataset_not_found, dataset_id :: String.t()} | :no_service_account | [failure()]

  @doc """
  Runs the check for each service account that Logflare uses for the user.

  Returns `{:error, failures}` with one `{account_email, reason}` entry for each account that fails.
  Returns `{:error, {:dataset_not_found, dataset_id}}` when the main Logflare service account
  gets a 404 for the dataset. Returns `{:error, :no_service_account}` when Logflare has no main
  service account.
  """
  @spec check(User.t()) :: :ok | {:error, error()}
  def check(%User{} = user) do
    case accounts(user) do
      [{nil, _conn_type} | _managed] -> {:error, :no_service_account}
      accounts -> check_accounts(user, accounts)
    end
  end

  defp check_accounts(user, [{main_email, main_conn_type} | managed]) do
    dataset_id = user.bigquery_dataset_id || User.generate_bq_dataset_id(user)

    target = %{
      project_id: user.bigquery_project_id,
      dataset_id: dataset_id,
      table_ids: source_table_ids(user)
    }

    case check_account(main_email, main_conn_type, target) do
      {:error, :dataset_not_found} ->
        {:error, {:dataset_not_found, dataset_id}}

      main_result ->
        managed_results =
          for {email, conn_type} <- managed,
              do: {email, check_account(email, conn_type, target)}

        collect_failures([{main_email, main_result} | managed_results])
    end
  end

  @doc """
  Returns the service accounts that the check uses, as `{account_email, connection_type}`.

  The first entry is the main Logflare service account. The other entries are the managed service
  accounts that the user selected and that are still in the pool.
  """
  @spec accounts(User.t()) :: [{String.t() | nil, GenUtils.conn_type()}]
  def accounts(%User{} = user) do
    managed =
      for {email, index} <- BigQueryAdaptor.selected_managed_service_accounts(user),
          do: {email, {:managed_service_account, index}}

    [{GCPConfig.service_account(), :default} | managed]
  end

  @doc """
  Returns the parts of an error for display: a lead sentence and one `{account_email, reason}`
  entry for each failing account. A missing dataset has no entries.
  """
  @spec describe_error(error()) :: {String.t(), [failure()]}
  def describe_error({:dataset_not_found, dataset_id}) do
    {"The dataset #{dataset_id} does not exist yet. Create it in BigQuery, or keep Logflare's access management on until the dataset exists.",
     []}
  end

  def describe_error(:no_service_account) do
    {"Logflare has no service account configured. Contact support.", []}
  end

  def describe_error(failures) when is_list(failures), do: {@failures_lead, failures}

  @doc """
  Returns the error as one message. The message names each failing service account and its reason.
  """
  @spec format_error(error()) :: String.t()
  def format_error(error) do
    case describe_error(error) do
      {lead, []} ->
        lead

      {lead, failures} ->
        details = Enum.map_join(failures, " ", fn {email, reason} -> "#{email}: #{reason}." end)
        lead <> " " <> details
    end
  end

  defp collect_failures(results) do
    results
    |> Enum.flat_map(fn
      {_email, :ok} -> []
      {email, {:error, :dataset_not_found}} -> [{email, "cannot find the dataset"}]
      {email, {:error, reason}} -> [{email, reason}]
    end)
    |> case do
      [] -> :ok
      failures -> {:error, failures}
    end
  end

  defp source_table_ids(%User{id: nil}), do: []

  defp source_table_ids(%User{id: user_id}) do
    for source <- Sources.list_source_catalog_by_user(user_id),
        do: BigQueryAdaptor.format_table_name(source.token)
  end

  defp check_account(email, conn_type, target) do
    conn = GenUtils.get_conn(conn_type)

    with {:ok, dataset} <- get_dataset(conn, target),
         {:ok, table_ref} <- find_source_table(conn, target, []),
         {:ok, project_missing} <- missing_project_permissions(conn, target),
         {:ok, table_missing} <- missing_table_permissions(conn, table_ref) do
      dataset_missing = missing_dataset_permissions(project_missing, dataset, email, target)

      project_missing
      |> List.delete(@dataset_permission)
      |> missing_permissions("the project #{target.project_id}")
      |> Kernel.++(dataset_missing)
      |> Kernel.++(table_missing)
      |> report_missing()
    end
  end

  defp get_dataset(conn, target) do
    case Datasets.bigquery_datasets_get(conn, target.project_id, target.dataset_id) do
      {:ok, %Dataset{} = dataset} ->
        {:ok, dataset}

      {:ok, _response} ->
        {:ok, %Dataset{}}

      {:error, %Tesla.Env{status: 404}} ->
        {:error, :dataset_not_found}

      {:error, error} ->
        {:error, "cannot read the dataset (#{error_message(error)})"}
    end
  end

  defp find_source_table(conn, target, page_opts) do
    opts = [maxResults: @list_tables_page_size] ++ page_opts

    case Tables.bigquery_tables_list(conn, target.project_id, target.dataset_id, opts) do
      {:ok, %TableList{} = page} -> next_source_table(conn, target, page)
      {:ok, _response} -> {:ok, nil}
      {:error, error} -> {:error, "cannot list the tables (#{error_message(error)})"}
    end
  end

  defp next_source_table(_conn, %{table_ids: []}, _page), do: {:ok, nil}

  defp next_source_table(conn, target, %TableList{tables: tables, nextPageToken: page_token}) do
    case {source_table(tables || [], target.table_ids), page_token} do
      {nil, token} when is_binary(token) -> find_source_table(conn, target, pageToken: token)
      {ref, _token} -> {:ok, ref}
    end
  end

  defp missing_project_permissions(conn, target) do
    body = %Model.TestIamPermissionsRequest{permissions: @project_permissions}

    case Projects.cloudresourcemanager_projects_test_iam_permissions(conn, target.project_id,
           body: body
         ) do
      {:ok, %Model.TestIamPermissionsResponse{permissions: granted}} ->
        {:ok, @project_permissions -- (granted || [])}

      {:ok, _response} ->
        {:ok, @project_permissions}

      {:error, error} ->
        {:error, "cannot test the project permissions (#{error_message(error)})"}
    end
  end

  defp missing_dataset_permissions(project_missing, %Dataset{access: access}, email, target) do
    if @dataset_permission in project_missing and not dataset_writer?(access, email) do
      ["#{@dataset_permission} on the dataset #{target.dataset_id} (#{@dataset_grant_hint})"]
    else
      []
    end
  end

  defp dataset_writer?(access, email) do
    members = [String.downcase(email), "serviceaccount:" <> String.downcase(email)]

    Enum.any?(access || [], fn %DatasetAccess{} = entry ->
      entry.role in @dataset_write_roles and
        Enum.any?([entry.userByEmail, entry.iamMember], &member?(&1, members))
    end)
  end

  defp member?(value, members) when is_binary(value), do: String.downcase(value) in members
  defp member?(_value, _members), do: false

  defp missing_table_permissions(_conn, nil), do: {:ok, []}

  defp missing_table_permissions(conn, %TableReference{} = ref),
    do: test_table_permissions(conn, ref)

  defp source_table(tables, table_ids) do
    Enum.find_value(tables, fn
      %TableListTables{type: "TABLE", tableReference: %TableReference{tableId: table_id} = ref} ->
        if table_id in table_ids, do: ref

      _table ->
        nil
    end)
  end

  defp test_table_permissions(conn, %TableReference{} = ref) do
    resource = "projects/#{ref.projectId}/datasets/#{ref.datasetId}/tables/#{ref.tableId}"
    body = %TestIamPermissionsRequest{permissions: @table_permissions}
    scope = "the table #{ref.tableId}"

    case Tables.bigquery_tables_test_iam_permissions(conn, resource, body: body) do
      {:ok, %TestIamPermissionsResponse{permissions: granted}} ->
        {:ok, missing_permissions(@table_permissions -- (granted || []), scope)}

      {:ok, _response} ->
        {:ok, missing_permissions(@table_permissions, scope)}

      {:error, error} ->
        {:error, "cannot test the table permissions (#{error_message(error)})"}
    end
  end

  defp missing_permissions([], _scope), do: []
  defp missing_permissions(missing, scope), do: ["#{Enum.join(missing, ", ")} on #{scope}"]

  defp report_missing([]), do: :ok
  defp report_missing(missing), do: {:error, "does not have " <> Enum.join(missing, "; ")}

  defp error_message(error), do: GenUtils.get_tesla_error_message(error) || "unknown error"
end
