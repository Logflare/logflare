defmodule LogflareWeb.UserView do
  import LogflareWeb.Helpers.Forms
  use LogflareWeb, :view

  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Google.BigQuery.AccessCheck

  @doc """
  Returns the emails of the managed service accounts in the Logflare pool.
  """
  @spec managed_service_account_emails() :: [String.t()]
  def managed_service_account_emails, do: BigQueryAdaptor.managed_service_account_emails()

  @doc """
  Returns the errors of `bigquery_manage_access` that do not come from the access check.
  """
  @spec manage_access_errors(Phoenix.HTML.Form.t()) :: [{String.t(), keyword()}]
  def manage_access_errors(form) do
    for {_message, opts} = error <- Keyword.get_values(form.errors, :bigquery_manage_access),
        not Keyword.has_key?(opts, :access_check),
        do: error
  end

  @doc """
  Returns each access check error of `bigquery_manage_access` as a lead sentence and a list of
  `{account_email, reason}` entries. See `Logflare.Google.BigQuery.AccessCheck.describe_error/1`.
  """
  @spec access_check_errors(Phoenix.HTML.Form.t()) :: [{String.t(), [AccessCheck.failure()]}]
  def access_check_errors(form) do
    for {_message, opts} <- Keyword.get_values(form.errors, :bigquery_manage_access),
        Keyword.has_key?(opts, :access_check),
        do: AccessCheck.describe_error(opts[:access_check])
  end
end
