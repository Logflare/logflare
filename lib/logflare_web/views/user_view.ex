defmodule LogflareWeb.UserView do
  import LogflareWeb.Helpers.Forms
  use LogflareWeb, :view

  alias Logflare.Backends.Adaptor.BigQueryAdaptor

  @doc """
  Returns the emails of the managed service accounts in the Logflare pool.
  """
  @spec managed_service_account_emails() :: [String.t()]
  def managed_service_account_emails, do: BigQueryAdaptor.managed_service_account_emails()
end
