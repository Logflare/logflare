defmodule LogflareWeb.SourceView do
  use LogflareWeb, :view

  import LogflareWeb.Helpers.Forms

  alias Logflare.Billing.Plan
  alias Logflare.ManagedBy
  alias Logflare.Sources
  alias Logflare.Sources.Source
  alias Logflare.TeamUsers.TeamUser
  alias Logflare.User
  alias LogflareWeb.Helpers.BqSchema
  alias LogflareWeb.Router.Helpers, as: Routes
  alias LogflareWeb.Utils

  @spec default_source_retention_days(Plan.t()) :: integer()
  def default_source_retention_days(plan) do
    Sources.source_ttl_to_days(%Source{}, plan)
  end

  @doc """
  The key for the ingest examples of a source: the account's own key for its owner, and a placeholder
  for everyone else.
  """
  @spec example_api_key(User.t() | nil, TeamUser.t() | nil) :: String.t()
  def example_api_key(nil, _team_user), do: "SIGN_IN_FIRST"
  def example_api_key(%User{}, %TeamUser{}), do: "YOUR_ACCESS_TOKEN"
  def example_api_key(%User{api_key: api_key}, nil), do: api_key

  def log_url(route) do
    url = Routes.log_url(LogflareWeb.Endpoint, route) |> URI.parse()

    case url do
      %URI{host: "logflare.app"} ->
        url
        |> Map.put(:authority, "api.logflare.app")
        |> Map.put(:host, "api.logflare.app")

      _ ->
        url
    end
    |> URI.to_string()
  end
end
