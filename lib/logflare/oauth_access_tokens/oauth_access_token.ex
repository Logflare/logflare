defmodule Logflare.OauthAccessTokens.OauthAccessToken do
  @moduledoc false
  use TypedEctoSchema
  use ExOauth2Provider.AccessTokens.AccessToken, otp_app: :logflare

  alias Logflare.RecordUsages.RecordUsage
  alias Logflare.TeamUsers.TeamUser

  @derive {Jason.Encoder,
           only: [
             :id,
             :token,
             :scopes,
             :inserted_at,
             :description
           ]}

  typed_schema "oauth_access_tokens" do
    access_token_fields()
    field(:description, :string)
    belongs_to(:created_by_team_user, TeamUser)
    has_one(:usage, RecordUsage, foreign_key: :oauth_access_token_id)
    timestamps()
  end
end
