defmodule Logflare.Auth do
  @moduledoc "Authorization context"

  import Ecto.Query

  alias Ecto.Changeset
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.OauthAccessTokens.OauthAccessToken
  alias Logflare.OauthAccessTokens.PartnerOauthAccessToken
  alias Logflare.Partners
  alias Logflare.Partners.Partner
  alias Logflare.Repo
  alias Logflare.Sources.Source
  alias Logflare.Teams.Team
  alias Logflare.User
  alias Logflare.Users
  alias Phoenix.Token

  @max_age_default 86_400

  @email_token_salt "logflare email auth token"
  @invite_token_salt "logflare team invite token"
  @unsubscribe_token_salt "logflare unsubscribe token"
  @user_socket_salt "logflare user socket auth"
  @public_source_salt "logflare public source token"

  @scopes_main_allowed ~w(public ingest query private)
  @scopes_ingest_pattern ~r/^ingest:(?:source|collection):(\d+)$/
  @scopes_query_pattern ~r/^query:endpoint:(\d+)$/
  @max_id 9_223_372_036_854_775_807

  @typedoc "`recipient` is a user id, a team user id, or for `:other_email` an email address."
  @type unsubscribe_claims :: %{
          type: :user_email | :user_schema | :team_user_email | :team_user_schema | :other_email,
          source_id: integer(),
          recipient: integer() | String.t()
        }

  defp env_oauth_config, do: Application.get_env(:logflare, ExOauth2Provider)
  defp env_partner_oauth_config, do: Application.get_env(:logflare, ExOauth2ProviderPartner)

  @doc "Generates an email sign-in token"
  @spec gen_email_token(String.t(), Keyword.t()) :: String.t()
  def gen_email_token(email, opts \\ []) when is_binary(email),
    do: Token.sign(LogflareWeb.Endpoint, @email_token_salt, email, opts)

  @doc "Verifies an email sign-in token once; a replay returns `{:error, :used}`."
  @spec consume_email_token(String.t(), pos_integer()) ::
          {:ok, String.t()} | {:error, :expired | :invalid | :missing | :used}
  def consume_email_token(token, max_age) do
    with {:ok, email} when is_binary(email) <-
           Token.verify(LogflareWeb.Endpoint, @email_token_salt, token, max_age: max_age),
         used = %{token_hash: token_hash(token), inserted_at: NaiveDateTime.utc_now(:second)},
         {1, _} <- Repo.insert_all("used_email_tokens", [used], on_conflict: :nothing) do
      {:ok, email}
    else
      {0, _} -> {:error, :used}
      {:ok, _other} -> {:error, :invalid}
      error -> error
    end
  end

  # Hashes the decoded token, so equivalent encodings have the same hash.
  @spec token_hash(String.t()) :: binary()
  defp token_hash(token) do
    signature = token |> String.split(".") |> List.last()

    :crypto.hash(:sha256, Base.url_decode64!(signature, padding: false))
  end

  @doc "Generates a team invite token"
  @spec gen_invite_token(integer(), Keyword.t()) :: String.t()
  def gen_invite_token(team_id, opts \\ []) when is_integer(team_id),
    do: Token.sign(LogflareWeb.Endpoint, @invite_token_salt, team_id, opts)

  @doc "Verifies a team invite token and returns the team id"
  @spec verify_invite_token(String.t()) ::
          {:ok, integer()} | {:error, :expired | :invalid | :missing}
  def verify_invite_token(token),
    do: Token.verify(LogflareWeb.Endpoint, @invite_token_salt, token, max_age: @max_age_default)

  @doc "Generates a token that turns off one notification of a source for one recipient"
  @spec gen_unsubscribe_token(unsubscribe_claims(), Keyword.t()) :: String.t()
  def gen_unsubscribe_token(%{type: _, source_id: _, recipient: _} = claims, opts \\ []),
    do: Token.sign(LogflareWeb.Endpoint, @unsubscribe_token_salt, claims, opts)

  @doc "Verifies an unsubscribe token"
  @spec verify_unsubscribe_token(String.t()) ::
          {:ok, unsubscribe_claims()} | {:error, :expired | :invalid | :missing}
  def verify_unsubscribe_token(token) do
    Token.verify(LogflareWeb.Endpoint, @unsubscribe_token_salt, token, max_age: @max_age_default)
  end

  @doc "Generates a signed token for the UserSocket user-authenticated connection"
  @spec gen_user_socket_token(integer(), boolean()) :: String.t()
  def gen_user_socket_token(user_id, admin? \\ false)
      when is_integer(user_id) and is_boolean(admin?) do
    Token.sign(LogflareWeb.Endpoint, @user_socket_salt, %{user_id: user_id, admin: admin?})
  end

  @doc "Verifies a user socket token"
  @spec verify_user_socket_token(String.t()) ::
          {:ok, %{user_id: integer(), admin: boolean()}}
          | {:error, :expired | :invalid | :missing}
  def verify_user_socket_token(token) do
    case Token.verify(LogflareWeb.Endpoint, @user_socket_salt, token, max_age: @max_age_default) do
      {:ok, user_id} when is_integer(user_id) -> {:ok, %{user_id: user_id, admin: false}}
      result -> result
    end
  end

  @doc "Generates a signed token for a source public_token value"
  @spec gen_public_source_token(String.t() | integer()) :: String.t()
  def gen_public_source_token(public_token) do
    Token.sign(LogflareWeb.Endpoint, @public_source_salt, public_token)
  end

  @doc "Verifies a signed public source token"
  @spec verify_public_source_token(String.t()) ::
          {:ok, String.t()} | {:error, :expired | :invalid | :missing}
  def verify_public_source_token(token) do
    Token.verify(LogflareWeb.Endpoint, @public_source_salt, token, max_age: @max_age_default)
  end

  @doc "Generates a gravatar link based on the user's email"
  @spec gen_gravatar_link(String.t()) :: String.t()
  def gen_gravatar_link(email) do
    hash = :crypto.hash(:md5, String.trim(email)) |> Base.encode16(case: :lower)
    "https://www.gravatar.com/avatar/" <> hash
  end

  @doc "List Oauth access tokens by user or partner"
  @spec list_valid_access_tokens(User.t() | Partner.t()) :: [OauthAccessToken.t()]
  def list_valid_access_tokens(%User{id: user_id}) do
    Repo.all(
      from(t in OauthAccessToken,
        left_join: usage in assoc(t, :usage),
        where: t.resource_owner_id == ^user_id and is_nil(t.revoked_at),
        where: not ilike(t.scopes, "%partner%"),
        preload: [:created_by_team_user, usage: usage]
      )
    )
  end

  def list_valid_access_tokens(%Partner{id: partner_id}) do
    Repo.all(
      from(t in PartnerOauthAccessToken,
        where: t.resource_owner_id == ^partner_id and is_nil(t.revoked_at),
        where: ilike(t.scopes, "%partner%")
      )
    )
  end

  @doc "Get valid Oauth access tokens by user or partner"
  @spec get_valid_access_token(User.t() | Partner.t(), String.t()) :: OauthAccessToken.t() | nil
  def get_valid_access_token(%User{id: user_id}, token_string) do
    Repo.one(
      from(t in OauthAccessToken,
        where: t.resource_owner_id == ^user_id and is_nil(t.revoked_at),
        where: not ilike(t.scopes, "%partner%"),
        where: t.token == ^token_string
      )
    )
  end

  def get_valid_access_token(%Partner{id: partner_id}, token_string) do
    Repo.one(
      from(t in OauthAccessToken,
        where: t.resource_owner_id == ^partner_id and is_nil(t.revoked_at),
        where: ilike(t.scopes, "%partner%"),
        where: t.token == ^token_string
      )
    )
  end

  @doc """
  Retrieves access token struct by token value.
  Requires resource owner to be provided.

  """
  def get_access_token(%User{}, token) when is_binary(token) do
    ExOauth2Provider.AccessTokens.get_by_token(token, env_oauth_config())
  end

  def get_access_token(%Partner{}, token) when is_binary(token) do
    ExOauth2Provider.AccessTokens.get_by_token(token, env_partner_oauth_config())
  end

  @doc "Creates an Oauth access token with no expiry, linked to the given user or team's user."
  @typep create_attrs :: %{optional(atom() | String.t()) => String.t()}
  @spec create_access_token(Team.t() | User.t() | Partner.t(), create_attrs(), Keyword.t()) ::
          {:ok, OauthAccessToken.t() | PartnerOauthAccessToken.t()} | {:error, Changeset.t()}
  def create_access_token(user_or_team_or_partner, attrs \\ %{}, opts \\ [])

  def create_access_token(%Team{user_id: user_id}, attrs, opts) do
    user_id
    |> Logflare.Users.get()
    |> create_access_token(attrs, opts)
  end

  def create_access_token(%User{} = user, attrs, opts) do
    do_create_user_access_token(user, attrs, [:scopes, :description], opts)
  end

  def create_access_token(%Partner{} = partner, attrs, _opts) do
    run_create_access_token(partner, env_partner_oauth_config(), fn token ->
      token
      |> Changeset.cast(attrs, [:description])
      |> Changeset.put_change(:scopes, "partner")
      |> Changeset.unique_constraint(:token)
    end)
  end

  @doc """
  Creates an access token with a caller-supplied `:token` value.

  Privileged variant of `create_access_token/2` that opts into casting `:token`.
  Only call from trusted code paths where the token value is server-controlled
  (e.g. single-tenant environment seeding). Never forward user-controlled
  request params through this function.
  """
  @spec create_access_token_with_token(User.t(), create_attrs()) ::
          {:ok, OauthAccessToken.t()} | {:error, Changeset.t()}
  def create_access_token_with_token(%User{} = user, attrs) do
    do_create_user_access_token(user, attrs, [:token, :scopes, :description])
  end

  defp do_create_user_access_token(user, attrs, cast_fields, opts \\ []) do
    run_create_access_token(user, env_oauth_config(), fn token ->
      token
      |> Changeset.cast(attrs, cast_fields)
      |> Changeset.put_change(:created_by_team_user_id, opts[:created_by_team_user_id])
      |> Changeset.foreign_key_constraint(:created_by_team_user_id)
      |> validate_scopes(user)
      |> Changeset.unique_constraint(:token)
    end)
  end

  defp run_create_access_token(resource_owner, oauth_config, build_changeset) do
    Repo.transaction(fn ->
      with {:ok, token} <-
             ExOauth2Provider.AccessTokens.create_token(resource_owner, %{}, oauth_config),
           {:ok, token} <- token |> build_changeset.() |> Repo.update() do
        token
      else
        {:error, %Changeset{} = changeset} -> Repo.rollback(changeset)
      end
    end)
  end

  defp validate_scopes(changeset, user) do
    Changeset.validate_change(changeset, :scopes, fn field, scopes ->
      tokens = String.split(scopes)

      cond do
        "partner" in tokens ->
          [{field, "cannot be assigned by users"}]

        Enum.all?(tokens, &valid_scope_token?/1) and
          owns_all?(Source, user, scoped_ids(tokens, @scopes_ingest_pattern)) and
            owns_all?(EndpointQuery, user, scoped_ids(tokens, @scopes_query_pattern)) ->
          []

        true ->
          [{field, "contains unrecognized scope"}]
      end
    end)
  end

  @spec scoped_ids([String.t()], Regex.t()) :: [non_neg_integer()]
  defp scoped_ids(tokens, pattern) do
    for token <- tokens, [_, id] <- [Regex.run(pattern, token)], uniq: true do
      String.to_integer(id)
    end
  end

  @spec owns_all?(module(), User.t(), [non_neg_integer()]) :: boolean()
  defp owns_all?(_schema, _user, []), do: true

  defp owns_all?(schema, %User{id: user_id}, ids) do
    Enum.all?(ids, &(&1 <= @max_id)) and
      Repo.aggregate(from(r in schema, where: r.user_id == ^user_id and r.id in ^ids), :count) ==
        length(ids)
  end

  defp valid_scope_token?(token) do
    token in @scopes_main_allowed or
      Regex.match?(@scopes_ingest_pattern, token) or
      Regex.match?(@scopes_query_pattern, token)
  end

  @doc """
  Verifies a `%OauthAccessToken{}` or string access token.
  If valid, returns the token's associated user.

  Optionally validates if the access token needs to have any required scope.
  """
  @spec verify_access_token(OauthAccessToken.t() | String.t(), String.t() | [String.t()]) ::
          {:ok, OauthAccessToken.t(), User.t()} | {:error, term()}
  def verify_access_token(token, scopes \\ [])

  def verify_access_token(token, scope) when is_binary(scope) do
    verify_access_token_and_fetch_owner(token, [scope])
  end

  def verify_access_token(%OauthAccessToken{token: str_token}, scopes) do
    verify_access_token_and_fetch_owner(str_token, scopes)
  end

  def verify_access_token(%PartnerOauthAccessToken{token: str_token}, scopes) do
    case "partner" in scopes do
      true -> verify_access_token_and_fetch_owner(str_token, scopes)
      false -> {:error, :unauthorized}
    end
  end

  def verify_access_token("" <> str_token, required_scopes) when is_list(required_scopes) do
    verify_access_token_and_fetch_owner(str_token, required_scopes)
  end

  defp verify_access_token_and_fetch_owner(str_token, required_scopes) do
    config =
      case "partner" in required_scopes do
        true -> env_partner_oauth_config()
        false -> env_oauth_config()
      end

    resource_owner = Keyword.get(config, :resource_owner)

    with {:ok, access_token} <- ExOauth2Provider.authenticate_token(str_token, config),
         :ok <- check_scopes(access_token, required_scopes) do
      case get_resource_owner_by_id(resource_owner, access_token.resource_owner_id) do
        {:error, _reason} = err -> err
        owner -> {:ok, access_token, owner}
      end
    end
  end

  defp get_resource_owner_by_id(User, id), do: Users.Cache.get(id)
  defp get_resource_owner_by_id(Partner, id), do: Partners.Cache.get_partner(id)

  @doc """
  Checks that an access token contains any scopes that are provided in a given required scopes list.

  Private scope will allways return `:ok`, except for the partner scope, which only partner tokens
  have. A partner token has no other scope.
  iex> check_scopes(access_token, ["private"])

  iex> check_scopes(%OauthAccessToken{scopes: "ingest:source:1"}, ["ingest:source:1"])
  If multiple scopes are provided, each scope must be in the access token's scope string
    :ok
  only can ingest to token-specified scopes
    iex> check_scopes(%OauthAccessToken{scopes: "ingest:source:1"}, ["ingest"])
    {:error, :unauthorized}

  if scopes to check for are missing, will be unauthorized
    iex> check_scopes(%OauthAccessToken{scopes: "ingest"}, ["ingest", "source:1"])
    {:error, :unauthorized}

  """
  def check_scopes(%_{} = access_token, required_scopes) when is_list(required_scopes) do
    token_scopes = String.split(access_token.scopes || "")

    cond do
      # Partner tokens belong to a partner, so only they match the partner scope.
      "partner" in token_scopes != "partner" in required_scopes ->
        {:error, :unauthorized}

      "private" in token_scopes ->
        :ok

      Enum.empty?(required_scopes) ->
        :ok

      # legacy behaviours
      # empty scope
      Enum.empty?(token_scopes) and Enum.any?(required_scopes, &String.starts_with?(&1, "ingest")) ->
        :ok

      # deprecated scope
      "public" in token_scopes and Enum.any?(required_scopes, &String.starts_with?(&1, "ingest")) ->
        :ok

      Enum.any?(token_scopes, fn scope -> scope in required_scopes end) ->
        :ok

      true ->
        {:error, :unauthorized}
    end
  end

  @doc "Revokes the access tokens that the given team users created."
  @spec revoke_access_tokens_created_by([integer()]) :: :ok | {:error, term()}
  def revoke_access_tokens_created_by(team_user_ids) when is_list(team_user_ids) do
    from(t in OauthAccessToken,
      where: t.created_by_team_user_id in ^team_user_ids and is_nil(t.revoked_at)
    )
    |> Repo.all()
    |> Enum.reduce_while(:ok, fn token, :ok ->
      case revoke_access_token(token) do
        :ok -> {:cont, :ok}
        error -> {:halt, error}
      end
    end)
  end

  @doc "Revokes a given access token."
  @spec revoke_access_token(User.t() | Partner.t(), binary()) :: :ok | {:error, term()}
  def revoke_access_token(user_or_partner, token) when is_binary(token) do
    user_or_partner
    |> get_access_token(token)
    |> revoke_access_token()
  end

  @spec revoke_access_token(OauthAccessToken.t()) :: :ok | {:error, term()}
  def revoke_access_token(%OauthAccessToken{} = token) do
    with {:ok, _token} <- ExOauth2Provider.AccessTokens.revoke(token, env_oauth_config()) do
      :ok
    end
  end
end
