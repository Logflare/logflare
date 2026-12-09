defmodule Logflare.TeamUsers do
  @moduledoc """
  The TeamUsers context.
  """
  import Ecto.Query, warn: false

  alias Ecto.Changeset
  alias Logflare.Teams
  alias Logflare.Teams.Team
  alias Logflare.Billing
  alias Logflare.Repo
  alias Logflare.TeamMembers.TeamInvite
  alias Logflare.TeamUsers.TeamUser

  @doc """
  Returns the list of team_users.

  ## Examples

      iex> list_team_users()
      [%TeamUser{}, ...]

  """
  def list_team_users do
    Repo.all(TeamUser)
  end

  def list_team_users_by_and_preload(kv) do
    query =
      from t in TeamUser,
        where: ^kv,
        select: t,
        preload: [:team]

    Repo.all(query)
  end

  def list_team_users_by(kv) do
    query =
      from t in TeamUser,
        where: ^kv,
        select: t

    Repo.all(query)
  end

  @doc """
  Gets a single team_user.

  Raises `Ecto.NoResultsError` if the Team user does not exist.

  ## Examples

      iex> get_team_user!(123)
      %TeamUser{}

      iex> get_team_user!(456)
      ** (Ecto.NoResultsError)

  """
  def get_team_user_by(kv), do: Repo.get_by(TeamUser, kv)

  @doc """
  Signs a person in to a team. It updates the team user that matches the provider and the
  provider uid, or else the email (case-insensitive) when the provider verified it
  (`email_verified: true`). An unverified email of an existing team user returns
  `{:error, :unverified_email}`. Otherwise it creates a team user when the team has a free
  slot.

  Active members and unexpired pending invites (`Logflare.TeamMembers.TeamInvite`) count
  toward the plan limit. The invite of the same email does not count, because it holds the
  slot for this person. The function deletes that invite. It takes the team row lock, so it
  cannot race with another member change.
  """
  @spec insert_or_update_team_user(Team.t(), map()) ::
          {:ok, TeamUser.t()} | {:error, :limit_reached | :unverified_email | Changeset.t()}
  def insert_or_update_team_user(%Team{} = team, auth_params) do
    Repo.transact(fn ->
      :ok = Teams.lock_team(team)

      team
      |> find_team_user(auth_params)
      |> upsert_team_user(team, auth_params)
      |> delete_claimed_invites(team)
    end)
  end

  @doc """
  Counts the members of a team: the distinct lowercased emails of the team users and of the
  unexpired pending invites. It does not count `except_email`.
  """
  @spec count_members(Team.t(), String.t() | nil) :: non_neg_integer()
  def count_members(%Team{id: team_id}, except_email \\ nil) do
    valid_since = TeamInvite.valid_since()

    invite_emails =
      from(i in TeamInvite,
        where: i.team_id == ^team_id and i.inserted_at > ^valid_since,
        select: %{email: i.email}
      )

    from(tu in TeamUser,
      where: tu.team_id == ^team_id,
      select: %{email: fragment("lower(?)", tu.email)}
    )
    |> union(^invite_emails)
    |> subquery()
    |> exclude_email(except_email)
    |> select([m], count(m.email, :distinct))
    |> Repo.one()
  end

  @spec exclude_email(Ecto.Query.t(), String.t() | nil) :: Ecto.Query.t()
  defp exclude_email(query, nil), do: query

  defp exclude_email(query, email),
    do: where(query, [m], m.email != ^TeamInvite.normalize_email(email))

  @spec find_team_user(Team.t(), map()) :: TeamUser.t() | :unverified_email | nil
  defp find_team_user(team, auth_params) do
    find_by_provider_uid(team, auth_params) || find_by_email(team, auth_params)
  end

  @spec find_by_provider_uid(Team.t(), map()) :: TeamUser.t() | nil
  defp find_by_provider_uid(%Team{id: team_id}, %{provider: provider, provider_uid: uid})
       when is_binary(provider) and is_binary(uid) do
    from(tu in TeamUser,
      where: tu.team_id == ^team_id and tu.provider == ^provider and tu.provider_uid == ^uid
    )
    |> Repo.one()
  end

  defp find_by_provider_uid(_team, _auth_params), do: nil

  @spec find_by_email(Team.t(), map()) :: TeamUser.t() | :unverified_email | nil
  defp find_by_email(%Team{id: team_id}, %{email: email} = auth_params) when is_binary(email) do
    from(tu in TeamUser,
      where:
        tu.team_id == ^team_id and
          fragment("lower(?)", tu.email) == ^TeamInvite.normalize_email(email),
      order_by: tu.id,
      limit: 1
    )
    |> Repo.one()
    |> verified_match(auth_params)
  end

  defp find_by_email(_team, _auth_params), do: nil

  @spec verified_match(TeamUser.t() | nil, map()) :: TeamUser.t() | :unverified_email | nil
  defp verified_match(%TeamUser{} = team_user, %{email_verified: true}), do: team_user
  defp verified_match(%TeamUser{}, _auth_params), do: :unverified_email
  defp verified_match(nil, _auth_params), do: nil

  @spec upsert_team_user(TeamUser.t() | :unverified_email | nil, Team.t(), map()) ::
          {:ok, TeamUser.t()} | {:error, :limit_reached | :unverified_email | Changeset.t()}
  defp upsert_team_user(:unverified_email, _team, _auth_params), do: {:error, :unverified_email}

  defp upsert_team_user(%TeamUser{} = team_user, _team, auth_params),
    do: update_team_user(team_user, auth_params)

  defp upsert_team_user(nil, team, auth_params) do
    %Billing.Plan{limit_team_users_limit: limit} =
      team |> Teams.preload_user() |> Map.fetch!(:user) |> Billing.get_plan_by_user()

    if count_members(team, Map.get(auth_params, :email)) < limit do
      create_team_user(team.id, auth_params)
    else
      {:error, :limit_reached}
    end
  end

  @spec delete_claimed_invites(
          {:ok, TeamUser.t()} | {:error, :limit_reached | :unverified_email | Changeset.t()},
          Team.t()
        ) :: {:ok, TeamUser.t()} | {:error, :limit_reached | :unverified_email | Changeset.t()}
  defp delete_claimed_invites({:ok, %TeamUser{email: email}} = result, %Team{id: team_id}) do
    from(i in TeamInvite,
      where: i.team_id == ^team_id and i.email == ^TeamInvite.normalize_email(email)
    )
    |> Repo.delete_all()

    result
  end

  defp delete_claimed_invites(error, _team), do: error

  def get_team_user!(id), do: Repo.get!(TeamUser, id)

  def get_team_user(id), do: Repo.get(TeamUser, id)

  def get_team_user_and_preload(id) do
    case Repo.get(TeamUser, id) do
      nil ->
        nil

      team_user ->
        Repo.preload(team_user, :team)
    end
  end

  def preload_defaults(team_user) do
    team_user
    |> Repo.preload(:team)
  end

  @doc """
  Creates a team_user.

  ## Examples

      iex> create_team_user(%{field: value})
      {:ok, %TeamUser{}}

      iex> create_team_user(%{field: bad_value})
      {:error, %Ecto.Changeset{}}

  """
  def create_team_user(team_id, team_user_attrs \\ %{}) do
    Teams.get_team!(team_id)
    |> Ecto.build_assoc(:team_users)
    |> TeamUser.changeset(team_user_attrs)
    |> Repo.insert()
  end

  @doc """
  Updates a team_user.

  ## Examples

      iex> update_team_user(team_user, %{field: new_value})
      {:ok, %TeamUser{}}

      iex> update_team_user(team_user, %{field: bad_value})
      {:error, %Ecto.Changeset{}}

  """
  def update_team_user(%TeamUser{} = team_user, attrs) do
    team_user
    |> TeamUser.changeset(attrs)
    |> Repo.update()
  end

  @doc """
  Updates editable profile fields without changing authentication identity.
  """
  @spec update_team_user_profile(TeamUser.t(), map()) ::
          {:ok, TeamUser.t()} | {:error, Changeset.t()}
  def update_team_user_profile(%TeamUser{} = team_user, attrs) do
    team_user
    |> TeamUser.profile_changeset(attrs)
    |> Repo.update()
  end

  @doc """
  Deletes a TeamUser.

  ## Examples

      iex> delete_team_user(team_user)
      {:ok, %TeamUser{}}

      iex> delete_team_user(team_user)
      {:error, %Ecto.Changeset{}}

  """
  def delete_team_user(%TeamUser{} = team_user) do
    Repo.delete(team_user)
  end

  @doc """
  Returns an `%Ecto.Changeset{}` for tracking team_user changes.

  ## Examples

      iex> change_team_user(team_user)
      %Ecto.Changeset{source: %TeamUser{}}

  """
  def change_team_user(%TeamUser{} = team_user) do
    TeamUser.changeset(team_user, %{})
  end
end
