defmodule Logflare.TeamUsers do
  @moduledoc """
  The TeamUsers context.
  """
  import Ecto.Query, warn: false

  alias Ecto.Changeset
  alias Logflare.Auth
  alias Logflare.Teams
  alias Logflare.Teams.Team
  alias Logflare.Billing
  alias Logflare.Repo
  alias Logflare.Sources.Source
  alias Logflare.TeamUsers.TeamUser

  @max_id 9_223_372_036_854_775_807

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
  Lists the members of the source's team that the given notification setting selects.

  The setting stores IDs as strings. IDs that are not a member of the team are skipped, such as
  those of people who have left.
  """
  @spec list_notified_by_source(Source.t(), [String.t()] | nil) :: [TeamUser.t()]
  def list_notified_by_source(%Source{user_id: user_id}, ids) do
    ids = ids |> List.wrap() |> Enum.flat_map(&parse_id/1)

    if ids == [] do
      []
    else
      Repo.all(
        from tu in TeamUser,
          join: t in assoc(tu, :team),
          where: t.user_id == ^user_id and tu.id in ^ids,
          order_by: tu.id
      )
    end
  end

  @spec parse_id(String.t() | nil) :: [pos_integer()]
  defp parse_id(id) when is_binary(id) do
    case Integer.parse(id) do
      {id, ""} when id in 1..@max_id//1 -> [id]
      _ -> []
    end
  end

  defp parse_id(_id), do: []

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

  def insert_or_update_team_user(team, auth_params) do
    team_id = team.id
    user = team.user

    cond do
      team_user =
          from(u in TeamUser,
            where: u.team_id == ^team_id and u.provider_uid == ^auth_params.provider_uid
          )
          |> Repo.one() ->
        update_team_user(team_user, auth_params)

      team_user =
          from(u in TeamUser, where: u.team_id == ^team_id and u.email == ^auth_params.email)
          |> Repo.one() ->
        update_team_user(team_user, auth_params)

      true ->
        create_team_user_within_limit(team_id, user, auth_params)
    end
  end

  # Locks the team row so concurrent joins count and insert one at a time.
  defp create_team_user_within_limit(team_id, user, auth_params) do
    Repo.transaction(fn ->
      Repo.one!(from t in Team, where: t.id == ^team_id, select: t.id, lock: "FOR UPDATE")
      count = list_team_users_by(team_id: team_id) |> Enum.count()
      %Billing.Plan{limit_team_users_limit: limit} = Billing.get_plan_by_user(user)

      with true <- count < limit,
           {:ok, team_user} <- create_team_user(team_id, auth_params) do
        team_user
      else
        false -> Repo.rollback(:limit_reached)
        {:error, changeset} -> Repo.rollback(changeset)
      end
    end)
  end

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
  Deletes a TeamUser and revokes the access tokens they created.

  With `revoke_tokens?: false` the tokens stay valid, for a member who becomes the account owner.

  ## Examples

      iex> delete_team_user(team_user)
      {:ok, %TeamUser{}}

      iex> delete_team_user(team_user)
      {:error, %Ecto.Changeset{}}

  """
  @spec delete_team_user(TeamUser.t(), Keyword.t()) :: {:ok, TeamUser.t()} | {:error, term()}
  def delete_team_user(%TeamUser{id: id} = team_user, opts \\ []) do
    Repo.transaction(fn ->
      # A token created at the same time waits for this lock, then fails its foreign key check.
      Repo.one(from t in TeamUser, where: t.id == ^id, select: t.id, lock: "FOR UPDATE")

      with :ok <- maybe_revoke_tokens(id, Keyword.get(opts, :revoke_tokens?, true)),
           {:ok, team_user} <- Repo.delete(team_user) do
        team_user
      else
        {:error, reason} -> Repo.rollback(reason)
      end
    end)
  end

  defp maybe_revoke_tokens(_id, false), do: :ok
  defp maybe_revoke_tokens(id, true), do: Auth.revoke_access_tokens_created_by([id])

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
