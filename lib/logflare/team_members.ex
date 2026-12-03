defmodule Logflare.TeamMembers do
  @moduledoc """
  Manages the members of a team through the management API.

  A member is active or pending. An active member is a `Logflare.TeamUsers.TeamUser`. A
  pending member is a `Logflare.TeamMembers.TeamInvite`: an email with no access.

  A pending member becomes active when the person signs in with the same email, and the
  provider verified that email. See `claim_invites/1`. The account owner is never a member.
  """

  import Ecto.Query

  alias Ecto.Changeset
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Billing
  alias Logflare.Repo
  alias Logflare.TeamMembers.TeamInvite
  alias Logflare.TeamUsers
  alias Logflare.TeamUsers.TeamUser
  alias Logflare.Teams
  alias Logflare.Teams.Team

  @allowed_fields ["email"]

  @type status :: :active | :pending
  @type member :: %{
          email: String.t(),
          name: String.t() | nil,
          status: status(),
          inserted_at: DateTime.t(),
          updated_at: DateTime.t()
        }

  @doc "Lists the active and pending members of a team, sorted by email."
  @spec list_members(Team.t()) :: [member()]
  def list_members(%Team{id: team_id}) do
    active =
      from(tu in TeamUser, where: tu.team_id == ^team_id)
      |> Repo.all()
      |> Enum.map(&to_member/1)

    active_emails = MapSet.new(active, & &1.email)

    pending =
      from(i in TeamInvite, where: i.team_id == ^team_id)
      |> Repo.all()
      |> Enum.map(&to_member/1)
      |> Enum.reject(&MapSet.member?(active_emails, &1.email))

    Enum.sort_by(active ++ pending, & &1.email)
  end

  @doc """
  Adds a pending member to a team by email.

  Returns `{:ok, :exists, member}` when the email is already an active or pending member.
  Returns an error changeset for an invalid email, an unknown field, the owner email, or a
  full team.
  """
  @spec add_member(Team.t(), map()) ::
          {:ok, :created | :exists, member()} | {:error, Changeset.t()}
  def add_member(%Team{} = team, attrs) when is_map(attrs) do
    team = Teams.preload_user(team)

    changeset =
      %TeamInvite{team_id: team.id}
      |> TeamInvite.changeset(attrs)
      |> validate_known_fields(attrs)
      |> validate_not_owner(team)

    with {:ok, invite} <- Changeset.apply_action(changeset, :insert) do
      case get_member(team, invite.email) do
        nil -> insert_invite(team, changeset)
        member -> {:ok, :exists, member}
      end
    end
  end

  @doc """
  Removes a member from a team by email: an active member loses access at once, and a
  pending member can no longer join. The owner cannot be removed.
  """
  @spec remove_member(Team.t(), String.t()) :: :ok | {:error, :not_found | Changeset.t()}
  def remove_member(%Team{} = team, email) when is_binary(email) do
    team = Teams.preload_user(team)
    email = TeamInvite.normalize_email(email)

    if owner_email?(team, email) do
      changeset =
        %TeamInvite{}
        |> Changeset.change(email: email)
        |> Changeset.add_error(:email, "is the account owner and cannot be removed")

      {:error, changeset}
    else
      delete_member(team, email)
    end
  end

  @doc """
  Returns true when the signed-in person is an active member of the team. It matches the
  provider uid or the email, the same as `Logflare.TeamUsers.insert_or_update_team_user/2`.
  """
  @spec member?(Team.t(), map()) :: boolean()
  def member?(%Team{id: team_id}, %{email: email, provider_uid: provider_uid})
      when is_binary(email) and is_binary(provider_uid) do
    email = TeamInvite.normalize_email(email)

    from(tu in TeamUser,
      where:
        tu.team_id == ^team_id and
          (tu.provider_uid == ^provider_uid or fragment("lower(?)", tu.email) == ^email)
    )
    |> Repo.exists?()
  end

  def member?(_team, _auth_params), do: false

  @doc """
  Turns the pending invites for the signed-in email into active members.

  Claims only when `auth_params` has `email_verified: true`, set by the sign-in callback when
  the provider verified the email. Returns the team users that it created or updated.
  """
  @spec claim_invites(map()) :: [TeamUser.t()]
  def claim_invites(%{email_verified: true, email: email} = auth_params) when is_binary(email) do
    email = TeamInvite.normalize_email(email)

    from(i in TeamInvite, where: i.email == ^email, preload: [team: :user])
    |> Repo.all()
    |> Enum.flat_map(&claim_invite(&1, email, auth_params))
  end

  def claim_invites(_auth_params), do: []

  defp claim_invite(%TeamInvite{team: team} = invite, email, auth_params) do
    if owner_email?(team, email) do
      Repo.delete(invite)
      []
    else
      join_team(invite, auth_params)
    end
  end

  defp join_team(%TeamInvite{team: team} = invite, auth_params) do
    case TeamUsers.insert_or_update_team_user(team, auth_params) do
      {:ok, team_user} ->
        Repo.delete(invite)
        BigQueryAdaptor.update_iam_policy()
        BigQueryAdaptor.patch_dataset_access(team.user)
        [team_user]

      {:error, _reason} ->
        []
    end
  end

  defp insert_invite(team, changeset) do
    if member_count(team) < team_member_limit(team) do
      case Repo.insert(changeset) do
        {:ok, invite} -> {:ok, :created, to_member(invite)}
        {:error, _changeset} = error -> error
      end
    else
      {:error, Changeset.add_error(changeset, :email, "cannot be added: the team is full")}
    end
  end

  defp delete_member(team, email) do
    {:ok, {invites, team_users}} =
      Repo.transact(fn ->
        {invites, _} = team |> invite_query(email) |> Repo.delete_all()
        {team_users, _} = team |> team_user_query(email) |> Repo.delete_all()
        {:ok, {invites, team_users}}
      end)

    cond do
      team_users > 0 ->
        BigQueryAdaptor.update_iam_policy()
        BigQueryAdaptor.patch_dataset_access(team.user)
        :ok

      invites > 0 ->
        :ok

      true ->
        {:error, :not_found}
    end
  end

  defp get_member(team, email) do
    cond do
      team_user = team |> team_user_query(email) |> first() |> Repo.one() -> to_member(team_user)
      invite = team |> invite_query(email) |> Repo.one() -> to_member(invite)
      true -> nil
    end
  end

  defp team_user_query(%Team{id: team_id}, email) do
    from(tu in TeamUser,
      where: tu.team_id == ^team_id and fragment("lower(?)", tu.email) == ^email
    )
  end

  defp invite_query(%Team{id: team_id}, email) do
    from(i in TeamInvite, where: i.team_id == ^team_id and i.email == ^email)
  end

  defp member_count(%Team{id: team_id}) do
    team_users = Repo.aggregate(from(tu in TeamUser, where: tu.team_id == ^team_id), :count)
    invites = Repo.aggregate(from(i in TeamInvite, where: i.team_id == ^team_id), :count)
    team_users + invites
  end

  defp team_member_limit(%Team{user: user}) do
    %Billing.Plan{limit_team_users_limit: limit} = Billing.get_plan_by_user(user)
    limit
  end

  defp validate_known_fields(changeset, attrs) do
    attrs
    |> Map.keys()
    |> Enum.reject(&(&1 in @allowed_fields))
    |> Enum.reduce(changeset, fn field, acc ->
      Changeset.add_error(acc, :fields, "unknown field: #{field}")
    end)
  end

  defp validate_not_owner(changeset, team) do
    case Changeset.get_change(changeset, :email) do
      email when is_binary(email) ->
        if owner_email?(team, email) do
          Changeset.add_error(changeset, :email, "is the account owner")
        else
          changeset
        end

      _ ->
        changeset
    end
  end

  defp owner_email?(%Team{user: %{email: owner_email}}, email),
    do: TeamInvite.normalize_email(owner_email) == email

  defp to_member(%TeamUser{} = team_user) do
    build_member(team_user, team_user.name, :active)
  end

  defp to_member(%TeamInvite{} = invite) do
    build_member(invite, nil, :pending)
  end

  defp build_member(record, name, status) do
    %{
      email: record.email,
      name: name,
      status: status,
      inserted_at: DateTime.from_naive!(record.inserted_at, "Etc/UTC"),
      updated_at: DateTime.from_naive!(record.updated_at, "Etc/UTC")
    }
  end
end
