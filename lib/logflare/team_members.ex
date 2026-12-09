defmodule Logflare.TeamMembers do
  @moduledoc """
  Manages the members of a team through the management API.

  A member is active or pending. An active member is a `Logflare.TeamUsers.TeamUser`. A
  pending member is a `Logflare.TeamMembers.TeamInvite`: an email with no access.

  A pending member becomes active when the person signs in with the same email, and the
  provider verified that email. See `claim_invites/1`. A pending invite expires after 30 days
  (see `Logflare.TeamMembers.TeamInvite`). The account owner is never a member.

  Emails compare case-insensitively. Each change of members takes the team row lock
  (`Logflare.Teams.lock_team/1`), so two changes cannot pass the plan limit or add the same
  email twice.
  """

  import Ecto.Query

  require Logger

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

  @type status :: :active | :pending | :expired
  @type member :: %{
          email: String.t(),
          name: String.t() | nil,
          status: status(),
          inserted_at: DateTime.t(),
          updated_at: DateTime.t()
        }

  @doc """
  Lists the active, pending and expired members of a team, sorted by email. An email shows
  once. An active member wins over an invite of the same email.
  """
  @spec list_members(Team.t()) :: [member()]
  def list_members(%Team{id: team_id}) do
    active =
      from(tu in TeamUser, where: tu.team_id == ^team_id, order_by: tu.id)
      |> Repo.all()
      |> Enum.map(&to_member/1)
      |> Enum.uniq_by(& &1.email)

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

  Returns `{:ok, :exists, member}` when the email is already an active or pending member. An
  expired invite is replaced with a new one. Returns an error changeset for an invalid email,
  an unknown field, the owner email, or a full team.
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

    with {:ok, _invite} <- Changeset.apply_action(changeset, :insert) do
      insert_invite(team, changeset)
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
  Returns true when the signed-in person is an active member of the team.

  It matches the provider and the provider uid together. It matches the email
  (case-insensitive) only when the provider verified it (`email_verified: true`).
  """
  @spec member?(Team.t(), map()) :: boolean()
  def member?(%Team{} = team, auth_params) when is_map(auth_params) do
    provider_uid_member?(team, auth_params) or verified_email_member?(team, auth_params)
  end

  @doc """
  Turns the unexpired pending invites for the signed-in email into active members. Each claim
  takes the team row lock and deletes its invite first, so an invite that `remove_member/2`
  removed in the meantime adds no member.

  Claims only when `auth_params` has `email_verified: true`, set by the sign-in callback when
  the provider verified the email. Returns the team users that it created or updated. It logs
  a claim that fails.
  """
  @spec claim_invites(map()) :: [TeamUser.t()]
  def claim_invites(%{email_verified: true, email: email} = auth_params) when is_binary(email) do
    email = TeamInvite.normalize_email(email)
    valid_since = TeamInvite.valid_since()

    from(i in TeamInvite,
      where: i.email == ^email and i.inserted_at > ^valid_since,
      preload: [team: :user]
    )
    |> Repo.all()
    |> Enum.flat_map(&claim_invite(&1, email, auth_params))
  end

  def claim_invites(_auth_params), do: []

  @spec claim_invite(TeamInvite.t(), String.t(), map()) :: [TeamUser.t()]
  defp claim_invite(%TeamInvite{team: team} = invite, email, auth_params) do
    if owner_email?(team, email) do
      Repo.delete(invite)
      []
    else
      join_team(invite, auth_params)
    end
  end

  @spec join_team(TeamInvite.t(), map()) :: [TeamUser.t()]
  defp join_team(%TeamInvite{team: team} = invite, auth_params) do
    case claim_locked(invite, auth_params) do
      {:ok, team_user} ->
        BigQueryAdaptor.update_iam_policy()
        BigQueryAdaptor.patch_dataset_access(team.user)
        [team_user]

      {:error, :invite_removed} ->
        []

      {:error, reason} ->
        Logger.warning("team audit: pending team member claim failed",
          action: "team.claim_failed",
          team_id: team.id,
          invite_id: invite.id,
          email: invite.email,
          reason: inspect(reason)
        )

        []
    end
  end

  @spec claim_locked(TeamInvite.t(), map()) ::
          {:ok, TeamUser.t()}
          | {:error, :invite_removed | :limit_reached | :unverified_email | Changeset.t()}
  defp claim_locked(%TeamInvite{id: invite_id, team: team}, auth_params) do
    Repo.transact(fn ->
      :ok = Teams.lock_team(team)

      case Repo.delete_all(from(i in TeamInvite, where: i.id == ^invite_id)) do
        {0, _} -> {:error, :invite_removed}
        {_count, _} -> TeamUsers.insert_or_update_team_user(team, auth_params)
      end
    end)
  end

  @spec insert_invite(Team.t(), Changeset.t()) ::
          {:ok, :created | :exists, member()} | {:error, Changeset.t()}
  defp insert_invite(team, changeset) do
    email = Changeset.fetch_change!(changeset, :email)

    Repo.transact(fn ->
      :ok = Teams.lock_team(team)

      case get_member(team, email) do
        nil -> create_invite(team, changeset)
        %{status: :expired} -> replace_expired_invite(team, email, changeset)
        member -> {:ok, {:exists, member}}
      end
    end)
    |> case do
      {:ok, {result, member}} -> {:ok, result, member}
      {:error, _changeset} = error -> error
    end
  end

  @spec replace_expired_invite(Team.t(), String.t(), Changeset.t()) ::
          {:ok, {:created, member()}} | {:error, Changeset.t()}
  defp replace_expired_invite(team, email, changeset) do
    team |> invite_query(email) |> Repo.delete_all()
    create_invite(team, changeset)
  end

  @spec create_invite(Team.t(), Changeset.t()) ::
          {:ok, {:created, member()}} | {:error, Changeset.t()}
  defp create_invite(team, changeset) do
    if TeamUsers.count_members(team) < team_member_limit(team) do
      with {:ok, invite} <- Repo.insert(changeset) do
        {:ok, {:created, to_member(invite)}}
      end
    else
      {:error, Changeset.add_error(changeset, :email, "cannot be added: the team is full")}
    end
  end

  @spec delete_member(Team.t(), String.t()) :: :ok | {:error, :not_found}
  defp delete_member(team, email) do
    {:ok, {invites, team_users}} =
      Repo.transact(fn ->
        :ok = Teams.lock_team(team)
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

  @spec get_member(Team.t(), String.t()) :: member() | nil
  defp get_member(team, email) do
    cond do
      team_user = team |> team_user_query(email) |> first(:id) |> Repo.one() ->
        to_member(team_user)

      invite = team |> invite_query(email) |> Repo.one() ->
        to_member(invite)

      true ->
        nil
    end
  end

  @spec provider_uid_member?(Team.t(), map()) :: boolean()
  defp provider_uid_member?(%Team{id: team_id}, %{provider: provider, provider_uid: uid})
       when is_binary(provider) and is_binary(uid) do
    from(tu in TeamUser,
      where: tu.team_id == ^team_id and tu.provider == ^provider and tu.provider_uid == ^uid
    )
    |> Repo.exists?()
  end

  defp provider_uid_member?(_team, _auth_params), do: false

  @spec verified_email_member?(Team.t(), map()) :: boolean()
  defp verified_email_member?(team, %{email_verified: true, email: email})
       when is_binary(email) do
    team
    |> team_user_query(TeamInvite.normalize_email(email))
    |> Repo.exists?()
  end

  defp verified_email_member?(_team, _auth_params), do: false

  @spec team_user_query(Team.t(), String.t()) :: Ecto.Query.t()
  defp team_user_query(%Team{id: team_id}, email) do
    from(tu in TeamUser,
      where: tu.team_id == ^team_id and fragment("lower(?)", tu.email) == ^email
    )
  end

  @spec invite_query(Team.t(), String.t()) :: Ecto.Query.t()
  defp invite_query(%Team{id: team_id}, email) do
    from(i in TeamInvite, where: i.team_id == ^team_id and i.email == ^email)
  end

  @spec team_member_limit(Team.t()) :: non_neg_integer()
  defp team_member_limit(%Team{user: user}) do
    %Billing.Plan{limit_team_users_limit: limit} = Billing.get_plan_by_user(user)
    limit
  end

  @spec validate_known_fields(Changeset.t(), map()) :: Changeset.t()
  defp validate_known_fields(changeset, attrs) do
    attrs
    |> Map.keys()
    |> Enum.reject(&(&1 in @allowed_fields))
    |> Enum.reduce(changeset, fn field, acc ->
      Changeset.add_error(acc, :fields, "unknown field: #{field}")
    end)
  end

  @spec validate_not_owner(Changeset.t(), Team.t()) :: Changeset.t()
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

  @spec owner_email?(Team.t(), String.t()) :: boolean()
  defp owner_email?(%Team{user: %{email: owner_email}}, email),
    do: TeamInvite.normalize_email(owner_email) == email

  @spec to_member(TeamUser.t() | TeamInvite.t()) :: member()
  defp to_member(%TeamUser{} = team_user) do
    build_member(team_user, team_user.name, :active)
  end

  defp to_member(%TeamInvite{} = invite) do
    status = if TeamInvite.expired?(invite), do: :expired, else: :pending
    build_member(invite, nil, status)
  end

  @spec build_member(TeamUser.t() | TeamInvite.t(), String.t() | nil, status()) :: member()
  defp build_member(record, name, status) do
    %{
      email: TeamInvite.normalize_email(record.email),
      name: name,
      status: status,
      inserted_at: DateTime.from_naive!(record.inserted_at, "Etc/UTC"),
      updated_at: DateTime.from_naive!(record.updated_at, "Etc/UTC")
    }
  end
end
