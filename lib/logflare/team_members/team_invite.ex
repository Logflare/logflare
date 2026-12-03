defmodule Logflare.TeamMembers.TeamInvite do
  @moduledoc """
  A pending team member: an email that may join a team.

  A pending member has no access. The person with that email joins the team when they sign
  in with an email that the provider verified. See `Logflare.TeamMembers.claim_invites/1`.
  """

  use TypedEctoSchema

  import Ecto.Changeset

  alias Logflare.Teams.Team

  @max_email_length 254
  @email_format ~r/\A[^\s@]+@[^\s@]+\.[^\s@]+\z/

  typed_schema "team_invites" do
    field :email, :string

    belongs_to :team, Team

    timestamps()
  end

  @doc "Validates and normalizes the email of a pending team member."
  @spec changeset(t(), map()) :: Ecto.Changeset.t()
  def changeset(team_invite, attrs) do
    team_invite
    |> cast(attrs, [:email])
    |> update_change(:email, &normalize_email/1)
    |> validate_required([:email])
    |> validate_length(:email, max: @max_email_length)
    |> validate_format(:email, @email_format, message: "has invalid format")
    |> unique_constraint([:team_id, :email])
  end

  @doc "Trims and downcases an email."
  @spec normalize_email(String.t()) :: String.t()
  def normalize_email(email) when is_binary(email) do
    email
    |> String.trim()
    |> String.downcase()
  end
end
