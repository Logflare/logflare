defmodule Logflare.TeamMembers.TeamInviteTest do
  use ExUnit.Case, async: true

  alias Logflare.TeamMembers.TeamInvite

  describe "changeset/2" do
    test "normalizes a valid email" do
      changeset = TeamInvite.changeset(%TeamInvite{}, %{"email" => " Ann@Example.COM "})

      assert changeset.valid?
      assert Ecto.Changeset.get_change(changeset, :email) == "ann@example.com"
    end

    test "rejects a missing, malformed or long email" do
      for attrs <- [%{}, %{"email" => "ann"}, %{"email" => String.duplicate("a", 250) <> "@x.io"}] do
        refute TeamInvite.changeset(%TeamInvite{}, attrs).valid?
      end
    end
  end

  test "expired?/1 is true for an invite older than 30 days" do
    now = NaiveDateTime.utc_now() |> NaiveDateTime.truncate(:second)

    assert TeamInvite.expired?(%TeamInvite{inserted_at: NaiveDateTime.add(now, -31, :day)})
    refute TeamInvite.expired?(%TeamInvite{inserted_at: NaiveDateTime.add(now, -29, :day)})
    assert NaiveDateTime.diff(now, TeamInvite.valid_since(), :day) == 30
  end

  test "normalize_email/1 trims and downcases" do
    assert TeamInvite.normalize_email(" A@B.Com ") == "a@b.com"
  end
end
