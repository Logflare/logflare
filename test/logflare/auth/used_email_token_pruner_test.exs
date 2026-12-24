defmodule Logflare.Auth.UsedEmailTokenPrunerTest do
  use Logflare.DataCase, async: true
  use Oban.Testing, repo: Logflare.Repo

  alias Logflare.Auth.UsedEmailTokenPruner
  alias Logflare.Repo

  test "deletes used token records older than a day" do
    now = NaiveDateTime.utc_now(:second)

    Repo.insert_all("used_email_tokens", [
      %{token_hash: "old", inserted_at: NaiveDateTime.add(now, -86_401)},
      %{token_hash: "recent", inserted_at: NaiveDateTime.add(now, -86_000)}
    ])

    assert :ok = perform_job(UsedEmailTokenPruner, %{})
    assert Repo.all(from t in "used_email_tokens", select: t.token_hash) == ["recent"]
  end
end
