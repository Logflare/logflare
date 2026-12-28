defmodule Logflare.Auth.UsedEmailTokenPruner do
  @moduledoc """
  Deletes used email token records. They are kept for a day, far longer than a token
  is valid plus clock skew, so a slow sign-in can never outlive the record that blocks its replay.
  """
  use Oban.Worker, queue: :default, max_attempts: 1

  import Ecto.Query

  alias Logflare.Repo

  @impl Oban.Worker
  def perform(_job) do
    Repo.delete_all(from t in "used_email_tokens", where: t.inserted_at < ago(1, "day"))
    :ok
  end
end
