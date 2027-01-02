defmodule Logflare.Sources.SystemSourcesWorker do
  @moduledoc """
  Creates the system sources that users with system monitoring on are missing, such as a type
  added by a newer release. A job inserted within 5 minutes of a pending or finished one is
  dropped as a duplicate.
  """

  use Oban.Worker, queue: :default, max_attempts: 3, unique: [period: 300]

  alias Logflare.Sources

  @impl Oban.Worker
  @spec perform(Oban.Job.t()) :: :ok
  def perform(_job) do
    Sources.create_missing_system_sources()
    :ok
  end
end
