defmodule Logflare.Sources.SystemSourcesWorkerTest do
  use Logflare.DataCase, async: false
  use Oban.Testing, repo: Logflare.Repo

  alias Logflare.Sources.SystemSourcesWorker

  test "job enqueued twice" do
    assert {:ok, %Oban.Job{conflict?: false}} = SystemSourcesWorker.new(%{}) |> Oban.insert()
    assert {:ok, %Oban.Job{conflict?: true}} = SystemSourcesWorker.new(%{}) |> Oban.insert()
    assert :ok = perform_job(SystemSourcesWorker, %{})
  end
end
