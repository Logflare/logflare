defmodule Logflare.Backends.Cache do
  @moduledoc false

  use Logflare.ContextCache

  alias Logflare.Backends
  alias Logflare.Cache.CachexOps

  def child_spec(_) do
    CachexOps.child_spec(__MODULE__, limit: 100_000, warmer: Backends.CacheWarmer)
  end

  def list_backends(arg), do: apply_repo_fun(__ENV__.function, [arg])
  @spec list_default_ingest_backends(pos_integer()) :: [Backends.Backend.t()]
  def list_default_ingest_backends(user_id) do
    fetch({:list_default_ingest_backends, [user_id]}, fn ->
      Backends.list_default_ingest_backends(user_id)
    end)
  end

  def get_backend(arg), do: apply_repo_fun(__ENV__.function, [arg])

  @doc """
  Returns the backend cached under `get_backend/1` without loading a missing one.
  """
  @spec peek_backend(pos_integer()) :: {:ok, Backends.Backend.t() | nil} | :error
  def peek_backend(id) do
    case Cachex.get(__MODULE__, {:get_backend, [id]}) do
      {:ok, {:cached, backend}} -> {:ok, backend}
      {:ok, nil} -> :error
    end
  end

  @spec put(term(), term()) :: :ok
  def put(key, value) do
    fetch(key, fn -> value end)
    update(key, value)
  end

  defp apply_repo_fun(arg1, arg2) do
    Logflare.ContextCache.apply_fun(Backends, arg1, arg2)
  end
end
