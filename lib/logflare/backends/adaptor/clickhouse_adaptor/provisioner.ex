defmodule Logflare.Backends.Adaptor.ClickHouseAdaptor.Provisioner do
  @moduledoc """
  Provisions the ingest tables of a `ClickHouseAdaptor` backend, and provisions them again
  when the backend's connection settings change.

  One Provisioner runs per backend on each node running the backend's adaptor. It
  provisions again only when the url, port, database, username or password differ from
  those it last provisioned successfully.

  Every attempt reads the backend's committed config from the primary database, since
  `Logflare.Backends.Cache` may lag behind a config change or a just-created backend. A
  failed read, connection test or table creation is retried with exponential backoff,
  capped at one minute, so a config fixed between attempts is used by the next one. The
  process exits normally once the backend is deleted.

  It is assumed that the `ClickHouseAdaptor` is running _before_ starting this process.
  """

  use GenServer

  require Logger

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Backend

  @connection_config_keys [:url, :port, :database, :username, :password]
  @initial_retry_ms :timer.seconds(1)
  @max_retry_ms :timer.minutes(1)

  @doc false
  @spec child_spec(pos_integer()) :: Supervisor.child_spec()
  def child_spec(backend_id) do
    %{
      id: __MODULE__,
      restart: :transient,
      start: {__MODULE__, :start_link, [backend_id]}
    }
  end

  @doc false
  @spec start_link(pos_integer()) :: GenServer.on_start()
  def start_link(backend_id) when is_integer(backend_id) do
    GenServer.start_link(__MODULE__, backend_id,
      name: Backends.via_backend(backend_id, __MODULE__)
    )
  end

  @doc """
  Asks the backend's Provisioner on this node to provision the tables again if the
  backend's connection settings differ from those it last provisioned.

  Call it once the change is committed. Returns without waiting for provisioning. A
  pending retry runs immediately with the backoff reset, unless the connection settings
  are those of the failed attempt. Does nothing when no Provisioner runs for the backend
  on this node.
  """
  @spec config_changed(pos_integer()) :: :ok
  def config_changed(backend_id) do
    GenServer.cast(Backends.via_backend(backend_id, __MODULE__), :config_changed)
  end

  @doc false
  @impl GenServer
  def init(backend_id) do
    Process.flag(:trap_exit, true)

    state = %{
      backend_id: backend_id,
      backend: nil,
      provisioned_hash: nil,
      attempted_hash: nil,
      retry_ms: initial_retry_ms(),
      retry_ref: nil
    }

    {:ok, state, {:continue, :load_backend}}
  end

  @doc false
  @impl GenServer
  def handle_continue(:load_backend, %{backend_id: backend_id} = state) do
    case Backends.read_backend_from_primary(backend_id) do
      {:ok, %Backend{} = backend} ->
        maybe_provision(connection_hash(backend), backend, state)

      {:ok, nil} ->
        {:stop, :normal, state}

      {:error, reason} ->
        schedule_retry("ClickHouse backend lookup failed", reason, state)
    end
  end

  def handle_continue(:reload_pending, %{attempted_hash: attempted_hash} = state) do
    case Backends.read_backend_from_primary(state.backend_id) do
      {:ok, %Backend{} = backend} ->
        case connection_hash(backend) do
          ^attempted_hash ->
            {:noreply, state}

          hash ->
            maybe_provision(hash, backend, %{state | retry_ms: initial_retry_ms(), retry_ref: nil})
        end

      {:ok, nil} ->
        {:stop, :normal, state}

      {:error, _reason} ->
        {:noreply, state}
    end
  end

  def handle_continue(:test_connection, %{backend: backend} = state) do
    case ClickHouseAdaptor.test_ingest_connection(backend) do
      :ok -> {:noreply, state, {:continue, :provision_tables}}
      {:error, reason} -> schedule_retry("ClickHouse test connection failed", reason, state)
    end
  end

  def handle_continue(:provision_tables, %{backend: backend} = state) do
    case ClickHouseAdaptor.provision_ingest_tables(backend) do
      :ok ->
        state = %{
          state
          | backend: nil,
            provisioned_hash: connection_hash(backend),
            retry_ms: initial_retry_ms()
        }

        {:noreply, state, :hibernate}

      {:error, reason} ->
        schedule_retry("ClickHouse provisioning failed", reason, state)
    end
  end

  @doc false
  @impl GenServer
  def handle_cast(:config_changed, %{retry_ref: nil} = state),
    do: {:noreply, state, {:continue, :load_backend}}

  def handle_cast(:config_changed, state), do: {:noreply, state, {:continue, :reload_pending}}

  @doc false
  @impl GenServer
  def handle_info({:retry, ref}, %{retry_ref: ref} = state),
    do: {:noreply, %{state | retry_ref: nil}, {:continue, :load_backend}}

  def handle_info({:retry, _stale_ref}, state), do: {:noreply, state}

  def handle_info({:EXIT, _pid, _reason}, state), do: {:noreply, state}

  @spec maybe_provision(integer(), Backend.t(), map()) ::
          {:noreply, map(), :hibernate | {:continue, :test_connection}}
  defp maybe_provision(hash, _backend, %{provisioned_hash: hash} = state),
    do: {:noreply, state, :hibernate}

  defp maybe_provision(hash, backend, state),
    do:
      {:noreply, %{state | backend: backend, attempted_hash: hash}, {:continue, :test_connection}}

  @spec schedule_retry(String.t(), term(), map()) :: {:noreply, map()}
  defp schedule_retry(message, reason, %{retry_ms: retry_ms} = state) do
    Logger.warning(message,
      backend_id: state.backend_id,
      host: config_host(state.backend),
      error_string: inspect(reason),
      retry_in_ms: retry_ms
    )

    retry_ref = make_ref()
    Process.send_after(self(), {:retry, retry_ref}, retry_ms)

    {:noreply,
     %{
       state
       | provisioned_hash: nil,
         retry_ms: min(retry_ms * 2, max_retry_ms()),
         retry_ref: retry_ref
     }}
  end

  defp connection_hash(%Backend{config: config}),
    do: config |> Map.take(@connection_config_keys) |> :erlang.phash2()

  @spec config_host(Backend.t() | nil) :: String.t() | nil
  defp config_host(%Backend{config: %{url: url}}) when is_binary(url), do: URI.parse(url).host
  defp config_host(_backend), do: nil

  defp initial_retry_ms,
    do: Application.get_env(:logflare, __MODULE__)[:initial_retry_ms] || @initial_retry_ms

  defp max_retry_ms,
    do: Application.get_env(:logflare, __MODULE__)[:max_retry_ms] || @max_retry_ms

  @doc false
  @impl GenServer
  def terminate(:normal, _state), do: :ok
  def terminate(:shutdown, _state), do: :ok
  def terminate({:shutdown, _reason}, _state), do: :ok

  def terminate(reason, %{backend_id: backend_id}) do
    Logger.warning("Terminating #{__MODULE__}: '#{inspect(reason)}'", backend_id: backend_id)

    :ok
  end
end
