defmodule Logflare.Backends.Adaptor do
  @moduledoc """
  An adaptor represents the module responsible for implementing the interface between the backend and the outside world.

  It should be the **only** point of entry for the backend.
  The Adaptor should consume events from the IngestedEventQueue.
  """

  alias Logflare.Alerting.AlertQuery
  alias Logflare.Backends.AdaptorSupervisor
  alias Logflare.Backends.Backend
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.LogEvent
  alias Logflare.Sources.Source

  @config_display_mask "**********"

  @type t :: module()
  @type query :: EndpointQuery.t() | Ecto.Query.t() | String.t() | {String.t(), [term()]}
  @type source_backend :: {Source.t(), Backend.t()}
  @type start_link_arg :: source_backend() | Backend.t()
  @type query_identifier :: identifier() | Backend.t() | tuple()

  def child_spec(%Source{} = source, %Backend{} = backend) do
    adaptor_module = get_adaptor(backend)

    %{
      id: {adaptor_module, source.id, backend.id},
      start: {AdaptorSupervisor, :start_link, [{source, backend}]}
    }
  end

  @doc """
  Retrieves the module for a given backend
  """
  @spec get_adaptor(Backend.t()) :: module()
  def get_adaptor(%Backend{type: type}) do
    mapping = Backend.adaptor_mapping()
    mapping[type]
  end

  @doc """
  Returns true if the adaptor module exports `fun/arity`, loading the module first so an
  optional callback is not missed when the module has not been loaded yet.
  """
  @spec exports?(module(), atom(), arity()) :: boolean()
  def exports?(module, fun, arity) when is_atom(module) and is_atom(fun) and is_integer(arity) do
    Code.ensure_loaded?(module) and function_exported?(module, fun, arity)
  end

  @spec get_backend_config(Backend.t()) :: map()
  def get_backend_config(%Backend{config: config} = backend) do
    adaptor = get_adaptor(backend)

    if exports?(adaptor, :transform_config, 1) do
      adaptor.transform_config(backend)
    else
      config
    end
  end

  @doc """
  Validate configuration for given adaptor implementation
  """
  @spec cast_and_validate_config(module(), map()) :: Ecto.Changeset.t()
  def cast_and_validate_config(mod, params) when is_atom(mod) do
    params
    |> mod.cast_config()
    |> mod.validate_config()
  end

  @spec cast_and_validate_config(module(), map(), map()) :: Ecto.Changeset.t()
  def cast_and_validate_config(mod, params, existing_config)
      when is_atom(mod) and is_map(existing_config) do
    params
    |> mod.cast_config(existing_config)
    |> mod.validate_config()
  end

  @doc """
  Returns true if a given `Backend`'s adaptor declares default ingest support. This is a
  prerequisite for default ingest; default ingest also requires a consolidated pipeline
  (see `default_ingest_capable?/1`).

  Default to false.
  """
  @spec supports_default_ingest?(Backend.t()) :: boolean()
  def supports_default_ingest?(%Backend{} = backend) do
    adaptor = get_adaptor(backend)

    if exports?(adaptor, :supports_default_ingest?, 0) do
      adaptor.supports_default_ingest?()
    else
      false
    end
  end

  @doc """
  Returns true if a given `Backend` supports consolidated ingestion.

  Defaults to false.
  """
  @spec consolidated_ingest?(Backend.t()) :: boolean()
  def consolidated_ingest?(%Backend{} = backend) do
    adaptor = get_adaptor(backend)

    if exports?(adaptor, :consolidated_ingest?, 0) do
      adaptor.consolidated_ingest?()
    else
      false
    end
  end

  @doc """
  Returns true if a given `Backend` can be an account default ingest backend: its adaptor
  must both support default ingest and run a consolidated pipeline.
  """
  @spec default_ingest_capable?(Backend.t()) :: boolean()
  def default_ingest_capable?(%Backend{} = backend),
    do: supports_default_ingest?(backend) and consolidated_ingest?(backend)

  @doc """
  Notifies a backend's adaptor on the local node that the backend's configuration has
  changed.

  No-op for adaptors that do not implement the optional callback.
  """
  @spec on_backend_config_changed(Backend.t()) :: :ok
  def on_backend_config_changed(%Backend{} = backend) do
    adaptor = get_adaptor(backend)

    if exports?(adaptor, :on_backend_config_changed, 1) do
      adaptor.on_backend_config_changed(backend)
    end

    :ok
  end

  @doc """
  Returns the config keys whose changes an adaptor applies by replacing its ingest pipelines
  in place instead of restarting them.

  Defaults to `[]`.
  """
  @spec pipeline_config_keys(Backend.t()) :: [atom()]
  def pipeline_config_keys(%Backend{} = backend) do
    adaptor = get_adaptor(backend)

    if exports?(adaptor, :pipeline_config_keys, 0) do
      adaptor.pipeline_config_keys()
    else
      []
    end
  end

  @doc """
  Returns the config keys whose changes need no ingest pipeline restart or replacement,
  because the adaptor reads them on every batch or ingestion does not use them.

  Defaults to `[]`.
  """
  @spec runtime_config_keys(Backend.t()) :: [atom()]
  def runtime_config_keys(%Backend{} = backend) do
    adaptor = get_adaptor(backend)

    if exports?(adaptor, :runtime_config_keys, 0) do
      adaptor.runtime_config_keys()
    else
      []
    end
  end

  @doc """
  Replaces a backend's running ingest pipelines on the local node with ones started from
  the given backend.

  No-op for adaptors that do not implement the optional callback.
  """
  @spec replace_pipelines(Backend.t()) :: :ok | {:error, term()}
  def replace_pipelines(%Backend{} = backend) do
    adaptor = get_adaptor(backend)

    if exports?(adaptor, :replace_pipelines, 1) do
      adaptor.replace_pipelines(backend)
    else
      :ok
    end
  end

  @doc """
  Returns whether the backend's ingest pipelines on the local node already run with the
  settings `replace_pipelines/1` would apply from `backend`.

  `true` for adaptors that do not implement the optional callback.
  """
  @spec pipelines_current?(Backend.t()) :: boolean()
  def pipelines_current?(%Backend{} = backend) do
    adaptor = get_adaptor(backend)

    if exports?(adaptor, :pipelines_current?, 1) do
      adaptor.pipelines_current?(backend)
    else
      true
    end
  end

  @doc """
  Notifies the adaptor of a deleted backend's `type` on the local node.

  No-op for adaptors that do not implement the optional callback.
  """
  @spec on_backend_deleted(pos_integer(), atom()) :: :ok
  def on_backend_deleted(backend_id, type) do
    adaptor = Backend.adaptor_mapping()[type]

    if exports?(adaptor, :on_backend_deleted, 1) do
      adaptor.on_backend_deleted(backend_id)
    end

    :ok
  end

  @doc """
  Sanitizes a backend's configuration for display in the UI.

  Delegates to the adaptor's optional `c:sanitize_config_for_display/1` callback.
  Masks every config value when the adaptor does not implement the callback.
  """
  @spec sanitize_config_for_display(Backend.t()) :: map()
  def sanitize_config_for_display(%Backend{config: config} = backend) when is_map(config) do
    adaptor = get_adaptor(backend)

    if exports?(adaptor, :sanitize_config_for_display, 1) do
      adaptor.sanitize_config_for_display(config)
    else
      mask_config_values(config, except: [])
    end
  end

  def sanitize_config_for_display(%Backend{}), do: %{}

  @doc """
  Masks all values in a config map except those under the keys given via `:except`.

  ## Examples

      iex> mask_config_values(%{region: "US1", api_key: "secret"}, except: [:region])
      %{region: "US1", api_key: "**********"}
  """
  @spec mask_config_values(map(), except: [atom()]) :: map()
  def mask_config_values(config, except: allowed_keys)
      when is_map(config) and is_list(allowed_keys) do
    Map.new(config, fn {key, value} ->
      if key in allowed_keys do
        {key, value}
      else
        {key, @config_display_mask}
      end
    end)
  end

  @doc """
  Returns true if a provided `Backend` supports transforming queries.

  Default to false.
  """
  @spec can_transform_query?(Backend.t()) :: boolean()
  def can_transform_query?(%Backend{} = backend) do
    backend
    |> get_adaptor()
    |> exports?(:transform_query, 3)
  end

  @doc """
  Returns true if a provided `Backend` supports mapping of query parameters.

  Default to false.
  """
  @spec can_map_query_parameters?(Backend.t()) :: boolean()
  def can_map_query_parameters?(%Backend{} = backend) do
    backend
    |> get_adaptor()
    |> exports?(:map_query_parameters, 4)
  end

  @doc """
  Returns true if a provided `Backend` supports executing queries.
  """
  @spec can_query?(Backend.t()) :: boolean()
  def can_query?(%Backend{} = backend) do
    backend
    |> get_adaptor()
    |> exports?(:execute_query, 3)
  end

  @callback start_link(start_link_arg()) ::
              {:ok, pid()} | :ignore | {:error, term()}

  @doc """
  Optional callback to manipulate a batch before it is sent. This is pipeline specific, and must be handled by the underlying pipeline.
  """
  @callback format_batch([LogEvent.t()]) :: map() | list(map())
  @callback format_batch([LogEvent.t()], config :: map()) :: map() | list(map())

  @doc """
  Typecasts config params.
  """
  @callback cast_config(param :: map()) :: Ecto.Changeset.t()
  @callback cast_config(param :: map(), existing_config :: map()) :: Ecto.Changeset.t()

  @doc """
  Optional callback to convert an Ecto query to the backend's native SQL format.
  """
  @callback ecto_to_sql(query :: Ecto.Query.t(), opts :: Keyword.t()) ::
              {:ok, {String.t(), [term()]}} | {:error, term()}

  @doc """
  Queries the backend using an endpoint query.

  The `opts` parameter can be used to include backend-specific options.
  """
  @callback execute_query(query_identifier(), query(), opts :: Keyword.t()) ::
              {:ok, QueryResult.t()} | {:error, :not_implemented} | {:error, term()}

  @doc """
  This is useful for adaptors that need special parameter handling, such as PostgreSQL which needs
  to map `@param` style parameters from the original BigQuery query to $1, $2, etc. style parameters
  in the translated PostgreSQL query.

  Returns a list of parameter values in the order expected by the transformed query.

  ## Parameters
    * `original_query` - The original query string before any translation
    * `transformed_query` - The query string after translation/transformation
    * `declared_params` - List of parameter names declared in the original query
    * `input_params` - Map of parameter names to values provided by the user
  """
  @callback map_query_parameters(
              original_query :: String.t(),
              transformed_query :: String.t(),
              declared_params :: [String.t()],
              input_params :: map()
            ) :: [term()]

  @doc """
  Optional callback to manipulate log events before queueing.
  """
  @callback pre_ingest(Source.t(), Backend.t(), [LogEvent.t()]) :: [LogEvent.t()]

  @doc """
  Optional callback to test the underlying connection for an adaptor. May not be applicable for some adaptors.
  """
  @callback test_connection(Backend.t()) :: :ok | {:error, :not_implemented} | {:error, atom()}

  @doc """
  Optional callback to transform a stored backend config before usage.
  Example use cases: when an adaptor extends another adaptor by customizing the end configuration.
  """
  @callback transform_config(backend :: Backend.t()) :: map()

  @doc """
  Optional callback to transform a query from one language/dialect to the backend's expected format.
  This allows adaptors to handle query language transformations specific to their backend.

  If this callback is not implemented or returns `{:error, :not_supported}`,
  the query will be passed through unchanged.

  ## Parameters
    * `query` - The query string to transform
    * `from_language` - The source query language (e.g., :bq_sql, :lql, :pg_sql)
    * `context` - Additional context that might be needed for transformation (e.g., schema_prefix)
  """
  @callback transform_query(query :: String.t(), from_language :: atom(), context :: map()) ::
              {:ok, String.t()} | {:error, term()}

  @doc """
  Sends an alert notification for a given backend.
  """
  @callback send_alert(Backend.t(), AlertQuery.t(), [term()]) :: :ok | {:error, term()}

  @doc """
  Indicates if this adaptor supports being a default ingest backend.
  """
  @callback supports_default_ingest?() :: boolean()

  @doc """
  Indicates if this adaptor uses consolidated ingestion.

  When true, all sources using backends of this type will share a single ingestion
  pipeline keyed by `backend_id` only, enabling larger batch sizes.
  """
  @callback consolidated_ingest?() :: boolean()

  @doc """
  Optional callback invoked on every node after a backend's configuration has changed.

  Allows an adaptor to react to the new configuration, e.g. restarting
  connection pools that captured the previous config when they started.
  """
  @callback on_backend_config_changed(Backend.t()) :: :ok

  @doc """
  Optional callback invoked on every node after a backend of the adaptor's type has been
  deleted, to stop what the adaptor runs for it there.
  """
  @callback on_backend_deleted(backend_id :: pos_integer()) :: :ok

  @doc """
  Optional callback listing config keys that only affect the ingest pipelines, so a change to
  them can be applied with `c:replace_pipelines/1` instead of a restart.
  """
  @callback pipeline_config_keys() :: [atom()]

  @doc """
  Optional callback listing config keys whose changes take effect without restarting or
  replacing the ingest pipelines, because they are read on every batch or not used by
  ingestion.
  """
  @callback runtime_config_keys() :: [atom()]

  @doc """
  Optional callback that replaces the backend's running ingest pipelines on the local node
  with ones started from the latest saved version of the backend, without dropping pending
  events. Implementations may skip pipelines already running with the saved settings.
  """
  @callback replace_pipelines(Backend.t()) :: :ok | {:error, term()}

  @doc """
  Optional callback returning whether the backend's ingest pipelines on the local node
  already run with the settings `c:replace_pipelines/1` would apply from `backend`, so
  the replacement can be skipped. Returns `true` when no pipeline runs.
  """
  @callback pipelines_current?(Backend.t()) :: boolean()

  @doc """
  Validates a given adaptor's configuration, using Ecto.Changeset functions. Accepts a chaangeset
  """
  @callback validate_config(changeset :: Ecto.Changeset.t()) :: Ecto.Changeset.t()

  @doc """
  Redacts a given adaptor's configuration. Return the config unchanged if there is no redaction needed.
  Always works on atom keys - the caller is responsible for normalizing config keys before calling this.
  """
  @callback redact_config(config :: map()) :: map()

  @doc """
  Optional callback to sanitize a given adaptor's configuration for display in the UI.

  Receives the backend config with atom keys and returns a map safe to render,
  masking or transforming sensitive values. Use `mask_config_values/2` for the
  common case of masking all values except an allowed set of keys.

  When not implemented, every config value is masked for display.
  """
  @callback sanitize_config_for_display(config :: map()) :: map()

  @optional_callbacks ecto_to_sql: 2,
                      format_batch: 1,
                      format_batch: 2,
                      execute_query: 3,
                      map_query_parameters: 4,
                      pre_ingest: 3,
                      transform_config: 1,
                      transform_query: 3,
                      send_alert: 3,
                      supports_default_ingest?: 0,
                      consolidated_ingest?: 0,
                      on_backend_config_changed: 1,
                      on_backend_deleted: 1,
                      pipeline_config_keys: 0,
                      runtime_config_keys: 0,
                      replace_pipelines: 1,
                      pipelines_current?: 1,
                      sanitize_config_for_display: 1
end
