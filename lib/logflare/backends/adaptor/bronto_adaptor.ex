defmodule Logflare.Backends.Adaptor.BrontoAdaptor do
  @moduledoc """
  Adaptor sending logs to [Bronto](https://bronto.io) via OTLP/HTTP
  This adaptor is **ingest-only**

  ## Configuration
  - `region` - Region determining endpoint address
  - `api_key` - an API Key generated within bronto, specific for that region
  - `dataset` - name of the dataset in which to store your data, defaults to the backend name
  - `collection` - namespace of the dataset in the event you wish to organise your data storage
  """

  import Logflare.Utils.Guards, only: [is_non_empty_binary: 1]

  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.Adaptor.HttpBased
  alias Logflare.Backends.Adaptor.OtlpAdaptor
  alias Logflare.Backends.Adaptor.OtlpAdaptor.ProtobufFormatter
  alias Logflare.Backends.Backend

  @behaviour Adaptor
  @behaviour HttpBased.Client

  @region_mapping %{
    "US" => "https://ingestion.us.bronto.io",
    "EU" => "https://ingestion.eu.bronto.io"
  }
  @regions Map.keys(@region_mapping)

  def regions, do: @regions
  def endpoint_per_region(region), do: @region_mapping[region]

  def child_spec(init_arg) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [init_arg]}
    }
  end

  @impl Adaptor
  def start_link({source, backend}) do
    HttpBased.Pipeline.start_link(source, backend, __MODULE__)
  end

  @impl Adaptor
  def cast_config(params, existing_config \\ %{}) do
    types = %{
      region: :string,
      api_key: :string,
      dataset: :string,
      collection: :string
    }

    {existing_config, types}
    |> Ecto.Changeset.cast(params, Map.keys(types))
  end

  @impl Adaptor
  def validate_config(changeset) do
    changeset
    |> Ecto.Changeset.validate_required([:region, :api_key])
    |> Ecto.Changeset.validate_inclusion(:region, @regions)
  end

  @impl Adaptor
  def redact_config(config) do
    config
    |> Map.put(:api_key, "REDACTED")
  end

  @impl Adaptor
  def sanitize_config_for_display(config) do
    Adaptor.mask_config_values(config, except: [:region, :dataset, :collection])
  end

  @impl Adaptor
  def test_connection(args) do
    OtlpAdaptor.Common.test_connection(__MODULE__, args)
  end

  @impl HttpBased.Client
  def client_opts(%Backend{config: config} = backend) do
    headers =
      %{"x-bronto-api-key" => config.api_key}
      |> add_if_present("x-bronto-service-name", dataset(backend))
      |> add_if_present("x-bronto-service-namespace", Map.get(config, :collection))

    [
      url: Path.join(@region_mapping[config.region], "/v1/logs"),
      formatter: ProtobufFormatter,
      headers: headers,
      gzip: true,
      json: false
    ]
  end

  @spec dataset(Backend.t()) :: String.t() | nil
  defp dataset(%Backend{config: %{dataset: dataset}}) when is_non_empty_binary(dataset),
    do: dataset

  defp dataset(%Backend{name: name}), do: name

  @spec add_if_present(map(), String.t(), String.t() | nil) :: map()
  defp add_if_present(headers, key, value) when is_non_empty_binary(value),
    do: Map.put(headers, key, value)

  defp add_if_present(headers, _key, _value), do: headers
end
