defmodule Logflare.Backends.ConfigSecrets do
  @moduledoc """
  Rules for the secrets in a stored backend config when the backend is updated.

  Clients see secrets as the redacted values of `c:Logflare.Backends.Adaptor.redact_config/1` and
  send those back for the fields they leave alone.
  """

  alias Ecto.Changeset
  alias Logflare.Backends.Adaptor.HttpBased.Headers

  @redacted_value Headers.redacted_value()

  @doc """
  Returns the config to fill a form with. Fields without a value stay empty.
  """
  @spec redact(map(), module()) :: map()
  def redact(config, adaptor) do
    config = atomize_keys(config)
    redacted = adaptor.redact_config(config)

    Map.new(config, fn
      {field, value} when value in [nil, ""] -> {field, value}
      {field, _value} -> {field, redacted[field]}
    end)
  end

  @doc """
  Replaces redacted values in `params` with the stored ones.

  A header can be renamed without its value. `params["renamed_headers"]` then maps the new name to
  the stored name. The value of a sensitive header doesn't move to a name that is shown to clients.
  """
  @spec restore(map(), module(), map()) :: map()
  def restore(params, _adaptor, stored) when map_size(stored) == 0, do: params

  def restore(params, adaptor, stored) do
    stored = atomize_keys(stored)
    redacted = adaptor.redact_config(stored)

    params
    |> Map.reject(fn {field, value} ->
      field = existing_atom(field)

      not is_map(value) and is_map_key(redacted, field) and redacted[field] == value and
        redacted[field] != stored[field]
    end)
    |> restore_headers(stored[:headers])
  end

  @doc """
  Adds an error for each field that would be saved with a redacted value.

  `restored` are the params after `restore/3`. A URL with a password in it only matches the stored
  one as a whole, so after an edit the password has to be in it again.
  """
  @spec validate_redacted(Changeset.t(), module(), map(), map()) :: Changeset.t()
  def validate_redacted(%Changeset{valid?: true} = changeset, adaptor, restored, stored)
      when map_size(stored) > 0 do
    config = changeset |> Changeset.apply_changes() |> atomize_keys()

    for {field, value} <- atomize_keys(restored),
        is_binary(value),
        redacted_value?(adaptor, config, field, value),
        reduce: changeset do
      acc -> Changeset.add_error(acc, field, "has a redacted value. Enter the real one.")
    end
  end

  def validate_redacted(changeset, _adaptor, _restored, _stored), do: changeset

  # Other text can hold the same word, so the word must be what the adaptor puts there.
  @spec redacted_value?(module(), map(), atom(), String.t()) :: boolean()
  defp redacted_value?(adaptor, config, field, value) do
    entered = String.replace(value, @redacted_value, "entered")

    entered != value and adaptor.redact_config(Map.put(config, field, entered))[field] == value
  end

  @doc """
  Adds an error for each stored secret that `params` leaves out when the config sends data to a
  new destination.

  `params` are the submitted ones, before `restore/3`.
  """
  @spec validate_destination(Changeset.t(), module(), map(), map()) :: Changeset.t()
  def validate_destination(%Changeset{valid?: true} = changeset, adaptor, params, stored)
      when map_size(stored) > 0 do
    stored = atomize_keys(stored)
    config = changeset |> Changeset.apply_changes() |> atomize_keys()

    if function_exported?(adaptor, :destination_fields, 0) and
         new_destination?(adaptor.destination_fields(), config, stored) do
      redacted = adaptor.redact_config(config)

      # A field that the adaptor leaves out is not a secret, and clients can't send it.
      config
      |> Map.take(Map.keys(redacted))
      |> Map.drop(adaptor.destination_fields())
      |> Enum.filter(fn {field, value} ->
        kept_secret?(value, redacted[field], submitted(params, field))
      end)
      |> Enum.reduce(changeset, fn {field, _value}, acc ->
        Changeset.add_error(acc, field, "must be entered again when the destination changes")
      end)
    else
      changeset
    end
  end

  def validate_destination(changeset, _adaptor, _params, _stored), do: changeset

  @spec new_destination?([atom()], map(), map()) :: boolean()
  defp new_destination?(fields, config, stored),
    do: destinations(fields, config) -- destinations(fields, stored) != []

  @spec destinations([atom()], map()) :: [term()]
  defp destinations(fields, config) do
    fields
    |> Enum.flat_map(fn field ->
      case config[field] do
        %{} = values -> Map.values(values)
        value -> [value]
      end
    end)
    |> Enum.reject(&(&1 in [nil, ""]))
    |> Enum.uniq()
  end

  @spec kept_secret?(term(), term(), term()) :: boolean()
  defp kept_secret?(value, redacted, _submitted) when value in [nil, ""] or value == redacted,
    do: false

  defp kept_secret?(%{} = headers, redacted, submitted) do
    submitted = if is_map(submitted), do: submitted, else: %{}

    Enum.any?(headers, fn {name, value} ->
      value not in [nil, ""] and redacted[name] != value and
        not Enum.any?(submitted, fn {submitted_name, submitted_value} ->
          submitted_value == value and
            Headers.normalize_key(submitted_name) == Headers.normalize_key(name)
        end)
    end)
  end

  defp kept_secret?(value, _redacted, submitted), do: value != submitted

  @spec restore_headers(map(), map() | nil) :: map()
  defp restore_headers(params, %{} = stored) do
    case submitted(params, :headers) do
      %{} = headers ->
        stored = Headers.normalize_keys(stored)
        renamed = submitted(params, :renamed_headers) || %{}

        restored =
          Map.new(headers, fn
            {name, @redacted_value} -> {name, stored_header(stored, name, renamed[name])}
            header -> header
          end)

        params
        |> Map.drop([:headers, "headers"])
        |> Map.put(if(is_map_key(params, :headers), do: :headers, else: "headers"), restored)

      _headers ->
        params
    end
  end

  defp restore_headers(params, _stored), do: params

  @spec stored_header(map(), term(), term()) :: term()
  defp stored_header(stored, name, nil),
    do: Map.get(stored, Headers.normalize_key(name), @redacted_value)

  defp stored_header(stored, name, stored_name) do
    if Headers.sensitive?(stored_name) and not Headers.sensitive?(name),
      do: @redacted_value,
      else: stored_header(stored, stored_name, nil)
  end

  @spec submitted(map(), atom()) :: term()
  defp submitted(params, field), do: Map.get(params, field) || Map.get(params, to_string(field))

  @spec atomize_keys(map()) :: map()
  defp atomize_keys(config),
    do: Map.new(config, fn {key, value} -> {existing_atom(key), value} end)

  @spec existing_atom(atom() | String.t()) :: atom()
  defp existing_atom(field) when is_atom(field), do: field

  defp existing_atom(field) do
    String.to_existing_atom(field)
  rescue
    ArgumentError -> nil
  end
end
