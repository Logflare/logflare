defmodule Logflare.Vault do
  @moduledoc """
  Encrypts and decrypts values using `Ecto.Encrypted`, with read support for the
  format previously written by Cloak.

  To re-encrypt stored data with the current default key, use:

  ```elixir
  iex> Logflare.Vault.migrate()
  ```
  """

  import Ecto.Query

  alias Logflare.Repo

  @legacy_aad "AES256GCM"
  @legacy_iv_size 16
  @legacy_tag_size 16

  @type key :: %{tag: binary(), cipher: :aes_256_gcm, key: binary()}

  @spec encrypt(binary()) :: binary()
  def encrypt(plaintext) when is_binary(plaintext), do: Ecto.Encrypted.encrypt(keys(), plaintext)

  @spec decrypt(binary()) :: {:ok, binary()} | :error
  def decrypt(ciphertext) when is_binary(ciphertext) do
    case Ecto.Encrypted.decrypt(keys(), ciphertext) do
      {:ok, plaintext} -> {:ok, plaintext}
      :error -> decrypt_legacy(ciphertext)
    end
  end

  @spec keys() :: [key(), ...]
  def keys do
    [default_key(), retired_key(), fallback_key()]
    |> Enum.reject(&is_nil/1)
    |> Enum.uniq_by(& &1)
    |> Enum.map(&%{tag: "v2." <> hash(&1), cipher: :aes_256_gcm, key: &1})
    |> Enum.uniq_by(& &1.tag)
  end

  @spec migrate() :: non_neg_integer()
  def migrate do
    current_tag = hd(keys()).tag

    from(b in "backends",
      where: not is_nil(b.config_encrypted),
      select: {b.id, b.config_encrypted}
    )
    |> Repo.all()
    |> Enum.reject(fn {_id, ciphertext} -> current?(ciphertext, current_tag) end)
    |> Enum.map(fn {id, ciphertext} ->
      {:ok, plaintext} = decrypt(ciphertext)

      from(b in "backends", where: b.id == ^id)
      |> Repo.update_all(set: [config_encrypted: encrypt(plaintext)])
    end)
    |> length()
  end

  defp current?(<<1, size, tag::binary-size(size), _rest::binary>>, tag), do: true
  defp current?(_ciphertext, _tag), do: false

  defp decrypt_legacy(
         <<1, size, tag::binary-size(size), iv::binary-size(@legacy_iv_size),
           auth_tag::binary-size(@legacy_tag_size), ciphertext::binary>>
       )
       when size < 128 do
    with %{key: key} <- Enum.find(legacy_keys(), &(&1.tag == tag)),
         plaintext when is_binary(plaintext) <-
           :crypto.crypto_one_time_aead(
             :aes_256_gcm,
             key,
             iv,
             ciphertext,
             @legacy_aad,
             auth_tag,
             false
           ) do
      {:ok, plaintext}
    else
      _ -> :error
    end
  end

  defp decrypt_legacy(_ciphertext), do: :error

  defp legacy_keys do
    [
      {"AES.GCM.V1.", default_key()},
      {"AES.GCM.V1", retired_key()},
      {"AES.GCM.V1.", fallback_key()}
    ]
    |> Enum.reject(fn {_prefix, key} -> is_nil(key) end)
    |> Enum.map(fn {prefix, key} -> %{tag: prefix <> hash(key), key: key} end)
  end

  defp default_key, do: decode_key(:encryption_key_default) || fallback_key()
  defp retired_key, do: decode_key(:encryption_key_retired)
  defp fallback_key, do: decode_key(:encryption_key_fallback)

  defp decode_key(name) do
    case Application.get_env(:logflare, name) do
      nil -> nil
      encoded -> Base.decode64!(encoded)
    end
  end

  defp hash(key), do: :sha256 |> :crypto.hash(key) |> Base.encode64()
end
