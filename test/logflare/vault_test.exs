defmodule Logflare.VaultTest do
  use Logflare.DataCase

  alias Logflare.Ecto.EncryptedMap
  alias Logflare.Repo
  alias Logflare.Vault

  @new_key "S757rfGBA90+qpmcJ/WaDt4cBEyZVYVnYKyG4tTH5PQ="

  # Written by Cloak.Vault (AES.GCM.V1 tag) with the default test key
  @legacy_ciphertext Base.decode64!(
                       "ATdBRVMuR0NNLlYxLnZBRFRMeSt6WTlYOWZhUlhIckxPeDZSbm0zaURIa29hRTFVQ1hBUTZ3Wm89wlFPcDJ22NMO/+pmu6e+NvPPwDKp3iLxrdGiYzg6686EYoqsNWelwE6q1JsiDZL2yIFQR5fJBRtcpyIP/AZrFs4Yo95YAok8fFewe7pBdf7xJNAhaZymM+4="
                     )
  @legacy_map %{"token" => "secret-token", "url" => "https://example.com/hook"}

  describe "keys/0" do
    test "only configures the authenticated AES-256-GCM cipher" do
      assert [_ | _] = keys = Vault.keys()
      assert Enum.all?(keys, &(&1.cipher == :aes_256_gcm and byte_size(&1.key) == 32))
    end

    test "uses the default key first and keeps the retired and fallback keys for decryption" do
      old_key = default_key()
      put_keys(default: @new_key, retired: old_key)

      assert [%{key: new}, %{key: old}] = Vault.keys()
      assert new == Base.decode64!(@new_key)
      assert old == Base.decode64!(old_key)
    end
  end

  describe "encrypt/1 and decrypt/1" do
    test "round trips a value" do
      assert {:ok, "some value"} = "some value" |> Vault.encrypt() |> Vault.decrypt()
    end

    test "does not produce the same ciphertext twice" do
      refute Vault.encrypt("some value") == Vault.encrypt("some value")
    end

    test "rejects tampered ciphertext" do
      ciphertext = Vault.encrypt("some value")
      size = byte_size(ciphertext) - 1
      <<head::binary-size(size), last>> = ciphertext

      assert :error = Vault.decrypt(<<head::binary, Bitwise.bxor(last, 1)>>)
    end

    test "rejects ciphertext for a key that is not configured" do
      ciphertext = Vault.encrypt("some value")
      put_keys(default: @new_key, fallback: @new_key)

      assert :error = Vault.decrypt(ciphertext)
    end
  end

  describe "values written by Cloak" do
    test "can still be decrypted" do
      assert {:ok, json} = Vault.decrypt(@legacy_ciphertext)
      assert Jason.decode!(json) == @legacy_map
    end

    test "are loaded by the Ecto type, which writes the new format" do
      assert {:ok, @legacy_map} = EncryptedMap.load(@legacy_ciphertext)

      assert {:ok, dumped} = EncryptedMap.dump(@legacy_map)
      assert <<1, size, "v2.", _::binary>> = dumped
      assert size > 0
      assert {:ok, @legacy_map} = EncryptedMap.load(dumped)
    end

    test "cannot be decrypted without the key that wrote them" do
      put_keys(default: @new_key, fallback: @new_key)

      assert :error = Vault.decrypt(@legacy_ciphertext)
    end
  end

  describe "migrate/0" do
    test "re-encrypts values written by Cloak with the current format" do
      backend = insert(:backend, config_encrypted: %{"some" => "value"})
      set_ciphertext(backend, @legacy_ciphertext)

      assert Vault.migrate() == 1
      assert {:ok, @legacy_map} = backend |> get_ciphertext() |> EncryptedMap.load()
      assert <<1, _size, "v2.", _::binary>> = get_ciphertext(backend)
    end

    test "is idempotent" do
      insert(:backend, config_encrypted: %{"some" => "value"})

      assert Vault.migrate() == 0
    end

    test "rotates data to a new default key while the old key is retired" do
      backend = insert(:backend, config_encrypted: %{"some" => "value"})
      before = get_ciphertext(backend)
      old_key = default_key()

      put_keys(default: @new_key, retired: old_key)

      assert Vault.migrate() == 1
      assert get_ciphertext(backend) != before
      assert {:ok, %{"some" => "value"}} = backend |> get_ciphertext() |> EncryptedMap.load()

      put_keys(default: @new_key)
      assert {:ok, %{"some" => "value"}} = backend |> get_ciphertext() |> EncryptedMap.load()
    end
  end

  defp default_key, do: Application.fetch_env!(:logflare, :encryption_key_default)

  defp put_keys(opts) do
    original =
      Map.new([:default, :retired, :fallback], fn name ->
        {name, Application.get_env(:logflare, :"encryption_key_#{name}")}
      end)

    for name <- [:default, :retired, :fallback] do
      Application.put_env(:logflare, :"encryption_key_#{name}", Keyword.get(opts, name))
    end

    on_exit(fn ->
      for {name, value} <- original do
        Application.put_env(:logflare, :"encryption_key_#{name}", value)
      end
    end)
  end

  defp get_ciphertext(backend) do
    Repo.one!(from b in "backends", where: b.id == ^backend.id, select: b.config_encrypted)
  end

  defp set_ciphertext(backend, ciphertext) do
    from(b in "backends", where: b.id == ^backend.id)
    |> Repo.update_all(set: [config_encrypted: ciphertext])
  end
end
