defmodule TorrentClient.FastSetTest do
  use ExUnit.Case, async: true

  alias TorrentClient.FastSet

  test "matches the BEP-6 reference vectors" do
    info_hash = :binary.copy(<<0xAA>>, 20)

    assert FastSet.generate({80, 4, 4, 200}, info_hash, 1313, 7) ==
             [1059, 431, 808, 1217, 287, 376, 1188]

    assert FastSet.generate({80, 4, 4, 200}, info_hash, 1313, 9) ==
             [1059, 431, 808, 1217, 287, 376, 1188, 353, 508]
  end

  test "indices stay in range and unique" do
    set = FastSet.generate({127, 0, 0, 1}, :crypto.strong_rand_bytes(20), 100)

    assert length(set) == 10
    assert Enum.uniq(set) == set
    assert Enum.all?(set, &(&1 in 0..99))
  end

  test "a tiny torrent caps the set at its piece count" do
    assert FastSet.generate({127, 0, 0, 1}, :crypto.strong_rand_bytes(20), 3) |> length() == 3
  end
end
