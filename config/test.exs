import Config

config :torrent_client, log_file: nil

# Fast announce-retry backoffs for the suite; production uses the
# slower session defaults so transient tracker outages get real time.
# DHT stays off for the app session: discovery tests start their own
# nodes against loopback scripted swarms instead of the live network.
config :torrent_client, :session,
  announce_retry_backoffs: [100, 100],
  dht: false
