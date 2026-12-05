import Config

config :torrent_client, log_file: nil

# Fast announce-retry backoffs for the suite; production uses the
# slower session defaults so transient tracker outages get real time.
config :torrent_client, :session, announce_retry_backoffs: [100, 100]
