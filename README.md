# kafka-dedup-dotnet
Deduplicate a kafka topic into another topic

## Configuration
Is done via environment variables. Following options are available:

### Source Kafka Cluster (Consumer)
* KAFKA__BROKERS (or SOURCE_KAFKA__BROKERS)
* KAFKA__TLS__CA_LOCATION (or SOURCE_KAFKA__TLS__CA_LOCATION)
* KAFKA__TLS__CERTIFICATE_LOCATION (or SOURCE_KAFKA__TLS__CERTIFICATE_LOCATION)
* KAFKA__TLS__KEY_LOCATION (or SOURCE_KAFKA__TLS__KEY_LOCATION)
* KAFKA__USERNAME (or SOURCE_KAFKA__USERNAME)
* KAFKA__PASSWORD (or SOURCE_KAFKA__PASSWORD)
* KAFKA__TLS__RELOAD_ON_CHANGE (optional, default: false) - see [TLS certificate renewal](#tls-certificate-renewal)
* SOURCE_KAFKA__AUTO_OFFSET_RESET (default: earliest, options: earliest/latest)
* SOURCE_TOPIC

### Target Kafka Cluster (Producer)
* TARGET_KAFKA__BROKERS (optional, defaults to source cluster)
* TARGET_KAFKA__TLS__CA_LOCATION (optional, defaults to source cluster)
* TARGET_KAFKA__TLS__CERTIFICATE_LOCATION (optional, defaults to source cluster)
* TARGET_KAFKA__TLS__KEY_LOCATION (optional, defaults to source cluster)
* TARGET_KAFKA__USERNAME (optional, defaults to source cluster)
* TARGET_KAFKA__PASSWORD (optional, defaults to source cluster)
* TARGET_TOPIC

### Redis & Processing
* REDIS_HOST  
* REDIS_PASSWORD  
* BATCH_SIZE (default 50)
* GROUP_ID (default: deduper)
* SOURCE_LOOKBACK_HOURS (optional) - when set, assigned consumer partitions start at the offset closest to `now - lookback` instead of the committed/stored offset.
* SOURCE_END_TIMESTAMP_UTC (optional) - when set, consumption stops before the first source record at or after the provided UTC timestamp.

### TLS certificate renewal
librdkafka reads the TLS files only when a client is created. With `KAFKA__TLS__RELOAD_ON_CHANGE=true` the deduper checks the configured certificate, key and CA files (source and target) every 30 seconds by SHA-256 of their content, so the kubelet's atomic symlink swap of a mounted Secret is detected. On a change it waits for the safe point between batches, lets all in-flight batches finish and commit, flushes the producer, closes the consumer (leaving the group cleanly) and rebuilds both clients from the same configuration without restarting. A certificate that does not match its key, or a file that does not parse, is ignored and re-checked on the next poll. Rebuilt consumers resume from the committed offsets (`SOURCE_LOOKBACK_HOURS` is not re-applied). Each reload logs one line and increments `kafka_dedup_tls_reloads_total`. If the consumer fails to close, the error is logged and the clients are rebuilt anyway.

While reloading is enabled two gauges show a stuck reload:
* `kafka_dedup_tls_cert_not_after_seconds` - unix time of the notAfter of the certificate the current clients were built from (the earliest one when source and target use different certificates). Set at startup and after every rebuild.
* `kafka_dedup_tls_reload_pending_seconds` - how long a changed certificate has been waiting to be applied, including time blocked by a set that does not validate yet; 0 when nothing is waiting.

Requirements and caveats:
* Mount the certificate Secret as a directory volume, **not with `subPath`**. The kubelet never updates `subPath` mounts, so the deduper would never see a renewed certificate.
* Combining `KAFKA__TLS__RELOAD_ON_CHANGE` with `SOURCE_LOOKBACK_HOURS` in a consumer group with several replicas makes the *other* replicas re-apply the lookback on the rebalance each reload causes (the reloading replica itself resumes from committed offsets). Use lookback only for single-replica replay jobs when reloading is on.

### Backlog Recovery
The deduper will process and forward messages up to 24 hours old. Entire batches older than 24 hours are dropped and their offsets are committed.

### Forwarding
Messages may provide a UTF-8 `deduplication-key` header to identify duplicates independently of the Kafka key. Without it, the Kafka key remains the duplicate identity. Forwarding preserves the original key and headers, allowing sales of the same item to share a partition while distinct auction UUIDs remain distinct events. Deploy this deduper version before enabling producers that use this header.

* FORWARD_ONLY (optional, default: false) - when set to true the application will skip deduplication and forward every consumed message to the target topic. Useful for migration or simple forwarding use-cases.

**Note:** If `TARGET_KAFKA__*` variables are not set, the application will use the same cluster as the source (backwards compatible). The original `KAFKA__*` variables are still supported for backwards compatibility.

The project and Docker image target .NET 10.

### Sky Bazaar Replay Prep
To prepare a local replay of the last 24 hours from `sky-bazaar-raw` into `sky-bazaar`, run `./scripts/prepare-sky-bazaar-replay.sh`. It extracts the required Kafka credentials and TLS files from the live `kafka/dedup-sky-bazaar` deployment into `.replay/sky-bazaar/` and generates a replay env file with a unique consumer group and `SOURCE_LOOKBACK_HOURS=24`.

Then start the replay with `./scripts/run-sky-bazaar-replay.sh`. The script builds the current image, starts a temporary local Redis container, mounts the extracted TLS files, and runs the deduper against the prepared env file.

For other replay directories under `.replay/<name>/`, use `./scripts/run-topic-replay.sh <name>`. Set `SKIP_BUILD=true` to reuse an already built image across multiple sequential topic replays.

### Load test
When started with the argument `--test` `MESSAGE_COUNT` messages (default 100k) will be sent to the `SOURCE_TOPIC` topic. (upper case words are environment variables)
