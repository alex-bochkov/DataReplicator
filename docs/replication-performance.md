# Capture and replay performance

The distributor batches up to 64 inline inserts or 4 MiB of encoded data per flush. A single larger envelope is handled alone. Every flush remains inside the original stream transaction, including the watermark, byte accounting and captured position. A late error rolls back the window.

A subscriber fetches up to 64 envelopes within the same byte budget, bounded by the remaining transaction allowance and captured high watermark. It checks the chain, checksum and shape immediately before applying each commit. For 129 small commits the subscriber needs three distributor page queries. A subscriber discards the page on interruption, pause, validation boundary or error.

Each source transaction still gets one synchronous destination transaction. The worker locks the expected checkpoint using the prior LSN, source timestamp, binding and operational state. It batches the table locks and shape checks on that transaction, verifies affected rows and writes the checkpoint before commit. The separate acknowledgement can be repaired from the destination after reconnect.

Pooled target connections reuse up to 32 frequently executed PostgreSQL plans per session. To disable automatic preparation on a target, specify `Max Auto Prepare=0` in its advanced connection settings. An explicit value takes precedence. Control and distributor connections keep their own connection settings.

The first two failures use the ordinary polling interval. When the target is backlogged, delivery keeps probing at twice the polling interval through the eighth retry, except on integrity or distributor failures. Persistent failures back off to a ceiling of 30 seconds, or the configured poll interval when that is longer. Connection and command timeouts add to recovery time. Adjust polling and window sizes under Settings after measuring actual source latency, queue growth, target write time and hardware limits. A large catch-up workload is more representative of drain capacity than a handful of commits immediately following a connection outage.
