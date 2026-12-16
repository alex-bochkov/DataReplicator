# Plan distributor capacity and respond to pressure

Each stream has one payload budget across all subscribers. The **Settings** page sets this per-stream limit for the site. It also shows the maximum sustained payload rate implied by the configured minimum age. At 1 MiB/s, a 10 GiB stream reaches its limit in about 2 hours 51 minutes. Keeping 24 hours of payload at that rate requires at least 84.375 GiB (86,400 MiB), even when every subscriber is current.

On the pipeline page, check **Stream capacity**. All subscribers see the publisher's latest forecast. The dashboard also shows the estimated time to capacity on growing streams. Direct pipelines have no distributor budget.

- **Payload intake** sums observed increases in committed payload bytes per second. Cleanup commits separately. **Net growth** measures the signed change in retained bytes per second after cleanup.
- **Time to capacity** divides remaining payload space by positive net growth. A blocked transaction reports zero. Flat or falling usage gives no projected exhaustion time.
- **Minimum retention** estimates intake times the configured minimum age. A warning means that current intake alone would exceed the budget, regardless of subscriber performance.
- **24-hour target outage** shows current retained payload plus 24 hours of intake with no further cleanup. For a different outage target, multiply recent bytes per second by the planned outage in seconds and add current retained bytes. Size for the larger of the retention and outage estimates, then add headroom for peaks and large transactions. Verify that each individual transaction fits.
- The publisher samples committed bytes as it polls, retains roughly five minutes of in-memory history and needs at least 30 seconds of observations. A new owner, clock reversal or sample gap over six minutes starts a new history. The estimate assumes recent rates persist. Short bursts, validation-assisted capture and activity between observations can distort rates. During throttling, source demand can exceed observed intake.

These figures cover encoded payload only. Budget for all streams on the host, PostgreSQL rows, indexes, temporary files, WAL, backups and disk headroom separately. Use measured peak rates when sizing for a real outage. An estimate does not reserve storage or change limits.

## What happens at the limit

At 95% usage the reader adds 100 ms between advancing catch-up windows and returns to normal at 90% or lower. This delay runs outside the database transaction. Alert thresholds can be tuned independently.

If a window cannot fit, the transaction rolls back. The next locked attempt reads only the complete prefix that fit, starting at the durable checkpoint. If the first record cannot fit or the budget is exhausted, capture waits. The reader rechecks space at the configured poll interval with a minimum of five seconds and continues probing SQL Server identity, CDC retention and head without rereading the blocked payload. Delivery and eligible cleanup continue. Validation that cannot reach its marker must be retried after space is available. Increasing capacity or allowing safe cleanup resumes capture automatically. The application never divides a commit across independent publications or evicts protected history.

## Respond to a capacity incident

1. Check SQL Server CDC retention and the distributor lag immediately. If source cleanup overtakes the checkpoint, follow the [recovery guide](recovery.md).
2. Review the minimum age date and the subscribers holding the oldest record. The reader refreshes these details about every 15 seconds when polling frequently. The list displays up to ten subscribers, starting with missing or oldest acknowledgements. A null acknowledgement blocks cleanup, including when initialization was interrupted. Repair those targets or resume delivery after maintenance. Acknowledgements alone never override minimum age.
3. Check disk space and the stream limit. Increase capacity if a single record exceeds it or recent intake cannot fit for the required retention interval. Reducing minimum retention changes the available recovery history for every stream. Review that impact before making a change.
4. Verify the capture checkpoint advances again and target lag returns to normal. Do not edit checkpoints, delete records or force acknowledgements to release space.
