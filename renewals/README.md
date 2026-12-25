# How much is left after renewals?

I start with $250 and a $12 subscription. An email tells me the next bill will be $19. When the bank reports that payment twice, how much can I still spend?

My answer is **$231**. The email changes the amount to set aside. The first debit pays the bill and frees the reserve. The duplicate changes nothing. This is a synthetic example of reconciling one obligation across three different sources.

| Incoming record | Bank balance | Set aside | Available | Write |
| --- | ---: | ---: | ---: | --- |
| Plan for December 28 | $250 | $12 | $238 | Append |
| Price change on December 22 | $250 | $19 | $231 | Append |
| Debit on December 28 | $231 | $0 | $231 | Append |
| Same bank ID and $19 again | $231 | $0 | $231 | Skip |
| Same bank ID, this time $190 | $231 | $0 | $231 | Reject for review |

The last line is an intentional conflict. The number shown is the last accepted state. With a real dispute, I would verify the statement before relying on that balance.

## Run it

From this directory on Python 3.12, create a virtual environment and run the example. All storage and computation stay on the machine. After installing the packages, the example runs offline.

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
python renewals.py --drill
python -m unittest -v
```

Compare the output with [result.json](result.json). The first three events produce three Apache Iceberg snapshots. The fourth and fifth leave the snapshot ID unchanged. For the recovery drill I roll back to the second snapshot, rebuild the in-memory indexes from Parquet and replay the debit. Available money stays at $231 through the entire drill, even though the reserve goes from $0 back to $19 and then to $0. Checking only the final balance would miss a bug in that transition.

## Try a different bill

Copy [example.json](example.json) to `my.local.json`. Set `opening_cents` to a balance *before* the supplied debits. For a simple test, change it to 30000 and run the example. The final available amount should be $281. Run twice against the same folder to see which records survive a restart.

```sh
cp example.json my.local.json
# Edit my.local.json before running the next two commands.
python renewals.py --input my.local.json --store .local/december
python renewals.py --input my.local.json --store .local/december
```

Each ID must be unique across sources. Give each bill a plan and use an exact merchant name and renewal date to link its records. Use integer US cents and YYYY-MM-DD dates. The notice reader expects one line in this form, including the period.

> Your Streambox subscription renews on 2026-12-28 for $19.00.

Use a fresh store when changing the opening amount or replacing the sample. The command without `--store` creates a temporary warehouse. The rollback drill only works in temporary mode. Use fictional or redacted text. Stored notices include their full text in plain form, and old snapshots can retain it.

## Where the number comes from

- **Identity.** A merchant and a renewal date identify one bill. A source ID identifies one incoming record. These answer different questions. Two distinct bank IDs for one bill trigger review even if both amounts match.
- **Evidence.** [renewals.py](renewals.py) extracts the merchant, date and price. It stores the message, parser version and zero-based, end-exclusive character offsets alongside the event. In the example, `body[61:67]` is exactly `$19.00`. A late older notice cannot override a newer one.
- **Definition.** [metric.sql](metric.sql) sets the price to the latest dated notice, falling back to the plan. Available cents equal opening cents minus accepted debits minus unpaid obligations. DuckDB evaluates only the affected bill on each new record. Python independently checks that bill before publication. I apply the difference to the running totals after the append succeeds.
- **Recovery.** PyIceberg publishes new events as Parquet files with a local SQLite catalog. I reconstruct the indexes on startup. At startup and again at the end, I compare DuckDB’s full snapshot totals against an independent Python calculation. The final check also verifies the incremental result. Rejections appear in the JSON output. The program never charges a card or contacts a bank.

The [tests](test_renewals.py) cover stale and ambiguous notices, multiple bills, restart, physical Parquet rows, ID conflicts, failed writes, deliberately broken SQL and recovery. To see a failure, change the reserve calculation in a local copy of the SQL and rerun the tests.

## Why use Iceberg for a tiny ledger?

SQLite alone would be simpler for a household. I chose Iceberg to make one specific failure observable. I can return to an earlier published snapshot, inspect what the system knew and replay an event without editing history by hand.

There is a cost. This teaching example creates a small file per accepted event. Opening and verifying the ledger read the full snapshot. A larger service would batch writes, compact files, persist a durable review queue and coordinate concurrent writers. This implementation assumes a single writer, a trusted notice template, exact dates and one full debit per cycle. It has no currency conversion, refunds, account synchronization or source authentication. The example measures correctness on a small fixture, with no claims about cloud cost, throughput or personal savings.
