# Contributing

Thank you for helping improve OddsFox. This repository holds the data pipelines behind the reports at [oddsfox.io](https://oddsfox.io). The site itself lives in [oddsfox-website](https://github.com/TrilemmaFoundation/oddsfox-website).

## Ways to help

- **Question a number.** If a published figure looks wrong, open an issue with the figure, where you saw it, and what you expected. This is the most useful report we get.
- **Report a bug** in the pipeline, the models or the export.
- **Propose an analysis**: a new segment, statistic or competition. Open an issue first so the approach can be agreed before you build it.
- **Send a pull request** for any of the above, or for the docs.

## Set up

You need Python 3.13 and [uv](https://docs.astral.sh/uv/). The versions the lockfile was built with are in [kalshi-sports/README.md](kalshi-sports/README.md).

```sh
cd kalshi-sports
uv sync --locked
uv run --locked python -m unittest discover -s tests
```

The tests take about two minutes. They build a small synthetic warehouse in a temporary folder and run every dbt model and check against it, so you do **not** need any Kalshi data, an account or an API key.

## Working with real data

Most changes do not need this. The full warehouse is over 30 GB and a full backfill is a long job.

- `uv run --locked kalshi-soccer pilot` loads three small samples and builds them into `pilot_gold`. Use it to try a change on real trades.
- The pipeline only writes inside a mounted data volume, to keep a long backfill off a laptop's system disk. On your machine, set `KALSHI_VOLUME_ROOT` to the mount point that holds your data folder (`/` works on most Linux systems) and, if you want the data somewhere other than `kalshi-sports/data`, set `KALSHI_DATA_DIR` to an absolute path inside it.
- Kalshi's public endpoints need no credentials. Keep the default request rate, or lower it with `--rate 3` before the command.

## What a change needs

- **Tests.** `tests/test_loss.py` holds an independent Python model of the loss edition and checks the dbt output against it. A change to a Gold model or the export needs the same change in that model, written from the documented definition and not copied from the SQL.
- **The contract.** [docs/loss-edition-v1.md](kalshi-sports/docs/loss-edition-v1.md) defines the edition file. If you add, rename or redefine a field, update that document, and open a matching pull request in oddsfox-website, whose loader validates every field.
- **Aggregates only.** An edition never holds trade IDs, single-trade prices or per-contract rows, and every segment row covers at least 10 trades. The export refuses to write otherwise. Keep it that way.
- **Honest claims.** Kalshi's public data has no account IDs. Do not add wording or fields that say who traded; say what the data shows and state the limit.

## Pull requests

1. Fork the repository and branch from `main`.
2. Keep the change focused: one topic per pull request.
3. Run the tests. CI runs the same command on every pull request.
4. Describe what changed and why, and how you checked it. If a figure in a published edition would change, say which and by how much.

A maintainer reviews every pull request. Rebuilding the full warehouse and publishing an edition are done by maintainers.

## Conduct and security

Please follow the [Code of Conduct](CODE_OF_CONDUCT.md). Report security problems privately as described in [SECURITY.md](SECURITY.md), not in a public issue.

## License

By contributing you agree that your contribution is licensed under the [MIT License](LICENSE).
