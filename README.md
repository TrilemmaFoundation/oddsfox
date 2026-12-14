# OddsFox

OddsFox analyzes prediction markets and publishes who lost money trading them. This repository holds the data pipelines. The reports are published at [oddsfox.io](https://oddsfox.io) from [oddsfox-website](https://github.com/TrilemmaFoundation/oddsfox-website).

## Projects

- [kalshi-sports](kalshi-sports/): a local warehouse of Kalshi World Cup market history (dlt → DuckDB → dbt). It values every public trade at settlement and exports a dated **loss edition**, the JSON file the website renders. The file format is the [loss edition schema](kalshi-sports/docs/loss-edition-v1.md).
- [polymarket-sports](polymarket-sports/): a local warehouse of Polymarket World Cup taker trades (dbt → DuckDB). It values every taker trade at settlement, applies Polymarket's measured taker fees, and exports a dated **loss edition** with `venue` `polymarket`. The export is written to the git-ignored `polymarket-sports/data/editions/`. The Polymarket section of the [loss edition schema](kalshi-sports/docs/loss-edition-v1.md#polymarket) describes the file.

## Contributing

Bug reports, questions about a published figure, and pull requests are welcome. Start with [CONTRIBUTING.md](CONTRIBUTING.md). You can run the full test suite in about two minutes without downloading any market data.

Please follow the [Code of Conduct](CODE_OF_CONDUCT.md), and report security problems privately as described in [SECURITY.md](SECURITY.md).

## License

MIT. Copyright (c) 2026 Trilemma Foundation. See [LICENSE](LICENSE).
