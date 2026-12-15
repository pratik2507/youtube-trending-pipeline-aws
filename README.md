# YouTube trending pipeline on AWS

A daily pipeline that collects YouTube's trending list for four countries, cleans it and shapes it for analysis. Bronze, Silver and Gold layers on S3, with Lambda, Glue (PySpark) and Step Functions.

```mermaid
flowchart LR
    T([Daily, 7 am IST]) --> M
    subgraph SF [Step Functions]
        M[Lambda ingest<br/>one per region] --> G1[Glue job 1<br/>clean + quality gate]
        G1 --> G2[Glue job 2<br/>aggregate + gate]
        G2 --> C[Glue crawler]
    end
    M -. raw JSON .-> B[(Bronze)]
    K[Kaggle history<br/>CSV] --> B
    B --> G1
    G1 --> S[(Silver)]
    G1 --> Q[(Quarantine)]
    S --> G2 --> D[(Gold)]
    C --> A[Athena]
    SF -- any failure --> N[SNS email]
```

**Status:** the transforms have been run on the full history for four countries, and the Lambda is tested against a mocked AWS. The stack passes `cfn-lint`. It has not been deployed to a live AWS account yet.

## What the run produced

1,58,098 raw rows from India, the US, the UK and Canada (14 Nov 2017 to 14 Jun 2018). Every one is accounted for:

| Silver | Duplicates | Quarantined | Total |
|---|---|---|---|
| 1,52,666 | 4,784 | 648 | 1,58,098 |

518 of the quarantined rows are Indian videos whose id had become `#NAME?`. Excel does that when an id starts with a dash or an equals sign. Dropped silently, they would simply be missing from the results.

![Days trending](reports/figures/days_trending.png)

![Categories](reports/figures/categories.png)

The full Gold tables are in [`reports/gold`](reports/gold).

## Design choices

- **Bronze is never edited.** A bug in the cleaning logic is fixed by re-running from raw, without fetching anything again.
- **Bad rows are quarantined with a reason,** not dropped. If more than 5% of rows fail, the run stops.
- **Gates between layers** ([`quality.py`](src/pipeline/quality.py)). Bronze must equal silver + quarantine + duplicates, and Gold must add up to Silver. A failed gate stops the run before the next layer is written.
- **Safe to retry.** Each region and day has one fixed S3 key, so a second run overwrites the file and cannot duplicate it.
- **Retries only where they help.** Rate limits and server errors are retried with backoff. A wrong API key fails at once.
- **The same code runs in both places.** Glue and the local script import the same functions from [`src/pipeline`](src/pipeline).

## Run it on a laptop

Needs Python 3.10+ and Java 17.

```bash
pip install -r requirements-dev.txt
pytest                                                  # 14 tests, no AWS account needed

kaggle datasets download -d datasnaek/youtube-new -p data/kaggle --unzip
python scripts/run_local.py --raw data/kaggle --out lake --export reports/gold
python scripts/figures.py
```

## Deploy to AWS

Needs the AWS CLI, the SAM CLI and a [YouTube Data API key](https://developers.google.com/youtube/v3/getting-started).

```bash
aws ssm put-parameter --name /youtube-pipeline/api-key --type SecureString --value "<your key>"
scripts/deploy.sh you@example.com
```

Glue bills for every run (two jobs, two workers each). To stop the daily schedule, run `sam delete --stack-name youtube-trending-pipeline`. The data bucket is kept.

## Limits

- Glue re-reads all of Bronze on every run. That is fine at this size. With years of history it should process only new dates.
- YouTube removed public dislike counts in December 2021, so dislikes are left out of both sources.

## Data

[Trending YouTube Video Statistics](https://www.kaggle.com/datasets/datasnaek/youtube-new) by Mitchell J on Kaggle (CC0), and the YouTube Data API for new days. Code is MIT licensed.
