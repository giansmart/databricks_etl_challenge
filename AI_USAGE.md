# AI Usage

## Tools used

Claude Code (Claude Sonnet 5). Used through the whole build: schemas, Bronze/Silver/Gold
logic, notebooks, tests, CI/CD, and the Databricks Asset Bundle definition.

## How I worked with it

I don't let it work on its own until the implementation is done. I went through each file
or module as it was added, one step at a time, and adjusted along the way, keeping the
focus on the business requirements and the architecture decisions we'd already agreed on.

## What was AI-assisted

Most of the solution: the `StructType` schemas, the Bronze ingestion functions, the
Silver validation/dedup/rejection logic, the Gold SparkSQL queries, the
validation/reconciliation queries, the notebooks, the tests, `databricks.yml`, and
`azure-pipelines.yml`.

## What I manually validated

- Ran every notebook myself and checked the printed counts against what I expected from
  the data (e.g. `silver.hired_employees: 20 valid / 11 rejected`, checked the Gold
  quarter table adds up to 20, checked the average-hiring math by hand).
- Ran the tests and the lint step myself instead of trusting that they passed.
- Pushed back on the first proposal for every architecture decision: domain-based `src/`
  structure, `.ipynb` instead of Databricks source format, one notebook per domain
  instead of one shared notebook, serverless instead of a fixed-size cluster.
- Looked at the bad rows in `data/` myself (empty name, invalid date, invalid FK ids, the
  duplicate `id=1008` across two files) before trusting that the Silver rules actually
  caught them.

## AI suggestions I rejected or corrected

- Building the whole project structure (folders, empty files) before writing any real
  logic. Asked to do it one piece at a time instead.
- Notebooks written in Databricks ".py source format" instead of `.ipynb`. Not obviously
  a notebook to someone reviewing the repo who doesn't know that convention. Changed to
  `.ipynb`.
- One notebook loading all three entities together. Didn't match how these pipelines are
  usually split by domain in a real team. Rebuilt as one pipeline per domain.
- Comments that were too long, including in the YAML files. Cut down to one line or
  removed.
- A hardcoded placeholder for the workspace host in `databricks.yml`. Pointed out that
  even a placeholder invites someone to fill in a real value and commit it by mistake.
  Removed it; the host is passed in through `DATABRICKS_HOST` or a CLI profile instead.
- A CI deploy step that didn't show where the Databricks credentials would come from.
  Fixed by adding the (secret, not committed) pipeline variables it would need.

## Risks I see using AI for data engineering work

- **Wrong fixes for infrastructure problems that still sound right.** AI can suggest a
  fix for a cluster or environment issue that sounds correct but doesn't actually work.
  These need to be tested for real, not just accepted.
- **Defaults that don't match what the team actually wants.** AI tends to default to
  whatever is most common in its training data (a specific notebook format, heavy
  comments, example config values), which isn't always what a team or reviewer expects.
  Needs to be corrected on purpose.
- **Leaning toward the easiest solution instead of the right one.** Left alone, the AI
  tried to put everything into one big notebook to work around a problem, instead of
  keeping pipelines split by domain. It's on the data engineer, not the AI, to keep
  components (tasks, DAGs, notebooks) at the right granularity and readable.
- **Missing operational details.** Things like how CI/CD would get real credentials
  aren't obvious from the code and won't show up unless someone asks about them directly.
