# Legend runs the data-finder specs

The specs of `datafinder_specs` run in Legend, on PostgreSQL in a container (`pgvector/pgvector:pg16`, as Legend's own relational tests run on a container),
to check that Legend gives the rows that the specs expect. It is the other way round from `datafinder_legend_tests`, which runs Legend's tests on the finder.

```
uv run --extra markdown datafinder_legend_java/tools/generate_legend_tests.py [suite ...]   # writes src/test/{java/generated,resources/<suite>}
cd datafinder_legend_java && mvn -o test                                                  # needs Docker; Legend 4.117.1-SNAPSHOT in ~/.m2
```

- `tools/generate_legend_tests.py` reads each suite's model and mapping markdown for a Pure model, database, mapping and runtime, and translates the JSON of each
  spec (the recorded calls of the finder API) into a Pure query. A spec it cannot translate yet is written as an `@Ignore` test with the reason, and the
  report counts the reasons: they are what is left to translate. The expected rows are the spec's own CSV.
- `src/test/java/datafinder/LegendHarness.java` is the only code written by hand: it starts the container, makes and loads the suite's tables from the
  PostgreSQL schema of `datafinder_specs_sql`, compiles the Pure, plans it for Java, runs it and compares the CSV Legend writes with the spec's.
- Everything else under `src/test` is generated: do not edit it.

Translated so far: the `companies` suite (plain projections, filters, `constant(...)` as a Pure literal, string functions, sort, limit and offset). Not yet: date and
math functions, group by, windows, joins, milestoning, associations, and the specs that expect an error.

## How Legend is set up

Every query runs with the execution flag `CORRECT_SQL_SUBSTRING_INDEXING` on (`LegendHarness.executionContext`). Pure's `substring` is zero-based with the end
exclusive (`'the quick brown fox'->substring(4, 9)` is `'quick'`), and SQL's is one-based with a length. Legend converts one to the other only when the flag is
on, because converting always "would change the results of existing queries"; without it the start is passed to SQL as it is and every `substring`, `left`,
`right` and slice is a character short. Legend's own test runner turns the flag on for the tests that return a relation (`TestExecutionContextHelper` in
`legend-engine-testable`), and so do we. It is a setting of the run, not a change of the query: the Pure that is written is the same with or without it.

No other flag is set. A result that depends on one (the legacy null-unsafe `==` is another) is a difference that the report shows as Legend gives it.

## What the translation does that the spec does not say

The Pure that is written is what the spec says, with these exceptions, each made so that Legend is asked the question the finder answers:

- **A date or a datetime written as text is written as a date.** The finder accepts `start_date() > "2020-02-29"` and `logged_in_at() == "2024-02-29 10:00:00"` for convenience, and
  reads the text as the type of the column it is compared with (a date written for a datetime column is the start of that day). Pure has no `greaterThan(StrictDate, String)`, and
  PostgreSQL has no `date = text`, so the text becomes the date literal of Pure (`%2020-02-29`, `%2024-02-29T10:00:00`). It is done for a comparison, `eq`, `ne`, `is_in` and
  `is_not_in` of a date or datetime column, of a date calculated from one (`add_days`, `first_day_of_month`) and of its `min` and `max`. Text that is not a day or a time that exists,
  a fraction of more than six digits, and a time given to a date column are left as they are: the finder refuses those, and the specs that expect the refusal are translated as written.

## Where the differences come from

`tools/categorize_differences.py [duckdb|postgres]` puts each difference of the last run into one cause (`DIFFERENCES.<backend>.causes.md`), and stops if a difference has none. Each cause is of a
kind: `translation` (the Pure that we write could say it another way), `legend` (Legend has no function, grammar or SQL for it), `semantics` (Legend runs it and means something else, so the rows
differ), `harness` (the PostgreSQL schema of this project), `finder` (the finder refuses the query before it is run, as the spec expects) or `unexplained`.

## Backends

The queries run on DuckDB (in the process, the default: the whole suite takes about a minute) or on PostgreSQL (a container, as Legend's own tests run):

```
./mvnw test                      # DuckDB          -> uv run tools/differences_report.py            writes DIFFERENCES.duckdb.md
./mvnw test -Dlegend.db=postgres # PostgreSQL      -> uv run tools/differences_report.py postgres   writes DIFFERENCES.postgres.md
```

DuckDB's native library needs a JVM of the machine's own architecture (an arm64 JDK 17 on Apple silicon; the x86_64 one under Rosetta crashes).
The SQL that Legend writes is recorded for each backend under `legend_sql/<backend>/` (`DATAFINDER_UPDATE_SQL=1` writes it).
