# Commands

What each command of GhostDump does. The options are in the [README](../README.md#options), and the rules file and the secret in [rules](rules.md).

## Masking

```bash
ghostdump -c rules.toml -i production_db.sql -o dev_db.sql --secret-file ghostdump.secret
```

The output file is written next to its target, under a temporary name, and renamed over it only when the run succeeds: a run that stops leaves the target as it was (or absent), and removes the temporary file. A file that is replaced keeps its permissions. The input and the output may be the same file. Devices and pipes (such as `-o /dev/null`) are written directly.

## Starting and checking the rules

`init` reads the tables and columns of a dump (from its `CREATE TABLE` statements and the column lists of its rows) and writes a starting rules file. Columns whose names suggest personal data (`name`, `email`, `cpf`, `phone`, ...) get a rule that needs no secret; every other column is listed in a comment. A table the dump has no rows of, and SQLite's own tables, are commented out. It never replaces an existing file:

```bash
ghostdump init -i production_db.sql -o rules.toml
```

`check` runs the rules over a dump without writing anything, and lists the rules applied to each table, the tables copied as they are, and the rules that match nothing. It needs no secret, and fails like a run would: 78 when a rule matches nothing, 65 when the dump would be refused.

```bash
ghostdump check -c rules.toml -i production_db.sql
```

A rules file written by `init` passes `check` on its dump: checked on 30 real dumps of the three dialects.

## Estimating from a masked dump

`estimate` reads a masked dump with the rules it was masked with, and writes as CSV what the noise of the ε-LDP rules hides: the share of each category of a `randomized_response` column, corrected; the mean, variance, quantiles and distribution of a `dp_laplace` column, deconvolved. Standard errors come with the shares, the mean and the variance. It reads only the masked dump, so it costs no privacy. How well it recovers each statistic, by ε, is in [estimates shipped with the tool](experiments/utility.md#estimates-shipped-with-the-tool).

```bash
ghostdump estimate -c rules.toml -i dev_db_anon.sql > estimates.csv
```

## Counting the rows of each person

A row spends the sum of the ε of its columns, and a person with k rows spends k times that. A masking run keeps no state across rows, so it cannot count k; `persons` reads the dump once more and does, from the column that names the person in each table:

```bash
ghostdump persons -c rules.toml -i production_db.sql --key users.id --key orders.user_id
```

It prints the most rows per person in each table and the most ε one person spends over all of them. It keeps hashes of the keys, never the values, and its memory grows with the number of persons; see [Counting the rows of each person](guarantees.md#counting-the-rows-of-each-person).

## Pipes

Ideal for processing compressed dumps without extracting them to disk first:

```bash
export GHOSTDUMP_SECRET="$(openssl rand -hex 32)"
zcat production_db.sql.gz | ghostdump -c rules.toml | gzip > dev_db_anon.sql.gz
```

## Several threads

With `--threads N`, the reader groups rows into segments of at most 1,024 masked rows, N threads mask them, and the writer puts them back in input order. At most 2N segments are in flight, so memory stays bounded, and a seeded run writes the same output for any N. The reasons are in [decisions/0002](decisions/0002-parallel-masking.md).
