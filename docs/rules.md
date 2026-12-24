# Rules and secret

The reference of `rules.toml` and of the secret. The list of strategies is in the [README](../README.md#strategies); what each one guarantees, in [guarantees](guarantees.md).

## The rules file

The rules file says what happens to each column, and can be kept in Git. Tables and columns it does not name are copied as they are.

```toml
[tables.users]
columns = [
    # An integer key stays an integer, and distinct keys stay distinct
    { name = "id", strategy = "permutation" },

    # A generated name, independent of the original
    { name = "name", strategy = "faker_name" },

    # A UNIQUE column: one address per distinct address, keyed by the secret
    { name = "email", strategy = "faker_email", unique = true },

    # The same value in every row, here a known password for the test users
    { name = "password_hash", strategy = "fixed", value = "$2a$12$R9h/cIPz0gi..." },

    # Laplace noise, for local differential privacy
    { name = "salary", strategy = "dp_laplace", epsilon = 0.5, bounds = [0.0, 15000.0], scale = 2 },
]
```

Only the declared columns are rewritten; every other byte of the dump, including the layout of `INSERT` statements and `COPY` blocks, is copied unchanged. Values keep their SQL type: numbers stay unquoted, generated text is escaped for the dialect, and `NULL` stays `NULL` by default. Add `null_policy = "generate"` to a column to mask `NULL` values too. A key that the rules file does not know, such as a misspelt `null_policy`, is an error, not ignored.

Table and column names are matched without regard to case, also for letters outside ASCII (MySQL compares column names this way), and quotes are ignored, so a rule for `users.name` also applies to `INSERT INTO "Users" ("Name")`. A rule for `[tables.users]` applies to the table in any schema; write `[tables."audit.users"]` to give one schema its own rules. Two rules whose names differ only in case are rejected.

A rule that matches no table or column of the input is reported in a warning at the end of the run, because a misspelt name leaves its column unmasked. `--strict` turns the warning into an error (the output has been written by then), and also fails the run when `permutation` or `unique` gave a value a keyed hash because it could not map it one to one.

Rules are checked before any data is read: a rule with a missing or invalid parameter stops GhostDump with a message that names the table and column. Then GhostDump prints, on stderr, what the rules guarantee for each table: the ε a row spends over its `dp_laplace` and `randomized_response` columns, and which columns are 0-LDP or only pseudonymized. For each of those ε-LDP columns it also prints what the rule leaves of a value, the standard deviation of the noise or the probability of keeping the category, and warns when single values are mostly noise: Laplace noise wider than the bounds (ε < √2), or randomized response that keeps less than half of the values (ε < ln(k − 1)). See [choosing ε per column](experiments/utility.md#choosing-ε-per-column).

### `dp_laplace`

Each value is clamped to `bounds = [lo, hi]` and receives Laplace noise of scale `(hi - lo) / epsilon`, so every published value is ε-differentially private on its own (local differential privacy). The bounds must be chosen from knowledge of the domain, not from the data: values outside them lose accuracy, and bounds wider than needed add noise. `scale` fixes the number of decimal places written, so the output never reveals the precision of the input. `clamp_output = true` also keeps the noisy values inside the bounds (no negative salaries), at the cost of a bias near the edges. Values that are not numbers are treated as the midpoint of the bounds, never written as they are. The privacy budget adds up: a row with two `dp_laplace` columns spends the sum of their epsilons, and a person with several rows spends it once per row.

The noise is drawn by an exact sampler on integers (`mechanism = "exact"`, the default): values are handled in units of `scale` and no floating-point operation takes part, so the output carries no low-order artifacts. `mechanism = "f64"` selects the floating-point sampler, about 15 times cheaper per value but vulnerable to attacks on the low-order bits. It is kept only to measure the cost of exact sampling: it runs only with the hidden option `--experimental-f64-sampler`, which warns at startup, and it rejects a `scale` fine enough to expose the low-order bits of its noise. Bounds times 10^scale must stay below 2^53. See [docs/decisions/0001-laplace-sampler.md](decisions/0001-laplace-sampler.md) for the reasons, including why OpenDP is not used.

`consistent = true` draws the noise of each value from a keyed PRF (HMAC-SHA256 of the secret, the column and the clamped value) instead of the run's random generator. The same value in the same column then gets the same noisy output in every row and in every run. Repeated dumps no longer let anyone average the noise away (T releases cost ε, not T·ε), and a person whose value repeats in several rows spends ε once. The price: equal values produce equal outputs, which reveals which rows share a value, as `hmac` does. The guarantee becomes computational: it rests on the secret staying secret. Consistent noise needs the secret. The pattern of equal outputs also reveals values on its own: an attacker who knows how the column's values are distributed matches the largest groups to the most common values, whatever ε is ([consistent noise](experiments/consistent-noise.md)). GhostDump warns at startup for such columns.

### Keys and unique columns

A masked dump is loaded into a database whose constraints still hold, so a rule's output must fit its column. `hmac` writes 64 hexadecimal digits, which fit a text key of that length or more. For other keys and for unique columns, GhostDump has pseudonyms that keep the column's type and never give two distinct values one output. Like `hmac`, they are keyed by the secret and deterministic: equal values get equal outputs in every table and run, so a foreign key or a join on them still holds when every column of the relation has the same rule.

* **`permutation`** replaces an integer by its image under a keyed permutation of `range` (default `[0, 2147483647]`, the integers from 0 of a signed 32-bit column; `[1, 9223372036854775807]` for `bigint`). It is FF1 (NIST SP 800-38G) with AES-256, so distinct keys stay distinct and in range. The range must hold at least 1,000,000 integers, the smallest domain FF1 is approved for, which rules out `smallint` keys. A value that is not an integer of the range is given a keyed hash into it, which may meet another value's image, and counted in a warning: widen the range.
* **`unique = true`** on `faker_email`, `cpf`, `cnpj`, `faker_phone_br`, `faker_ip`, `fake_credit_card` and `random_uuid` replaces each distinct value by one of the generator's format that no other value gets. CPFs, CNPJs, phone numbers, IPv4 addresses and card numbers are permuted with FF1 among the valid values of their format, keeping the layout of the input (`123.456.789-09` or `12345678909`) and valid check digits. E-mail addresses become `u` and 16 letters and digits at `example.com`, a domain reserved for examples (29 characters, in lower case, so a case-insensitive `UNIQUE` holds too), and UUIDs version 8 UUIDs, both from a keyed hash, which two of n values share with probability below n²/2⁸¹. An input the format cannot read, such as a CPF of 10 digits or with wrong check digits, gets a value from a keyed hash, which another value may share, and is counted in a warning.

Without `unique`, the generators draw at random, independent of the value, and repeat: `faker_email` can write only 9,021 addresses, and `cpf` repeats from tens of thousands of rows ([loading](experiments/loading.md)). Use `unique = true` on a column with a `UNIQUE` constraint or a foreign key. Its price is the guarantee of `hmac` instead of 0-LDP: the output is a function of the value, and the secret holder can invert a permutation. See [docs/decisions/0004-pseudonyms-that-fit-their-column.md](decisions/0004-pseudonyms-that-fit-their-column.md).

### `randomized_response`

For categorical columns, `{ name = "status", strategy = "randomized_response", epsilon = 1.0, categories = ["ACTIVE", "PENDING", "INACTIVE"] }` keeps the true category with probability e^ε/(e^ε + k − 1) and otherwise writes another declared category, so each value is ε-differentially private on its own. Values outside the categories are replaced by a uniformly random category and counted in a warning. Unlike `random_choice`, which erases the distribution, the share of each category can be estimated without bias from the masked dump with (observed − q)/(p − q), where q = 1/(e^ε + k − 1), which `ghostdump estimate` computes; see [docs/experiments/utility.md](experiments/utility.md). Sampling uses integer arithmetic only.

## The secret

The key of the pseudonyms and of the consistent noise. Never commit it to a repository. Give it in a file, or in an environment variable:

```bash
openssl rand -hex 32 > ghostdump.secret && chmod 600 ghostdump.secret
ghostdump -c rules.toml --secret-file ghostdump.secret -i dump.sql -o masked.sql

export GHOSTDUMP_SECRET="$(openssl rand -hex 32)"
```

`--secret-file` reads the whole file, without one line ending at its end, and warns when its group or other users can read it. `-s` also works, with a warning: other users of the machine can read the command line in the process list, and it stays in the shell history. Give the secret one way only: two of them stop the run, so a variable left in the environment never takes the place of the file.

The secret is required only when the rules use `hmac`, `permutation`, `unique = true` or `consistent = true`. Use 32 or more random bytes: an empty secret is rejected, and one shorter than 16 bytes triggers a warning, because HMAC pseudonyms of low-entropy values (sequential IDs, CPFs) can be brute-forced by anyone who guesses the secret.

All status messages and warnings are written to stderr, so stdout carries only the sanitized dump. Use `-v` for debug messages, or set `GHOSTDUMP_LOG` (for example `GHOSTDUMP_LOG=warn`) to choose the level. Logs never include column values: a warning about values names their column and counts them (`column users.salary: 2 value(s) were not numbers`). With rules, a PostgreSQL dump that holds large objects gets a warning too, since no rule applies to them.
