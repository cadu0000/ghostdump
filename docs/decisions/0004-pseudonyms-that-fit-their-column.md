# 0004: Pseudonyms that fit their column

- **Status:** accepted
- **Date:** December 2026
- **Scope:** the `permutation` strategy and `unique = true` on the generators (`src/engine/permutation.rs`, `src/engine/pseudonym.rs`, `src/engine/strategy.rs`)

## Context

A masked dump is loaded into a database whose constraints still hold. The [loading experiment](../experiments/loading.md) of stage 2.11 found two rule outputs that do not fit their columns:

* `hmac` writes 64 hexadecimal digits. In an integer key, PostgreSQL and SQLite reject them, and MySQL, under the `sql_mode` mysqldump sets, keeps their leading decimal digits with a warning, so different persons can share a key. The keys of the real dumps of the corpus are `integer` and `int`.
* The generators draw at random and repeat. `faker_email` can write only 9,021 addresses (`SafeEmail` of the `fake` crate 2.10.0: one of 3,007 first names at `example.com`, `.net` or `.org`); `cpf` repeated 514 of 1,000,000 values. A `UNIQUE` column then breaks: PostgreSQL loads the rows without the index, MySQL rejects the table, sqlite3 the repeated rows.

Stage 2.11 left both to decide. The decision was to pseudonymize integer keys with a keyed permutation, and to give the generators an option that never repeats, after thinking through the constraints a database may put on the column.

## The constraints, and what each needs

| Constraint | What it needs of the output | How it is met | What is left |
| --- | --- | --- | --- |
| The type of a key (`integer`, `bigint`) | an integer inside the type's range | `permutation` maps the integers of `range` onto themselves | a value outside `range` gets a keyed hash into it, counted in a warning |
| `PRIMARY KEY`, `UNIQUE`, also over several columns or with a `WHERE` | distinct values for distinct inputs | a permutation for integers, CPFs, CNPJs, phone numbers, IPv4 addresses and card numbers: no two inputs share an output | e-mail addresses and UUIDs come from a keyed hash of 80 and 122 bits: two of n distinct inputs share one with probability below n²/2⁸¹ |
| A `UNIQUE` that ignores case (MySQL 8.0's default collation, `utf8mb4_0900_ai_ci`, which refused `ana@x.com` after `Ana@x.com` on MySQL 8.0.46; PostgreSQL's `citext`; a unique index on `lower(email)`) | outputs that differ beyond case | outputs in lower case | — |
| `FOREIGN KEY`, and joins on the column | equal outputs for equal inputs, in every table | keyed by the secret only, not by table, column or row; the same rule on each column of the relation | the bytes are hashed as written: two inputs that differ only in case, which a case-insensitive join matches, get different outputs |
| A `CHECK` on the format (an e-mail pattern, a CPF validated by its check digits) | the generator's format | CPFs and CNPJs keep valid check digits; e-mail addresses are `u`, 16 letters and digits, `@example.com` | card numbers, like those of `fake_credit_card`, do not pass the Luhn check |
| Length (`varchar(n)`, `char(11)`) | an output no longer than the column | CPFs, CNPJs, phone and card numbers keep the layout of the input (`123.456.789-09` or `12345678909`); e-mail addresses take 29 characters, IPv4 addresses up to 15, UUIDs 36 | an e-mail column shorter than 29 characters |
| A document in a numeric column (a CPF as `bigint`) | a number | an unquoted value has its leading zeros restored before it is read, and is written as a number | — |
| `NOT NULL` | no NULL for a value | NULL stays NULL, and nothing else becomes NULL | — |

## Decision

1. **`permutation`**, for integer keys: the value is replaced by its image under FF1 (NIST SP 800-38G) in radix 2 with AES-256, over the fewest bits that hold `range`, walking the cycle until the image falls in `range`. `range` is `[0, 2147483647]` by default, the integers from 0 of a signed 32-bit column. It must hold at least 1,000,000 integers, the smallest domain FF1 is approved for in the draft of revision 1 of SP 800-38G, as the `fpe` crate implements it (`MIN_NS_DOMAIN_SIZE`); a `smallint` key is refused at startup.
2. **`unique = true`** on `faker_email`, `cpf`, `cnpj`, `faker_phone_br`, `faker_ip`, `fake_credit_card` and `random_uuid`: each distinct input gets one value of the generator's format. CPFs and CNPJs are permuted among the bases whose digits are not all equal, and get their check digits computed again; mobile numbers among the area codes 11 to 99 and the eight digits after the 9; IPv4 addresses among the 2³² addresses; card numbers among the numbers of as many digits, from 6 to 19. E-mail addresses and UUIDs, whose inputs have no bounded set, come from a keyed hash. An input the format cannot read gets a value from a keyed hash, and is counted in a warning, as `dp_laplace` counts the values that are not numbers. Since stage 2.14 a CPF or CNPJ with wrong check digits is such an input: only the base is permuted, so it got the pseudonym of the document with the right check digits, with no warning.
3. **Keys.** Every permutation has its own AES-256 key, derived from the secret by HMAC-SHA256 and named by what it permutes (`permutation` and its range, a CPF, a card of n digits). The same secret gives the same pseudonyms in every table and run, so keys join; a different range gives an unrelated permutation.
4. **An FF1 of our own, checked against the `fpe` crate.** The `fpe` crate, whose tests hold the samples of NIST, takes 8.6 µs to encrypt one value in radix 2 with 31 bits. GhostDump's FF1 handles radix 2 only, with the numeral strings in a `u64` and the first block of the CBC-MAC computed once; the whole masker of `permutation`, reading and writing the value, takes 313 ns ([benchmarks](../benchmarks.md#keyed-pseudonyms)). A test compares the two on random keys and inputs for every size from 20 to 64 bits; another checks that the permutation of the smallest domain, 1,000,000 integers, is a bijection.

## Alternatives

* **Values numbered by the position of the row.** Unique within a column without the secret, and independent of the value (0-LDP). But a person's e-mail address in two tables would get two different values, which breaks a foreign key or a join on it. Rejected for `unique`; the generators without it stay 0-LDP.
* **A keyed hash into the generator's set.** It repeats as drawing at random does, n²/2N times, which for a CPF means hundreds of repeats in a million rows. Kept only where the set is far larger than the square of any column: 2⁸⁰ e-mail addresses and 2¹²² UUIDs.
* **`hmac` truncated to fit an integer.** 63 bits fit a `bigint`, but 31 bits for an `integer` repeat once a column has tens of thousands of keys.
* **The `fpe` crate in production.** 27 times slower; kept as the reference of the tests.

## Consequences

* The guarantee of these rules is that of `hmac`: a deterministic keyed pseudonym, not differentially private. Equal values get equal outputs, so a value's frequency and its links across tables remain; in a `UNIQUE` column every value is distinct, and the frequency tells nothing.
* They need the secret. Whoever has it can invert a permutation; with `hmac`, whoever has it could already recover small domains such as IDs and CPFs by trying every value.
* Small domains are refused rather than permuted, following the minimum of the draft of the standard.
* With fitted rules (`permutation` on integer keys, `unique` e-mail addresses, `clamp_output`), the masked dumps of the loading experiment load every row and keep every join in PostgreSQL, MySQL and SQLite, with integer and text keys.
