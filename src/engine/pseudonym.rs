//! Keyed pseudonyms that fit their column: the integers of a range,
//! permuted (`permutation`), and the values of a generator's format, which
//! distinct inputs never share (`unique = true`). Each is a function of the
//! value and the secret, as `hmac` is: equal values get equal outputs in
//! every table and run, so a key, or an e-mail address that another table
//! refers to, still joins.

use hmac::Mac;
use std::fmt;
use std::sync::OnceLock;
use uuid::Builder;

use crate::codec::SqlValue;
use crate::engine::mask::{HmacKey, MaskStats, cnpj_check_digits, cpf_check_digits};
use crate::engine::permutation::{MIN_DOMAIN, Permutation};

/// A 256-bit key for one use of the secret, named by `purpose`.
fn derive_key(key: &HmacKey, purpose: &[u8]) -> [u8; 32] {
    let mut mac = key.mac();
    mac.update(b"ghostdump key\0");
    mac.update(purpose);
    mac.finalize().into_bytes().into()
}

/// HMAC-SHA256 of `value` under the secret, for `purpose`.
fn keyed_hash(key: &HmacKey, purpose: &[u8], value: &[u8]) -> [u8; 32] {
    let mut mac = key.mac();
    mac.update(b"ghostdump hash\0");
    mac.update(&(purpose.len() as u64).to_be_bytes());
    mac.update(purpose);
    mac.update(value);
    mac.finalize().into_bytes().into()
}

/// A keyed hash of `value` below `size`, for values a permutation cannot
/// take. Unlike the permutation, it can map two values to one.
fn hash_below(key: &HmacKey, purpose: &[u8], value: &[u8], size: u128) -> u128 {
    let digest = keyed_hash(key, purpose, value);
    let mut first = [0u8; 16];
    first.copy_from_slice(&digest[..16]);
    u128::from_be_bytes(first) % size
}

/// A permutation, keyed on first use by the run's secret. Boxed: the key
/// schedule of AES takes a kilobyte, and most rules never need one.
#[derive(Clone, Default)]
struct LazyPermutation(OnceLock<Box<Permutation>>);

impl LazyPermutation {
    /// Forgets the permutation, so that the next use keys it again.
    fn reset(&mut self) {
        self.0 = OnceLock::new();
    }

    fn get(&self, key: &HmacKey, purpose: &[u8], size: u128) -> &Permutation {
        self.0
            .get_or_init(|| Box::new(Permutation::new(&derive_key(key, purpose), size)))
    }
}

/// `permutation`: a keyed permutation of the integers of `[lo, hi]`.
#[derive(Clone)]
pub struct IntegerPermutation {
    lo: i64,
    hi: i64,
    permutation: LazyPermutation,
    rule: usize,
}

impl IntegerPermutation {
    /// The permutation of `[lo, hi]`, which must hold at least a million
    /// integers, the smallest domain FF1 is approved for.
    pub fn new(lo: i64, hi: i64) -> Result<Self, String> {
        let size = i128::from(hi) - i128::from(lo) + 1;
        if size < MIN_DOMAIN as i128 {
            return Err(format!(
                "permutation needs a range of at least {MIN_DOMAIN} integers, the smallest \
                 domain of FF1; [{lo}, {hi}] holds {}",
                size.max(0)
            ));
        }
        Ok(Self {
            lo,
            hi,
            permutation: LazyPermutation::default(),
            rule: 0,
        })
    }

    /// The range, `[lo, hi]`.
    pub fn range(&self) -> (i64, i64) {
        (self.lo, self.hi)
    }

    fn size(&self) -> u128 {
        (i128::from(self.hi) - i128::from(self.lo) + 1) as u128
    }

    fn purpose(&self) -> Vec<u8> {
        let mut purpose = b"permutation".to_vec();
        purpose.extend_from_slice(&self.lo.to_be_bytes());
        purpose.extend_from_slice(&self.hi.to_be_bytes());
        purpose
    }

    pub(crate) fn set_rule(&mut self, rule: usize) {
        self.rule = rule;
    }

    /// Forgets the permutation keyed by an earlier secret.
    pub(crate) fn reset_key(&mut self) {
        self.permutation.reset();
    }

    /// The image of an integer of the range. Anything else, which the
    /// permutation cannot take, gets a keyed hash into the range and is
    /// counted, as it may meet the image of another value.
    pub fn apply(&self, value: SqlValue, key: &HmacKey, stats: &mut MaskStats) -> SqlValue {
        let Some(bytes) = value.as_bytes() else {
            return SqlValue::Null;
        };
        let size = self.size();
        let index = std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| text.trim().parse::<i64>().ok())
            .filter(|number| (self.lo..=self.hi).contains(number))
            .map(|number| (i128::from(number) - i128::from(self.lo)) as u64);
        let image = match index {
            Some(index) => self
                .permutation
                .get(key, &self.purpose(), size)
                .permute(index),
            None => {
                stats.count_unmapped(self.rule);
                hash_below(key, &self.purpose(), bytes, size) as u64
            }
        };
        let text = (i128::from(self.lo) + i128::from(image)).to_string();
        // A number stays unquoted when it came unquoted.
        match value {
            SqlValue::Text(_) => SqlValue::Text(text.into_bytes()),
            SqlValue::Raw(_) | SqlValue::Null => SqlValue::Raw(text.into_bytes()),
        }
    }
}

impl fmt::Debug for IntegerPermutation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "IntegerPermutation [{}, {}]", self.lo, self.hi)
    }
}

/// A generator whose values distinct inputs never share (`unique = true`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum UniqueKind {
    /// `faker_email`: `u` and 16 letters and digits at `example.com`.
    Email,
    /// `random_uuid`: a version 8 UUID.
    Uuid,
    /// `cpf`: a valid CPF, in the layout of the input.
    Cpf,
    /// `cnpj`: a valid CNPJ, in the layout of the input.
    Cnpj,
    /// `faker_phone_br`: a mobile number, in the layout of the input.
    PhoneBr,
    /// `faker_ip`: an IPv4 address.
    Ipv4,
    /// `fake_credit_card`: as many digits as the input, in its layout.
    CreditCard,
}

impl UniqueKind {
    /// What a value of the kind is, for messages.
    pub fn noun(self) -> &'static str {
        match self {
            UniqueKind::Email => "an e-mail address",
            UniqueKind::Uuid => "a UUID",
            UniqueKind::Cpf => "a CPF of 11 digits",
            UniqueKind::Cnpj => "a CNPJ of 14 digits",
            UniqueKind::PhoneBr => "a Brazilian mobile number with its area code",
            UniqueKind::Ipv4 => "an IPv4 address",
            UniqueKind::CreditCard => "a card number of 6 to 19 digits",
        }
    }
}

/// The CPFs and CNPJs whose base digits are all equal pass the check
/// digits but are not valid: the bases are ranked without them.
const CPF_BASE_DIGITS: usize = 9;
const CNPJ_BASE_DIGITS: usize = 12;

/// Mobile numbers: an area code from 11 to 99, then 9, then eight digits.
const PHONE_AREAS: u128 = 89;
const PHONE_NUMBERS: u128 = 100_000_000;

/// Values of a generator's format, one per distinct input.
#[derive(Clone)]
pub struct UniqueValue {
    kind: UniqueKind,
    /// The permutations of the kind; cards keep one per number of digits,
    /// at the index of that number.
    permutations: Vec<LazyPermutation>,
    rule: usize,
}

impl fmt::Debug for UniqueValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "UniqueValue({:?})", self.kind)
    }
}

impl UniqueValue {
    /// The generator of `kind`, keyed on first use.
    pub fn new(kind: UniqueKind) -> Self {
        let count = if kind == UniqueKind::CreditCard {
            20
        } else {
            1
        };
        Self {
            kind,
            permutations: vec![LazyPermutation::default(); count],
            rule: 0,
        }
    }

    /// The format of the values.
    pub fn kind(&self) -> UniqueKind {
        self.kind
    }

    pub(crate) fn set_rule(&mut self, rule: usize) {
        self.rule = rule;
    }

    /// Forgets the permutations keyed by an earlier secret.
    pub(crate) fn reset_keys(&mut self) {
        self.permutations
            .iter_mut()
            .for_each(LazyPermutation::reset);
    }

    /// The value for `value`; NULL stays NULL. An input the kind cannot
    /// read (a CPF of 10 digits, an IPv6 address) gets a value from a keyed
    /// hash, and is counted: that value may repeat.
    pub fn apply(&self, value: SqlValue, key: &HmacKey, stats: &mut MaskStats) -> SqlValue {
        let Some(bytes) = value.as_bytes() else {
            return SqlValue::Null;
        };
        let unquoted = matches!(value, SqlValue::Raw(_));
        let mapped = match self.kind {
            UniqueKind::Email => Some(email(key, bytes)),
            UniqueKind::Uuid => Some(uuid(key, bytes)),
            UniqueKind::Cpf => {
                self.document(key, bytes, unquoted, CPF_BASE_DIGITS, cpf_check_digits)
            }
            UniqueKind::Cnpj => {
                self.document(key, bytes, unquoted, CNPJ_BASE_DIGITS, cnpj_check_digits)
            }
            UniqueKind::PhoneBr => self.phone(key, bytes),
            UniqueKind::Ipv4 => self.ipv4(key, bytes),
            UniqueKind::CreditCard => self.card(key, bytes),
        };
        let text = mapped.unwrap_or_else(|| {
            stats.count_unmapped(self.rule);
            self.fallback(key, bytes)
        });
        match value {
            SqlValue::Raw(_) if text.bytes().all(|b| b.is_ascii_digit()) => {
                SqlValue::Raw(text.into_bytes())
            }
            _ => SqlValue::Text(text.into_bytes()),
        }
    }

    /// A CPF or CNPJ: its base digits, ranked among the bases whose digits
    /// are not all equal, are permuted, and the check digits computed
    /// again. The output keeps the layout of the input. A number whose check
    /// digits are wrong is not one. `unquoted`: the value came as a number,
    /// without quotes, from a numeric column.
    fn document(
        &self,
        key: &HmacKey,
        bytes: &[u8],
        unquoted: bool,
        base_digits: usize,
        check_digits: fn(&[u32]) -> [u32; 2],
    ) -> Option<String> {
        let total = base_digits + 2;
        let mut digits = digits(bytes);
        let numeric = unquoted && bytes.iter().all(u8::is_ascii_digit);
        if numeric && (1..total).contains(&digits.len()) {
            // A number loses its leading zeros: 01234567890 is written 1234567890.
            digits.splice(0..0, std::iter::repeat_n(0, total - digits.len()));
        }
        if digits.len() != total {
            return None;
        }
        let (base, check) = digits.split_at(base_digits);
        if check != check_digits(base) {
            // Only the base is permuted: this value would get the pseudonym
            // of the document with the right check digits.
            return None;
        }
        let base = number(base);
        let index = rank_without_repdigits(base, base_digits)?;
        let size = 10u128.pow(base_digits as u32) - 10;
        let purpose = [b"unique document".as_slice(), &[base_digits as u8]].concat();
        let image = self.permutations[0]
            .get(key, &purpose, size)
            .permute(index as u64);
        let mut new = to_digits(
            unrank_without_repdigits(u128::from(image), base_digits),
            base_digits,
        );
        new.extend(check_digits(&new));
        Some(if numeric {
            text(&new)
        } else {
            replace_digits(bytes, &new)
        })
    }

    /// A Brazilian mobile number, with or without the country code 55: the
    /// area code and the eight digits after the 9 are permuted together.
    fn phone(&self, key: &HmacKey, bytes: &[u8]) -> Option<String> {
        let digits = digits(bytes);
        let core = match digits.len() {
            11 => &digits[..],
            13 if digits[..2] == [5, 5] => &digits[2..],
            _ => return None,
        };
        let area = number(&core[..2]);
        if core[2] != 9 || !(11..=99).contains(&area) {
            return None;
        }
        let index = (area - 11) * PHONE_NUMBERS + number(&core[3..]);
        let image = u128::from(
            self.permutations[0]
                .get(key, b"unique phone", PHONE_AREAS * PHONE_NUMBERS)
                .permute(index as u64),
        );
        let mut new = digits[..digits.len() - 11].to_vec();
        new.extend(to_digits(11 + image / PHONE_NUMBERS, 2));
        new.push(9);
        new.extend(to_digits(image % PHONE_NUMBERS, 8));
        Some(replace_digits(bytes, &new))
    }

    /// An IPv4 address in dotted decimal.
    fn ipv4(&self, key: &HmacKey, bytes: &[u8]) -> Option<String> {
        let address: std::net::Ipv4Addr = std::str::from_utf8(bytes).ok()?.trim().parse().ok()?;
        let image = self.permutations[0]
            .get(key, b"unique ipv4", 1 << 32)
            .permute(u64::from(u32::from(address)));
        Some(std::net::Ipv4Addr::from(image as u32).to_string())
    }

    /// A card number of 6 to 19 digits: its digits are permuted among the
    /// numbers of as many digits, in the layout of the input.
    fn card(&self, key: &HmacKey, bytes: &[u8]) -> Option<String> {
        let digits = digits(bytes);
        let count = digits.len();
        if !(6..=19).contains(&count) {
            return None;
        }
        let purpose = [b"unique card".as_slice(), &[count as u8]].concat();
        let image = self.permutations[count]
            .get(key, &purpose, 10u128.pow(count as u32))
            .permute(number(&digits) as u64);
        Some(replace_digits(bytes, &to_digits(u128::from(image), count)))
    }

    /// The value of an input the kind cannot read, in the generator's own
    /// layout, from a keyed hash.
    fn fallback(&self, key: &HmacKey, bytes: &[u8]) -> String {
        let purpose = [b"unique fallback ".as_slice(), self.kind.noun().as_bytes()].concat();
        let hash = |size| hash_below(key, &purpose, bytes, size);
        match self.kind {
            UniqueKind::Email => email(key, bytes),
            UniqueKind::Uuid => uuid(key, bytes),
            UniqueKind::Cpf => {
                let base = unrank_without_repdigits(hash(10u128.pow(9) - 10), CPF_BASE_DIGITS);
                let mut digits = to_digits(base, CPF_BASE_DIGITS);
                digits.extend(cpf_check_digits(&digits));
                text(&digits)
            }
            UniqueKind::Cnpj => {
                let base = unrank_without_repdigits(hash(10u128.pow(12) - 10), CNPJ_BASE_DIGITS);
                let mut digits = to_digits(base, CNPJ_BASE_DIGITS);
                digits.extend(cnpj_check_digits(&digits));
                text(&digits)
            }
            UniqueKind::PhoneBr => {
                let image = hash(PHONE_AREAS * PHONE_NUMBERS);
                format!(
                    "({}) 9{}-{}",
                    11 + image / PHONE_NUMBERS,
                    text(&to_digits(image % PHONE_NUMBERS / 10_000, 4)),
                    text(&to_digits(image % 10_000, 4))
                )
            }
            UniqueKind::Ipv4 => std::net::Ipv4Addr::from(hash(1 << 32) as u32).to_string(),
            UniqueKind::CreditCard => {
                let digits = to_digits(hash(10u128.pow(16)), 16);
                digits.chunks(4).map(text).collect::<Vec<_>>().join("-")
            }
        }
    }
}

/// `u`, then 80 bits of a keyed hash in 16 letters and digits (base32 in
/// lower case), at `example.com`, a domain reserved for examples (RFC 2606).
/// Two distinct inputs of n share one with probability below n²/2⁸¹.
fn email(key: &HmacKey, bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
    let digest = keyed_hash(key, b"unique email", bytes);
    let mut bits = digest[..10]
        .iter()
        .fold(0u128, |number, &byte| (number << 8) | u128::from(byte));
    let mut local = [0u8; 16];
    for slot in local.iter_mut().rev() {
        *slot = ALPHABET[(bits & 31) as usize];
        bits >>= 5;
    }
    format!("u{}@example.com", String::from_utf8_lossy(&local))
}

/// A version 8 UUID from 122 bits of a keyed hash.
fn uuid(key: &HmacKey, bytes: &[u8]) -> String {
    let digest = keyed_hash(key, b"unique uuid", bytes);
    let mut custom = [0u8; 16];
    custom.copy_from_slice(&digest[..16]);
    Builder::from_custom_bytes(custom).into_uuid().to_string()
}

/// The decimal digits of `bytes`, in order.
fn digits(bytes: &[u8]) -> Vec<u32> {
    bytes
        .iter()
        .filter(|byte| byte.is_ascii_digit())
        .map(|&byte| u32::from(byte - b'0'))
        .collect()
}

/// `bytes` with its digits replaced, in order, by `new`, which has as many.
fn replace_digits(bytes: &[u8], new: &[u32]) -> String {
    let mut new = new.iter();
    bytes
        .iter()
        .map(|&byte| {
            if byte.is_ascii_digit() {
                char::from_digit(*new.next().expect("as many digits"), 10).expect("a digit")
            } else {
                char::from(byte)
            }
        })
        .collect()
}

fn number(digits: &[u32]) -> u128 {
    digits
        .iter()
        .fold(0, |number, &digit| number * 10 + u128::from(digit))
}

fn to_digits(mut number: u128, count: usize) -> Vec<u32> {
    let mut digits = vec![0; count];
    for digit in digits.iter_mut().rev() {
        *digit = (number % 10) as u32;
        number /= 10;
    }
    digits
}

fn text(digits: &[u32]) -> String {
    digits
        .iter()
        .map(|&digit| char::from_digit(digit, 10).expect("a digit"))
        .collect()
}

/// The numbers of `count` digits whose digits are all equal: 0, 11...1, ...
fn repdigits(count: usize) -> impl Iterator<Item = u128> {
    let ones = (10u128.pow(count as u32) - 1) / 9;
    (0..10).map(move |digit| digit * ones)
}

/// The rank of `base` among the numbers of `count` digits that are not
/// repdigits; `None` for a repdigit.
fn rank_without_repdigits(base: u128, count: usize) -> Option<u128> {
    let mut below = 0;
    for repdigit in repdigits(count) {
        match repdigit.cmp(&base) {
            std::cmp::Ordering::Less => below += 1,
            std::cmp::Ordering::Equal => return None,
            std::cmp::Ordering::Greater => break,
        }
    }
    Some(base - below)
}

/// The number of rank `index` among those of `count` digits that are not
/// repdigits.
fn unrank_without_repdigits(index: u128, count: usize) -> u128 {
    let mut base = index;
    for repdigit in repdigits(count) {
        if repdigit <= base {
            base += 1;
        } else {
            break;
        }
    }
    base
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn key() -> HmacKey {
        HmacKey::new("unique-test-secret-0123456789abcdef")
    }

    fn apply(kind: UniqueKind, input: &str) -> (String, usize) {
        let mut stats = MaskStats::default();
        let out = UniqueValue::new(kind).apply(SqlValue::Text(input.into()), &key(), &mut stats);
        (
            String::from_utf8(out.as_bytes().unwrap().to_vec()).unwrap(),
            stats.unmapped,
        )
    }

    #[test]
    fn test_ranks_skip_the_repdigits() {
        for count in [CPF_BASE_DIGITS, CNPJ_BASE_DIGITS] {
            for base in [
                1u128,
                2,
                111_111_110,
                111_111_112,
                999_999_998,
                10u128.pow(count as u32) - 2,
            ] {
                let index = rank_without_repdigits(base, count).unwrap();
                assert_eq!(unrank_without_repdigits(index, count), base);
            }
            assert_eq!(rank_without_repdigits(0, count), None);
            assert_eq!(
                rank_without_repdigits(10u128.pow(count as u32) - 1, count),
                None
            );
            assert_eq!(unrank_without_repdigits(0, count), 1);
            assert_eq!(
                unrank_without_repdigits(10u128.pow(count as u32) - 11, count),
                10u128.pow(count as u32) - 2
            );
        }
    }

    #[test]
    fn test_documents_are_valid_distinct_and_keep_their_layout() {
        let mut seen = HashSet::new();
        for base in 100_000_000..100_002_000u128 {
            let mut digits = to_digits(base, 9);
            digits.extend(cpf_check_digits(&digits));
            let plain = text(&digits);
            let (out, unmapped) = apply(UniqueKind::Cpf, &plain);
            assert_eq!(unmapped, 0);
            assert!(cpf_cnpj::cpf::validate(&out), "{out}");
            assert!(seen.insert(out.clone()), "{out} repeated");
            let punctuated = format!(
                "{}.{}.{}-{}",
                &plain[..3],
                &plain[3..6],
                &plain[6..9],
                &plain[9..]
            );
            let (formatted, _) = apply(UniqueKind::Cpf, &punctuated);
            assert_eq!(formatted.replace(['.', '-'], ""), out);
            assert_eq!(formatted.len(), 14);
        }
        let (cnpj, unmapped) = apply(UniqueKind::Cnpj, "11.222.333/0001-81");
        assert_eq!(unmapped, 0);
        assert!(cpf_cnpj::cnpj::validate(&cnpj), "{cnpj}");
        assert_eq!(cnpj.len(), 18);
    }

    #[test]
    fn test_unreadable_inputs_are_counted_and_still_valid() {
        let (cpf, unmapped) = apply(UniqueKind::Cpf, "123");
        assert_eq!(unmapped, 1);
        assert!(cpf_cnpj::cpf::validate(&cpf), "{cpf}");
        let (repdigit, unmapped) = apply(UniqueKind::Cpf, "111.111.111-11");
        assert_eq!(unmapped, 1);
        assert!(cpf_cnpj::cpf::validate(&repdigit), "{repdigit}");
        // The check digits are wrong: not the pseudonym of 123.456.789-09.
        let (right, unmapped) = apply(UniqueKind::Cpf, "123.456.789-09");
        assert_eq!(unmapped, 0);
        let (wrong, unmapped) = apply(UniqueKind::Cpf, "123.456.789-00");
        assert_eq!(unmapped, 1);
        assert!(cpf_cnpj::cpf::validate(&wrong), "{wrong}");
        assert_ne!(digits(wrong.as_bytes()), digits(right.as_bytes()));
        let (cnpj, unmapped) = apply(UniqueKind::Cnpj, "11.222.333/0001-00");
        assert_eq!(unmapped, 1);
        assert!(cpf_cnpj::cnpj::validate(&cnpj), "{cnpj}");
        let (ip, unmapped) = apply(UniqueKind::Ipv4, "::1");
        assert_eq!(unmapped, 1);
        assert!(ip.parse::<std::net::Ipv4Addr>().is_ok(), "{ip}");
        let (phone, unmapped) = apply(UniqueKind::PhoneBr, "(82) 3333-4444");
        assert_eq!(unmapped, 1);
        assert!(phone.starts_with('(') && phone.len() == 15, "{phone}");
        let (card, unmapped) = apply(UniqueKind::CreditCard, "12-34");
        assert_eq!(unmapped, 1);
        assert_eq!(card.len(), 19);
    }

    #[test]
    fn test_values_are_consistent_and_distinct() {
        for (kind, inputs) in [
            (
                UniqueKind::Email,
                (0..3_000)
                    .map(|i| format!("person{i}@x.com"))
                    .collect::<Vec<_>>(),
            ),
            (
                UniqueKind::Uuid,
                (0..3_000).map(|i| format!("{i}")).collect(),
            ),
            (
                UniqueKind::Ipv4,
                (0..3_000)
                    .map(|i| format!("10.0.{}.{}", i / 256, i % 256))
                    .collect(),
            ),
            (
                UniqueKind::PhoneBr,
                (0..3_000)
                    .map(|i| format!("(82) 9{:04}-{:04}", i / 10_000, i % 10_000))
                    .collect(),
            ),
            (
                UniqueKind::CreditCard,
                (0..3_000)
                    .map(|i| format!("4111-1111-1111-{i:04}"))
                    .collect(),
            ),
        ] {
            let outputs: Vec<String> = inputs.iter().map(|input| apply(kind, input).0).collect();
            let distinct: HashSet<&String> = outputs.iter().collect();
            assert_eq!(distinct.len(), inputs.len(), "{kind:?}");
            assert_eq!(apply(kind, &inputs[7]).0, outputs[7], "{kind:?}");
        }
    }

    #[test]
    fn test_formats_fit_their_columns() {
        let (email, _) = apply(UniqueKind::Email, "Ana.Silva@Example.org");
        assert_eq!(email.len(), 29);
        assert!(email.starts_with('u') && email.ends_with("@example.com"));
        assert_eq!(email, email.to_lowercase());
        let (uuid, _) = apply(UniqueKind::Uuid, "42");
        assert_eq!(uuid::Uuid::parse_str(&uuid).unwrap().get_version_num(), 8);
        let (phone, _) = apply(UniqueKind::PhoneBr, "+55 (82) 99999-1234");
        assert!(phone.starts_with("+55 ("), "{phone}");
        assert_eq!(phone.len(), "+55 (82) 99999-1234".len());
        assert_eq!(digits(phone.as_bytes())[4], 9);
        let (card, _) = apply(UniqueKind::CreditCard, "4111 1111 1111 1111");
        assert_eq!(card.matches(' ').count(), 3);
    }

    #[test]
    fn test_numbers_stay_unquoted() {
        let mut stats = MaskStats::default();
        let cpf = UniqueValue::new(UniqueKind::Cpf);
        let out = cpf.apply(SqlValue::Raw("12345678909".into()), &key(), &mut stats);
        assert!(matches!(out, SqlValue::Raw(_)));
        // A CPF in a numeric column loses its leading zero: it is read as one.
        let padded = cpf.apply(SqlValue::Raw("1234567890".into()), &key(), &mut stats);
        let quoted = cpf.apply(SqlValue::Text("01234567890".into()), &key(), &mut stats);
        assert_eq!(padded.as_bytes(), quoted.as_bytes());
        assert_eq!(stats.unmapped, 0);
        let null = UniqueValue::new(UniqueKind::Email).apply(SqlValue::Null, &key(), &mut stats);
        assert!(null.is_null());
    }

    #[test]
    fn test_integer_permutation_maps_its_range_into_itself() {
        let permutation = IntegerPermutation::new(1, 5_000_000).unwrap();
        let mut stats = MaskStats::default();
        let mut seen = HashSet::new();
        for id in 1..=3_000 {
            let out = permutation.apply(SqlValue::Raw(id.to_string().into()), &key(), &mut stats);
            let SqlValue::Raw(bytes) = out else {
                panic!("quoted")
            };
            let image: i64 = std::str::from_utf8(&bytes).unwrap().parse().unwrap();
            assert!((1..=5_000_000).contains(&image));
            assert!(seen.insert(image));
        }
        assert_eq!(stats.unmapped, 0);
        let quoted = permutation.apply(SqlValue::Text(b"42".to_vec()), &key(), &mut stats);
        assert!(matches!(quoted, SqlValue::Text(_)));
        for outside in ["0", "5000001", "x", "4.5"] {
            permutation.apply(SqlValue::Raw(outside.into()), &key(), &mut stats);
        }
        assert_eq!(stats.unmapped, 4);
    }

    #[test]
    fn test_integer_permutation_needs_a_million_integers() {
        assert!(IntegerPermutation::new(0, 999_998).is_err());
        assert!(IntegerPermutation::new(0, 999_999).is_ok());
        assert!(IntegerPermutation::new(i64::MIN, i64::MAX).is_ok());
        assert!(IntegerPermutation::new(10, 0).is_err());
    }

    #[test]
    fn test_the_secret_keys_the_pseudonyms() {
        let permutation = IntegerPermutation::new(0, i64::from(i32::MAX)).unwrap();
        let mut stats = MaskStats::default();
        let one = permutation.apply(SqlValue::Raw("7".into()), &key(), &mut stats);
        let other = permutation.clone().apply(
            SqlValue::Raw("7".into()),
            &HmacKey::new("another-secret"),
            &mut stats,
        );
        // A clone keeps the permutation keyed by the first secret it saw:
        // one run has one secret.
        assert_eq!(one, other);
        let fresh = IntegerPermutation::new(0, i64::from(i32::MAX)).unwrap();
        let other = fresh.apply(
            SqlValue::Raw("7".into()),
            &HmacKey::new("another-secret"),
            &mut stats,
        );
        assert_ne!(one, other);
    }
}
