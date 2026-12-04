//! A keyed permutation of the integers `0..size`: FF1 (NIST SP 800-38G,
//! revision 1) in radix 2, with AES-256, over the fewest bits that hold
//! `size`, walking the cycle until the output falls below `size`. Distinct
//! integers get distinct outputs, which a hash into the same range cannot
//! give: n values hashed into a set of N repeat about n²/2N times.

use aes::Aes256;
use aes::cipher::generic_array::GenericArray;
use aes::cipher::{BlockEncrypt, KeyInit};

/// The rounds of FF1.
const ROUNDS: u8 = 10;

/// The smallest domain FF1 is approved for: radix^n of at least 1,000,000
/// (SP 800-38G, revision 1).
pub const MIN_DOMAIN: u128 = 1_000_000;

/// The largest domain: integers of 64 bits.
pub const MAX_DOMAIN: u128 = 1 << 64;

/// A permutation of `0..size` under a 256-bit key.
#[derive(Clone)]
pub struct Permutation {
    cipher: Aes256,
    /// AES of the block P of FF1, the first block of the CBC-MAC of every
    /// round: it depends only on the number of bits.
    first_block: [u8; 16],
    size: u128,
    /// n: the numerals of FF1, here bits.
    bits: u32,
}

impl Permutation {
    /// The permutation of `0..size` under `key`. `size` lies in
    /// [`MIN_DOMAIN`]..=[`MAX_DOMAIN`].
    pub fn new(key: &[u8; 32], size: u128) -> Self {
        assert!(
            (MIN_DOMAIN..=MAX_DOMAIN).contains(&size),
            "domain of {size} integers"
        );
        let bits = 128 - (size - 1).leading_zeros();
        let cipher = Aes256::new(GenericArray::from_slice(key));
        let u = bits / 2;
        // P = [1]¹ [2]¹ [1]¹ [radix]³ [10]¹ [u mod 256]¹ [n]⁴ [t]⁴, with an empty tweak.
        let mut p = [0u8; 16];
        p[..7].copy_from_slice(&[1, 2, 1, 0, 0, 2, 10]);
        p[7] = (u % 256) as u8;
        p[8..12].copy_from_slice(&bits.to_be_bytes());
        let mut block = GenericArray::from(p);
        cipher.encrypt_block(&mut block);
        Self {
            cipher,
            first_block: block.into(),
            size,
            bits,
        }
    }

    /// The image of `x`, which is below the size of the domain.
    pub fn permute(&self, x: u64) -> u64 {
        debug_assert!(u128::from(x) < self.size);
        let mut y = self.encrypt(x);
        while u128::from(y) >= self.size {
            y = self.encrypt(y);
        }
        y
    }

    /// The integer whose image is `y`.
    #[cfg(test)]
    pub fn invert(&self, y: u64) -> u64 {
        let mut x = self.decrypt(y);
        while u128::from(x) >= self.size {
            x = self.decrypt(x);
        }
        x
    }

    /// FF1 encryption of the `bits`-bit numeral string of `x`.
    fn encrypt(&self, x: u64) -> u64 {
        let (u, v) = self.halves();
        let (mut a, mut b) = (x >> v, x & mask(v));
        for round in 0..ROUNDS {
            let m = if round % 2 == 0 { u } else { v };
            let c = (u128::from(a) + self.round_value(round, b)) & u128::from(mask(m));
            a = b;
            b = c as u64;
        }
        (a << v) | b
    }

    /// FF1 decryption, the inverse of [`Self::encrypt`].
    #[cfg(test)]
    fn decrypt(&self, y: u64) -> u64 {
        let (u, v) = self.halves();
        let (mut a, mut b) = (y >> v, y & mask(v));
        for round in (0..ROUNDS).rev() {
            let m = if round % 2 == 0 { u } else { v };
            let modulus = 1u128 << m;
            let reduced = self.round_value(round, a) % modulus;
            let c = (u128::from(b) + modulus - reduced) % modulus;
            b = a;
            a = c as u64;
        }
        (a << v) | b
    }

    /// u and v: the bits of the halves A and B.
    fn halves(&self) -> (u32, u32) {
        let u = self.bits / 2;
        (u, self.bits - u)
    }

    /// y of a round: the first d bytes of the CBC-MAC of P ‖ Q, as a
    /// number, where Q = [0]^(15 − b) ‖ [round]¹ ‖ [half]^b.
    fn round_value(&self, round: u8, half: u64) -> u128 {
        let (_, v) = self.halves();
        // b = ⌈v/8⌉ bytes hold a half; d = 4⌈b/4⌉ + 4 bytes of output are used.
        let b = v.div_ceil(8) as usize;
        let d = 4 * b.div_ceil(4) + 4;
        let mut q = [0u8; 16];
        q[15 - b] = round;
        q[16 - b..].copy_from_slice(&half.to_be_bytes()[8 - b..]);
        let mut block = GenericArray::from(q);
        for (byte, chained) in block.iter_mut().zip(self.first_block) {
            *byte ^= chained;
        }
        self.cipher.encrypt_block(&mut block);
        block[..d]
            .iter()
            .fold(0u128, |number, &byte| (number << 8) | u128::from(byte))
    }
}

/// The lowest `bits` bits.
fn mask(bits: u32) -> u64 {
    if bits >= 64 {
        u64::MAX
    } else {
        (1 << bits) - 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fpe::ff1::{FF1, FlexibleNumeralString};
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use std::collections::HashSet;

    /// FF1 of the `bits`-bit string of `x` by the `fpe` crate, whose tests
    /// hold the samples of NIST.
    fn reference(key: &[u8; 32], bits: u32, x: u64) -> u64 {
        let numerals: Vec<u16> = (0..bits).rev().map(|i| ((x >> i) & 1) as u16).collect();
        let ff1 = FF1::<Aes256>::new(key, 2).unwrap();
        let out = ff1
            .encrypt(&[], &FlexibleNumeralString::from(numerals))
            .unwrap();
        Vec::<u16>::from(out)
            .iter()
            .fold(0, |number, &bit| (number << 1) | u64::from(bit))
    }

    #[test]
    fn test_ff1_matches_the_reference_implementation() {
        let mut rng = StdRng::seed_from_u64(20261204);
        for bits in 20..=64u32 {
            for _ in 0..20 {
                let key: [u8; 32] = rng.r#gen();
                let x = rng.r#gen::<u64>() & mask(bits);
                let permutation = Permutation::new(&key, 1 << bits);
                assert_eq!(
                    permutation.encrypt(x),
                    reference(&key, bits, x),
                    "{bits} bits"
                );
            }
        }
    }

    #[test]
    fn test_ff1_matches_the_reference_on_the_edges_of_the_domain() {
        let key = [0x5a; 32];
        for bits in [20u32, 31, 32, 33, 63, 64] {
            let permutation = Permutation::new(&key, 1 << bits);
            for x in [0, 1, mask(bits) - 1, mask(bits)] {
                assert_eq!(permutation.encrypt(x), reference(&key, bits, x));
                assert_eq!(permutation.decrypt(permutation.encrypt(x)), x);
            }
        }
    }

    #[test]
    fn test_permutation_stays_in_its_domain_and_inverts() {
        let mut rng = StdRng::seed_from_u64(7);
        for size in [
            MIN_DOMAIN,
            10u128.pow(9) - 10,
            2_147_483_648,
            10u128.pow(16),
            MAX_DOMAIN,
        ] {
            let permutation = Permutation::new(&rng.r#gen(), size);
            for _ in 0..2_000 {
                let x = (rng.r#gen::<u128>() % size) as u64;
                let y = permutation.permute(x);
                assert!(u128::from(y) < size, "{y} out of {size}");
                assert_eq!(permutation.invert(y), x);
            }
        }
    }

    #[test]
    fn test_permutation_is_a_bijection_on_the_smallest_domain() {
        let permutation = Permutation::new(&[3; 32], MIN_DOMAIN);
        let images: HashSet<u64> = (0..MIN_DOMAIN as u64)
            .map(|x| permutation.permute(x))
            .collect();
        assert_eq!(images.len() as u128, MIN_DOMAIN);
        assert!(images.iter().all(|&y| u128::from(y) < MIN_DOMAIN));
    }

    #[test]
    fn test_the_key_changes_the_permutation() {
        let one = Permutation::new(&[1; 32], 1 << 31);
        let other = Permutation::new(&[2; 32], 1 << 31);
        let differ = (0..100)
            .filter(|&x| one.permute(x) != other.permute(x))
            .count();
        assert!(differ > 95, "{differ}");
    }
}
