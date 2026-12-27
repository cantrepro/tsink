//! Exact accumulation for floating-point sums and means. Round only after
//! cancellation and, for a mean, division by the sample count.

const FRACTION_BITS: usize = f64::MANTISSA_DIGITS as usize - 1;
const HIDDEN: u64 = 1 << FRACTION_BITS;

// In units of the smallest subnormal (2^-1074), every finite f64 is an
// integer of at most 2098 bits. A u64 sample count adds at most 64 bits.
// A signed i128 digit can accumulate u64::MAX contributions of 63 bits
// each, including the carry from the preceding digit.
const WIDTH: usize = 63;
const MASK: i128 = (1 << WIDTH) - 1;
const LEN: usize = (2098usize + 64 + 1).div_ceil(WIDTH);
type Digits = [i128; LEN];

pub(super) enum FloatSum {
    Pair([f64; 2]),
    // In units of 2^-1074, the total is sum * 2^(slot * WIDTH).
    Small { slot: usize, sum: i128 },
    Wide(Box<Digits>),
    NonFinite(f64),
}

impl Default for FloatSum {
    fn default() -> Self {
        // Negative zero is an additive identity even for a single -0.0.
        Self::Pair([-0.0; 2])
    }
}

impl FloatSum {
    pub(super) fn add(&mut self, x: f64, count: u64) {
        if let Self::Pair(pair) = self {
            // A pair needs only addition or midpoint. Defer exact accumulation
            // until we know the window contains a third sample.
            if count <= 2 {
                pair[count as usize - 1] = x;
                return;
            }
            let [a, b] = *pair;
            if a == 0.0 && b == 0.0 && x == 0.0 {
                // Keep the sign of an all-negative-zero window.
                *pair = [a + b, x];
                return;
            }
            *self = Self::Small { slot: 0, sum: 0 };
            self.add_term(a);
            self.add_term(b);
        }
        self.add_term(x);
    }

    fn add_term(&mut self, x: f64) {
        match self {
            Self::NonFinite(value) => *value += x,
            _ if !x.is_finite() => *self = Self::NonFinite(x),
            _ if x == 0.0 => {}
            Self::Small { slot: base, sum } => {
                // Similar magnitudes share one scale. Only allocate when
                // the scale changes or the signed total outgrows i128.
                let (slot, term) = split(x);
                if *sum == 0 {
                    *base = slot;
                }
                if slot == *base {
                    if let Some(next) = sum.checked_add(term) {
                        *sum = next;
                        return;
                    }
                }
                let mut digits = Box::new([0; LEN]);
                accumulate(&mut digits, *base, *sum);
                accumulate(&mut digits, slot, term);
                *self = Self::Wide(digits);
            }
            Self::Wide(digits) => {
                let (slot, term) = split(x);
                accumulate(digits, slot, term);
            }
            Self::Pair(_) => unreachable!("initial pair must be unpacked first"),
        }
    }

    /// Use a divisor of one for a sum and the non-NaN count for a mean.
    pub(super) fn finish(self, divisor: u64) -> f64 {
        let (negative, bits) = match self {
            Self::Pair([a, b]) if divisor == 1 => return a + b,
            Self::Pair([a, b]) => return a.midpoint(b),
            Self::NonFinite(x) => return x,
            Self::Small { slot, sum } => {
                let magnitude = sum.unsigned_abs();
                let bits = divide(divisor, slot, |i| if i == slot { magnitude } else { 0 });
                (sum < 0, bits)
            }
            Self::Wide(mut digits) => {
                normalize(&mut digits);
                let neg = digits[LEN - 1] < 0;
                if neg {
                    for d in digits.iter_mut() {
                        *d = -*d;
                    }
                    normalize(&mut digits);
                }
                (neg, divide(divisor, LEN - 1, |i| digits[i] as u128))
            }
        };
        // A finite sum can exceed the largest exponent. Clamp after rounding
        // so the excess bits cannot spill into the NaN payload or sign bit.
        f64::from_bits((u64::from(negative) << 63) | bits.min(f64::INFINITY.to_bits()))
    }
}

fn split(x: f64) -> (usize, i128) {
    let bits = x.to_bits();
    let exponent = ((bits >> FRACTION_BITS) & 0x7ff) as usize;
    let mut mantissa = bits & (HIDDEN - 1);
    if exponent != 0 {
        mantissa |= HIDDEN;
    }
    // Subnormals and the smallest normals start at the same position.
    let shift = exponent.saturating_sub(1);
    let slot = shift / WIDTH;
    let term = i128::from(mantissa) << (shift % WIDTH);
    let sign = if x.is_sign_negative() { -1 } else { 1 };
    (slot, sign * term)
}

fn accumulate(digits: &mut Digits, slot: usize, term: i128) {
    digits[slot] += term & MASK;
    digits[slot + 1] += term >> WIDTH;
}

fn normalize(digits: &mut Digits) {
    for i in 0..digits.len() - 1 {
        digits[i + 1] += digits[i] >> WIDTH;
        digits[i] &= MASK;
    }
}

// Long division in base 2^63. Only the leading word may use the full
// u128, since the first remainder is zero. Once we have the significand
// and a rounding bit, lower words only affect whether a tie is exact.
fn divide(count: u64, top: usize, word: impl Fn(usize) -> u128) -> u64 {
    let divisor = u128::from(count);
    let mut quotient = 0u128;
    let mut remainder = 0u128;
    for i in (0..=top).rev() {
        let digit = word(i);
        let numerator = (remainder << WIDTH) | digit;
        if numerator == 0 && quotient == 0 {
            continue;
        }
        quotient = (quotient << WIDTH) | (numerator / divisor);
        remainder = numerator % divisor;
        if quotient >= u128::from(2 * HIDDEN) {
            let discard = quotient.ilog2() as usize - FRACTION_BITS;
            let high = (quotient >> discard) as u64;
            let low = quotient & ((1 << discard) - 1);
            let half = 1 << (discard - 1);
            let round_up = low > half
                || (low == half
                    && (high & 1 != 0 || remainder != 0 || (0..i).any(|k| word(k) != 0)));
            let shift = i * WIDTH + discard;
            // The hidden bit contributes one to the biased exponent.
            return ((shift as u64) << FRACTION_BITS) + high + u64::from(round_up);
        }
    }
    // Subnormals and the lowest normal bin share a spacing of 2^-1074.
    let round_up = 2 * remainder > divisor || (2 * remainder == divisor && quotient & 1 != 0);
    quotient as u64 + u64::from(round_up)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mean(values: &[f64]) -> f64 {
        let mut sum = FloatSum::default();
        for (i, &x) in values.iter().enumerate() {
            sum.add(x, i as u64 + 1);
        }
        sum.finish(values.len() as u64)
    }

    #[test]
    fn rounds_ties_to_even_and_retains_the_smallest_remainder() {
        let above = 2.0f64.next_up();
        let tiny = f64::from_bits(1);
        assert_eq!(mean(&[2.0, above, 0.0, 0.0]), 1.0);
        assert_eq!(mean(&[2.0, above, tiny, 0.0]), 1.0f64.next_up());
        assert_eq!(mean(&[-2.0, -above, -tiny, 0.0]), -1.0f64.next_up());
        assert_eq!(mean(&[f64::MAX, 2.0 * tiny, -f64::MAX, 0.0]), 0.0);
        assert_eq!(mean(&[f64::MAX, 6.0 * tiny, -f64::MAX, 0.0]), 2.0 * tiny);
        assert_eq!(
            mean(&[f64::MAX, f64::MAX, f64::NEG_INFINITY]),
            f64::NEG_INFINITY
        );
    }

    #[test]
    fn exact_at_the_signed_accumulator_limit_and_after_promotion() {
        // A mantissa of 2^52 shifted left 62 places reaches 2^127
        // after 8192 additions. Only the negative total fits in i128.
        let value = f64::from_bits((16 * WIDTH as u64) << FRACTION_BITS);
        for x in [value, -value] {
            let mut samples = vec![x; 8192];
            assert_eq!(mean(&samples), x);
            samples.push(x);
            assert_eq!(mean(&samples), x);
            samples.extend(std::iter::repeat_n(-x, 8193));
            samples.push(1.0);
            assert_eq!(mean(&samples), 1.0 / 16387.0);
        }
    }

    #[test]
    fn full_count_fits_even_at_the_largest_exponent() {
        let mut sum = FloatSum::default();
        sum.add(1.0, 1);
        sum.add(0.0, 2);
        sum.add(0.0, 3);
        // The remaining samples are zero. Converting this count directly to
        // f64 would round the divisor down to 2^53.
        assert_eq!(
            sum.finish((1 << 53) + 1),
            (1.0 / (2 * HIDDEN) as f64).next_down()
        );

        for x in [f64::MAX, -f64::MAX, f64::from_bits(1), -1.0] {
            let mut digits = Box::new([0; LEN]);
            let (slot, term) = split(x);
            accumulate(&mut digits, slot, term);
            for digit in digits.iter_mut() {
                *digit *= i128::from(u64::MAX);
            }
            let sum = FloatSum::Wide(digits);
            assert_eq!(sum.finish(u64::MAX), x);
        }
    }
}
