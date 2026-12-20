//! Where two devices that pair meet on a relay. The number of the code gives each side a seat: an
//! endpoint whose key anyone can work out, so that the new device finds the member knowing nothing
//! but the code. A seat therefore proves nothing about who sits in it. The three words of the code
//! do that, and they never take part here: from 24 bits, hashed or not, anyone could work them out.

/// The numbers that a code can have.
pub const NUMBERS: std::ops::Range<u16> = 10..100;

/// Why a relay refuses a device that comes to pair, as it says it.
pub const NOBODY: &str = "nobody waits with this code";
pub const TAKEN: &str = "someone pairs with this code already";

/// The secret keys of the two seats of a number: the member's, and the new device's.
pub fn seats(number: u16) -> [[u8; 32]; 2] {
    [
        "mylla 2026-12-20 pair seat of the member",
        "mylla 2026-12-20 pair seat of the new device",
    ]
    .map(|context| blake3::derive_key(context, &number.to_be_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Both sides and the relay work them out, each with its own version of this program.
    #[test]
    fn every_seat_is_its_own_and_stays_the_same() {
        let all: std::collections::BTreeSet<_> = NUMBERS.flat_map(seats).collect();
        assert_eq!(all.len(), 2 * NUMBERS.len());
        let [member, new] = seats(42).map(|key| blake3::hash(&key).to_hex()[..16].to_owned());
        assert_eq!(
            (member.as_str(), new.as_str()),
            ("fd189cd3148bed46", "7637c7c43dae7885")
        );
    }
}
