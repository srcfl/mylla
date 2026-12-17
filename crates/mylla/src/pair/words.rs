//! The words of pairing codes: 256 plain English words, each one byte. Three of them make the
//! secret part of a code (24 bits). Sorted, so that a word is found by a binary search, and the
//! order is part of the protocol: both sides have to read a code as the same number.

pub const WORDS: [&str; 256] = [
    "acorn", "actor", "agent", "album", "alley", "amber", "angle", "ankle", "apple", "apron",
    "arena", "arrow", "aspen", "atlas", "attic", "autumn", "avenue", "badge", "bagel", "baker",
    "bamboo", "banjo", "barley", "barrel", "basket", "beach", "beacon", "beaver", "berry",
    "bicycle", "birch", "biscuit", "blanket", "blossom", "bonnet", "border", "bottle", "bounty",
    "bracket", "branch", "bread", "breeze", "brick", "bridge", "bronze", "brook", "bucket",
    "buffalo", "bundle", "butter", "button", "cabin", "cactus", "camel", "camera", "candle",
    "canoe", "canyon", "carbon", "carpet", "carrot", "castle", "cattle", "cedar", "cellar",
    "cement", "cherry", "chimney", "cinema", "circle", "citrus", "clover", "cobalt", "coffee",
    "comet", "compass", "copper", "coral", "cotton", "cousin", "coyote", "cradle", "crater",
    "crayon", "cricket", "crystal", "cushion", "dancer", "delta", "desert", "diamond", "dinner",
    "dolphin", "donkey", "dragon", "drawer", "dream", "eagle", "easel", "echo", "elbow", "ember",
    "engine", "falcon", "feather", "fence", "fern", "ferry", "fiddle", "finch", "flannel", "flute",
    "forest", "fossil", "fountain", "fox", "galaxy", "garden", "garlic", "gazelle", "ginger",
    "glacier", "globe", "goblet", "gopher", "granite", "gravel", "guitar", "hammer", "harbor",
    "harvest", "hazel", "helmet", "hickory", "honey", "hornet", "husky", "igloo", "island",
    "ivory", "jacket", "jaguar", "jasmine", "jelly", "jungle", "kayak", "kernel", "kettle",
    "kitten", "ladder", "lagoon", "lantern", "laurel", "lemon", "lentil", "letter", "lily",
    "linen", "lizard", "lobster", "locket", "magnet", "mango", "maple", "marble", "meadow",
    "melon", "meteor", "mitten", "monkey", "mosaic", "muffin", "mustard", "napkin", "nectar",
    "needle", "nickel", "noodle", "nutmeg", "oasis", "ocean", "olive", "onion", "orange",
    "orchard", "otter", "oyster", "paddle", "palace", "panda", "parrot", "pastry", "peach",
    "pebble", "pencil", "pepper", "pillow", "pilot", "planet", "plaster", "pocket", "poppy",
    "potato", "pretzel", "puffin", "pumpkin", "puppet", "quartz", "quiver", "rabbit", "radish",
    "raven", "ribbon", "river", "rocket", "saddle", "salmon", "sandal", "satin", "sawdust",
    "scarf", "shadow", "shovel", "silver", "sketch", "spider", "spruce", "squirrel", "stable",
    "statue", "summit", "sunset", "tablet", "teapot", "thimble", "thunder", "tiger", "timber",
    "toffee", "tomato", "trumpet", "tulip", "tunnel", "turtle", "umbrella", "valley", "velvet",
    "violin", "walnut", "walrus", "willow", "window", "winter", "wizard", "yogurt", "zebra",
];

/// The byte that a word stands for.
pub fn index(word: &str) -> Option<u8> {
    WORDS.binary_search(&word).ok().map(|i| i as u8)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_words_are_distinct_sorted_and_plain() {
        assert!(WORDS.windows(2).all(|w| w[0] < w[1]));
        assert!(
            WORDS
                .iter()
                .all(|w| w.len() >= 3 && w.bytes().all(|b| b.is_ascii_lowercase()))
        );
        for (i, word) in WORDS.iter().enumerate() {
            assert_eq!(index(word), Some(i as u8));
        }
        assert_eq!(index("nothing"), None);
    }
}
