//! `label_class!` declares a fieldless enum with a metric label per variant,
//! optionally grouped, plus `COUNT`, `LABELS` and `ALL` tables

#[macro_export]
macro_rules! label_class {
    ($(#[$attr:meta])* $vis:vis enum $Name:ident { $($(#[$vattr:meta])* $Variant:ident => $label:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        $(#[$attr])*
        $vis enum $Name {
            $($(#[$vattr])* $Variant),+
        }

        impl $Name {
            pub const COUNT: usize = [$($label),+].len();
            pub const LABELS: [&'static str; Self::COUNT] = [$($label),+];
            pub const ALL: [Self; Self::COUNT] = [$(Self::$Variant),+];

            pub fn index(self) -> usize {
                self as usize
            }

            pub fn label(self) -> &'static str {
                Self::LABELS[self.index()]
            }

            pub fn one_hot(self) -> [u64; Self::COUNT] {
                std::array::from_fn(|i| u64::from(i == self.index()))
            }
        }
    };
    ($(#[$attr:meta])* $vis:vis enum $Name:ident { $($(#[$vattr:meta])* $Variant:ident => ($group:literal, $label:literal)),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        $(#[$attr])*
        $vis enum $Name {
            $($(#[$vattr])* $Variant),+
        }

        impl $Name {
            pub const COUNT: usize = [$($label),+].len();
            pub const GROUPS: [&'static str; Self::COUNT] = [$($group),+];
            pub const LABELS: [&'static str; Self::COUNT] = [$($label),+];
            pub const ALL: [Self; Self::COUNT] = [$(Self::$Variant),+];

            pub fn index(self) -> usize {
                self as usize
            }

            pub fn group(self) -> &'static str {
                Self::GROUPS[self.index()]
            }

            pub fn label(self) -> &'static str {
                Self::LABELS[self.index()]
            }

            pub fn pair(self) -> [&'static str; 2] {
                [self.group(), self.label()]
            }
        }
    };
}
