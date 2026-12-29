const MAX_LENGTH: usize = 12;

/// A string up to 12 bytes in length, stored inline.
#[derive(Default, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct MiniString {
    length: u8,
    data: [u8; MAX_LENGTH],
}

impl MiniString {
    pub fn new(s: &[u8]) -> Option<MiniString> {
        if s.len() > MAX_LENGTH {
            None
        } else {
            let mut data: [u8; _] = Default::default();
            data[..s.len()].copy_from_slice(s);
            Some(MiniString { length: s.len() as u8, data })
        }
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.data[..self.length as usize]
    }
}

impl AsRef<[u8]> for MiniString {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl std::hash::Hash for MiniString {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.as_bytes().hash(state);
    }
}
