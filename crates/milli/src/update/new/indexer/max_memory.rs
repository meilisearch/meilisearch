use std::num::NonZeroUsize;

/// The maximum memory that a particular part of the program must use.
#[derive(Clone, Copy, Debug)]
pub struct MaxMemory {
    bytes: Option<usize>,
}

impl MaxMemory {
    pub fn unlimited() -> MaxMemory {
        MaxMemory { bytes: None }
    }

    pub fn from_bytes(bytes: usize) -> MaxMemory {
        MaxMemory { bytes: Some(bytes) }
    }

    pub fn get(self) -> Option<usize> {
        self.bytes
    }

    pub fn by_thread(self, num_threads: usize) -> MaxMemoryByThread {
        let MaxMemory { bytes } = self;

        MaxMemoryByThread { bytes: bytes.map(|max_memory| max_memory / num_threads) }
    }
}

/// The maximum memory that a particular part of a program's thread must use.
#[derive(Clone, Copy, Debug)]
pub struct MaxMemoryByThread {
    bytes: Option<usize>,
}

impl MaxMemoryByThread {
    pub fn unlimited() -> MaxMemoryByThread {
        MaxMemoryByThread { bytes: None }
    }

    pub fn from_bytes(bytes: usize) -> MaxMemoryByThread {
        MaxMemoryByThread { bytes: Some(bytes) }
    }

    pub fn get(self) -> Option<usize> {
        self.bytes
    }
}

/// The maximum amount of memory that a BBuffer is allowed to use.
#[derive(Clone, Copy, Debug)]
pub struct BBufferCapacity {
    bytes: usize,
}

impl BBufferCapacity {
    pub fn from_bytes(bytes: usize) -> BBufferCapacity {
        BBufferCapacity { bytes }
    }

    pub fn by_thread(self, num_threads: NonZeroUsize) -> BBufferCapacityByThread {
        BBufferCapacityByThread { bytes: self.bytes / num_threads.get() }
    }
}

/// The maximum amount of memory each, thread-dedicated BBuffer is allowed to use.
#[derive(Clone, Copy, Debug)]
pub struct BBufferCapacityByThread {
    bytes: usize,
}

impl BBufferCapacityByThread {
    pub fn get(self) -> usize {
        self.bytes
    }
}
