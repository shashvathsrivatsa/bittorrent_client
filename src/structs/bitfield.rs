use crate::*;

// ——— Bitfield Ops ———————————————————————————————————————————————————————————————————————————————————————————————————

pub struct Bitfield {
    pub bitfield: Vec<u8>,
}

impl Deref for Bitfield {
    type Target = Vec<u8>;
    fn deref(&self) -> &Self::Target {
        &self.bitfield
    }
}

impl Bitfield {

    // Setters
    pub fn one(&mut self, idx: usize) {
        let byte_idx = idx / 8;
        let bit_idx = 7 - idx % 8;
        self.bitfield[byte_idx] |= 1 << bit_idx;
    }

    pub fn zero(&mut self, idx: usize) {
        let byte_idx = idx / 8;
        let bit_idx = 7 - idx % 8;
        self.bitfield[byte_idx] |= 0 << bit_idx;
    }

    pub fn merge(&mut self, other: &[u8]) {
        if self.len() != other.len() { panic!("Cannot mask bitfield"); }
        for bit_idx in 0..self.len() {
            self.bitfield[bit_idx] |= other[bit_idx];
        }
    }

    // Getters
    pub fn get(&self, piece_idx: usize) -> u8 {
        let byte_idx = piece_idx / 8;
        let bit_idx = 7 - piece_idx % 8;
        let byte = self.bitfield[byte_idx];
        let bit = (byte & (1 << (7 - bit_idx))) >> (7 - bit_idx);
        bit
    }

    pub fn total(&self) -> usize {
        self.bitfield.iter().map(|byte| byte.count_ones() as usize).sum()
    }
}

