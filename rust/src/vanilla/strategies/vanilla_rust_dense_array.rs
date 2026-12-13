//! Index a dense array of sums directly by (grp, subgrp); no hashing.

use crate::common::{DataPoints, VanillaGroupResult};
use crate::vanilla::accumulators::Sums;

pub fn vanilla_rust_dense_array(data: &DataPoints, _threads: usize) -> Vec<VanillaGroupResult> {
    assert!(
        data.grp.iter().chain(&data.subgrp).all(|&v| v >= 0),
        "dense array needs non-negative group ids"
    );
    let width = data.subgrp.iter().copied().max().map_or(0, |m| m as usize + 1);
    let height = data.grp.iter().copied().max().map_or(0, |m| m as usize + 1);
    let mut slots = vec![Sums::default(); width * height];
    for i in 0..data.len() {
        slots[data.grp[i] as usize * width + data.subgrp[i] as usize].add(data, i);
    }
    slots
        .iter()
        .enumerate()
        .filter(|(_, sums)| sums.count > 0)
        .map(|(slot, sums)| sums.to_result(((slot / width) as i32, (slot % width) as i32)))
        .collect()
}
