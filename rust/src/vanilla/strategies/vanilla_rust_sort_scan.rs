//! Sort row indices by group, then close each run of equal keys in one scan.

use crate::common::{DataPoints, VanillaGroupResult};
use crate::vanilla::accumulators::Sums;

pub fn vanilla_rust_sort_scan(data: &DataPoints, _threads: usize) -> Vec<VanillaGroupResult> {
    let mut order: Vec<u32> = (0..data.len() as u32).collect();
    order.sort_unstable_by_key(|&i| (data.grp[i as usize], data.subgrp[i as usize]));

    let mut results = Vec::new();
    let mut start = 0;
    while start < order.len() {
        let first = order[start] as usize;
        let key = (data.grp[first], data.subgrp[first]);
        let mut sums = Sums::default();
        let mut end = start;
        while end < order.len() {
            let i = order[end] as usize;
            if (data.grp[i], data.subgrp[i]) != key {
                break;
            }
            sums.add(data, i);
            end += 1;
        }
        results.push(sums.to_result(key));
        start = end;
    }
    results
}
