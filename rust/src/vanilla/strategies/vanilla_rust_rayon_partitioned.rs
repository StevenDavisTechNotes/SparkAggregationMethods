//! Per-partition hash maps built in parallel, then merged.

use std::collections::HashMap;

use rayon::prelude::*;

use crate::common::{DataPoints, TARGET_ROWS_PER_PARTITION, VanillaGroupResult};
use crate::vanilla::accumulators::{GroupKey, Sums, results_from_sums};

pub fn vanilla_rust_rayon_partitioned(data: &DataPoints, threads: usize) -> Vec<VanillaGroupResult> {
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(threads.max(1))
        .build()
        .expect("building the rayon thread pool");
    let num_partitions = data.len().div_ceil(TARGET_ROWS_PER_PARTITION);
    let merged = pool.install(|| {
        (0..num_partitions)
            .into_par_iter()
            .map(|partition| {
                let start = partition * TARGET_ROWS_PER_PARTITION;
                let end = (start + TARGET_ROWS_PER_PARTITION).min(data.len());
                let mut local: HashMap<GroupKey, Sums> = HashMap::new();
                for i in start..end {
                    local.entry((data.grp[i], data.subgrp[i])).or_default().add(data, i);
                }
                local
            })
            .reduce(HashMap::new, |mut left, right| {
                for (key, sums) in right {
                    left.entry(key).or_default().merge(&sums);
                }
                left
            })
    });
    results_from_sums(&merged)
}
