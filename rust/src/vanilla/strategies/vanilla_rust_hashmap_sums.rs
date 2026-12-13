//! One pass into a hash map of running sums.

use std::collections::HashMap;

use crate::common::{DataPoints, VanillaGroupResult};
use crate::vanilla::accumulators::{GroupKey, Sums, results_from_sums};

pub fn vanilla_rust_hashmap_sums(data: &DataPoints, _threads: usize) -> Vec<VanillaGroupResult> {
    let mut groups: HashMap<GroupKey, Sums> = HashMap::new();
    for i in 0..data.len() {
        groups.entry((data.grp[i], data.subgrp[i])).or_default().add(data, i);
    }
    results_from_sums(&groups)
}
