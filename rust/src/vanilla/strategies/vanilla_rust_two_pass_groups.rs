//! Gather the row indices of each group, then compute exact statistics per group
//! with the variance taken as the mean squared deviation from the mean.

use std::collections::HashMap;

use crate::common::{DataPoints, VanillaGroupResult};
use crate::vanilla::accumulators::GroupKey;

pub fn vanilla_rust_two_pass_groups(data: &DataPoints, _threads: usize) -> Vec<VanillaGroupResult> {
    let mut rows_by_group: HashMap<GroupKey, Vec<u32>> = HashMap::new();
    for i in 0..data.len() {
        rows_by_group
            .entry((data.grp[i], data.subgrp[i]))
            .or_default()
            .push(i as u32);
    }
    rows_by_group
        .into_iter()
        .map(|((grp, subgrp), rows)| {
            let n = rows.len() as f64;
            let mean_c = rows.iter().map(|&i| data.c[i as usize]).sum::<f64>() / n;
            let max_d = rows
                .iter()
                .map(|&i| data.d[i as usize])
                .fold(f64::NEG_INFINITY, f64::max);
            let mean_e = rows.iter().map(|&i| data.e[i as usize]).sum::<f64>() / n;
            let var = rows
                .iter()
                .map(|&i| {
                    let delta = data.e[i as usize] - mean_e;
                    delta * delta
                })
                .sum::<f64>()
                / n;
            VanillaGroupResult {
                grp,
                subgrp,
                mean_of_c: mean_c,
                max_of_d: max_d,
                var_of_e: var,
                var_of_e2: var,
            }
        })
        .collect()
}
