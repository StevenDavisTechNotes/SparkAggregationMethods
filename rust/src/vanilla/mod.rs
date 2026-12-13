//! The vanilla challenge: group by (grp, subgrp), then mean(C), max(D) and var(E).

pub mod accumulators;
pub mod runner;
pub mod strategies {
    pub mod vanilla_rust_dense_array;
    pub mod vanilla_rust_hashmap_sums;
    pub mod vanilla_rust_rayon_partitioned;
    pub mod vanilla_rust_sort_scan;
    pub mod vanilla_rust_two_pass_groups;
    pub mod vanilla_rust_welford;
}

use crate::common::{DataPoints, VanillaGroupResult};
use strategies::vanilla_rust_dense_array::vanilla_rust_dense_array;
use strategies::vanilla_rust_hashmap_sums::vanilla_rust_hashmap_sums;
use strategies::vanilla_rust_rayon_partitioned::vanilla_rust_rayon_partitioned;
use strategies::vanilla_rust_sort_scan::vanilla_rust_sort_scan;
use strategies::vanilla_rust_two_pass_groups::vanilla_rust_two_pass_groups;
use strategies::vanilla_rust_welford::vanilla_rust_welford;

pub const LANGUAGE: &str = "rust";
pub const ENGINE: &str = "rust_native";
pub const INTERFACE: &str = "none";
pub const CHALLENGE: &str = "vanilla";
/// Matches `NumericalToleranceExpectations.SIMPLE_SUM` in the C# project.
pub const NUMERICAL_TOLERANCE: f64 = 1e-11;

pub type CalculateFn = fn(&DataPoints, usize) -> Vec<VanillaGroupResult>;

pub struct VanillaStrategy {
    pub name: &'static str,
    pub numerical_tolerance: f64,
    pub requires_gpu: bool,
    pub calculate: CalculateFn,
}

macro_rules! strategy {
    ($function:ident) => {
        VanillaStrategy {
            name: stringify!($function),
            numerical_tolerance: NUMERICAL_TOLERANCE,
            requires_gpu: false,
            calculate: $function,
        }
    };
}

pub fn registry() -> Vec<VanillaStrategy> {
    vec![
        strategy!(vanilla_rust_hashmap_sums),
        strategy!(vanilla_rust_two_pass_groups),
        strategy!(vanilla_rust_welford),
        strategy!(vanilla_rust_sort_scan),
        strategy!(vanilla_rust_dense_array),
        strategy!(vanilla_rust_rayon_partitioned),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Group (0,0): E = 1, 2, 3, 6 (mean 3, population variance 3.5); group (1,2): E = 10, 20.
    fn sample() -> DataPoints {
        DataPoints {
            grp: vec![0, 1, 0, 0, 1, 0],
            subgrp: vec![0, 2, 0, 0, 2, 0],
            c: vec![1.0, 5.0, 2.0, 3.0, 7.0, 6.0],
            d: vec![0.5, 9.0, 4.0, 1.0, 8.0, 2.0],
            e: vec![1.0, 10.0, 2.0, 3.0, 20.0, 6.0],
        }
    }

    fn sorted(mut rows: Vec<VanillaGroupResult>) -> Vec<VanillaGroupResult> {
        rows.sort_by_key(|r| (r.grp, r.subgrp));
        rows
    }

    #[test]
    fn strategies_match_hand_computed_values() {
        for strategy in registry() {
            let rows = sorted((strategy.calculate)(&sample(), 2));
            assert_eq!(rows.len(), 2, "{}", strategy.name);
            let first = &rows[0];
            assert_eq!((first.grp, first.subgrp), (0, 0), "{}", strategy.name);
            assert!((first.mean_of_c - 3.0).abs() < 1e-12, "{}", strategy.name);
            assert_eq!(first.max_of_d, 4.0, "{}", strategy.name);
            assert!((first.var_of_e - 3.5).abs() < 1e-12, "{}", strategy.name);
            let second = &rows[1];
            assert_eq!((second.grp, second.subgrp), (1, 2), "{}", strategy.name);
            assert!((second.var_of_e - 25.0).abs() < 1e-12, "{}", strategy.name);
            assert_eq!(second.max_of_d, 9.0, "{}", strategy.name);
        }
    }

    #[test]
    fn strategy_names_are_the_function_names() {
        let names: Vec<_> = registry().iter().map(|s| s.name).collect();
        assert_eq!(names.len(), 6);
        assert!(names.iter().all(|n| n.starts_with("vanilla_rust_")));
    }
}
