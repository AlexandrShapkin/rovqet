//! Predeclared generator schedule-validity guard.
//!
//! The same thresholds are mirrored in the Python Core runner and tested there. A
//! pressure observation is kept separate from schedule validity: a run can have an
//! accepted schedule and still expose broker/client pressure, or vice versa.
#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};

pub const MIN_RATE_NUMERATOR: u64 = 98;
pub const MIN_RATE_DENOMINATOR: u64 = 100;
pub const LATENESS_FLOOR_NS: u64 = 5_000_000;
pub const LATENESS_WINDOW_NUMERATOR: u64 = 10;
pub const LATENESS_WINDOW_DENOMINATOR: u64 = 100;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GenerationValidity {
    pub requested_rate: u64,
    pub measured_offers: u64,
    pub first_measured_offer_ns: Option<u64>,
    pub last_measured_offer_ns: Option<u64>,
    pub offer_span_secs: Option<f64>,
    pub actual_offered_per_sec: Option<f64>,
    pub min_offered_rate_ratio: f64,
    pub max_offer_lateness_ns: u64,
    pub max_lateness_offer_id: Option<u64>,
    pub lateness_threshold_ns: u64,
    pub late_offers: u64,
    pub schedule_valid: bool,
    pub pressure_observed: bool,
    pub pressure_reasons: Vec<String>,
    pub validity_reasons: Vec<String>,
    pub valid: bool,
}

pub fn evaluate(
    requested_rate: u64,
    steady_secs: f64,
    measured_offers: u64,
    first_measured_offer_ns: Option<u64>,
    last_measured_offer_ns: Option<u64>,
    max_offer_lateness_ns: u64,
    max_lateness_offer_id: Option<u64>,
    late_offers: u64,
    pressure_reasons: Vec<String>,
    allow_pressure: bool,
) -> GenerationValidity {
    let span_ns = match (first_measured_offer_ns, last_measured_offer_ns) {
        (Some(first), Some(last)) if last > first => Some(last - first),
        _ => None,
    };
    let span_secs = span_ns.map(|span| span as f64 / 1e9);
    let actual = span_ns.and_then(|span| {
        (measured_offers > 1).then(|| (measured_offers - 1) as f64 * 1e9 / span as f64)
    });
    let min_ratio = MIN_RATE_NUMERATOR as f64 / MIN_RATE_DENOMINATOR as f64;
    let lateness_threshold = LATENESS_FLOOR_NS.max(
        (steady_secs * 1e9 * LATENESS_WINDOW_NUMERATOR as f64 / LATENESS_WINDOW_DENOMINATOR as f64)
            as u64,
    );
    let mut reasons = Vec::new();
    if requested_rate == 0 {
        reasons.push("requested rate is zero; no sustained schedule".into());
    }
    if measured_offers < 2 || actual.is_none() {
        reasons.push("fewer than two measured offers; actual rate unavailable".into());
    } else if actual.unwrap() < requested_rate as f64 * min_ratio {
        reasons.push(format!(
            "actual measured offer rate {:.3}/s is below {}% of requested {}/s",
            actual.unwrap(),
            MIN_RATE_NUMERATOR,
            requested_rate
        ));
    }
    if max_offer_lateness_ns > lateness_threshold {
        reasons.push(format!(
            "max measured offer lateness {} ns exceeds threshold {} ns",
            max_offer_lateness_ns, lateness_threshold
        ));
    }
    let schedule_valid = reasons.is_empty();
    let pressure_observed = !pressure_reasons.is_empty();
    if pressure_observed {
        reasons.extend(pressure_reasons.iter().cloned());
    }
    let valid = schedule_valid && (allow_pressure || !pressure_observed);
    GenerationValidity {
        requested_rate,
        measured_offers,
        first_measured_offer_ns,
        last_measured_offer_ns,
        offer_span_secs: span_secs,
        actual_offered_per_sec: actual,
        min_offered_rate_ratio: min_ratio,
        max_offer_lateness_ns,
        max_lateness_offer_id,
        lateness_threshold_ns: lateness_threshold,
        late_offers,
        schedule_valid,
        pressure_observed,
        pressure_reasons,
        validity_reasons: reasons,
        valid,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_thresholds_are_reported() {
        let valid = evaluate(
            1000,
            25.0,
            24900,
            Some(0),
            Some(24_900_000_000),
            100_000_000,
            Some(7),
            1,
            vec![],
            false,
        );
        assert!(valid.schedule_valid, "{:?}", valid);
        assert_eq!(valid.lateness_threshold_ns, 2_500_000_000);
        assert!((valid.actual_offered_per_sec.unwrap() - 1000.0).abs() < 0.1);
        assert!(valid.valid);
    }

    #[test]
    fn low_rate_and_lateness_are_separate_rejections() {
        let low = evaluate(
            1000,
            25.0,
            24000,
            Some(0),
            Some(25_000_000_000),
            0,
            None,
            0,
            vec![],
            false,
        );
        assert!(!low.schedule_valid);
        assert!(
            low.validity_reasons
                .iter()
                .any(|reason| reason.contains("below 98%"))
        );

        let late = evaluate(
            1000,
            25.0,
            24900,
            Some(0),
            Some(24_900_000_000),
            2_500_000_001,
            Some(42),
            1,
            vec![],
            false,
        );
        assert!(!late.schedule_valid);
        assert_eq!(late.max_lateness_offer_id, Some(42));
        assert!(
            late.validity_reasons
                .iter()
                .any(|reason| reason.contains("exceeds threshold"))
        );
    }

    #[test]
    fn pressure_is_kept_separate_from_schedule_validity() {
        let pressure = evaluate(
            500,
            25.0,
            12400,
            Some(0),
            Some(24_800_000_000),
            1_000_000,
            None,
            0,
            vec!["missing measured copy".into()],
            false,
        );
        assert!(pressure.schedule_valid);
        assert!(pressure.pressure_observed);
        assert!(!pressure.valid);
        assert!(
            pressure
                .pressure_reasons
                .contains(&"missing measured copy".into())
        );

        let allowed = evaluate(
            500,
            25.0,
            12400,
            Some(0),
            Some(24_800_000_000),
            1_000_000,
            None,
            0,
            vec!["pressure profile".into()],
            true,
        );
        assert!(allowed.valid);
    }
}
