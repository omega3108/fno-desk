use chrono::NaiveDate;

use crate::models::OptionType;

pub fn compute_dte(expiry_yyyy_mm_dd: &str, today: NaiveDate) -> i64 {
    NaiveDate::parse_from_str(expiry_yyyy_mm_dd.trim(), "%Y-%m-%d")
        .map(|exp| (exp - today).num_days().max(0))
        .unwrap_or(7)
}

pub fn format_step_label(step: i32) -> String {
    if step == 0 {
        "ATM".into()
    } else if step > 0 {
        format!("ATM + {step}")
    } else {
        format!("ATM - {}", -step)
    }
}

/// Select option strike using an explicit signed ATM step offset (+N = higher strike, -N = lower strike)
/// consistently for both Calls and Puts.
pub fn select_strike_signed(spot: f64, strike_step: f64, step_offset: i32) -> f64 {
    let step = if strike_step > 0.0 { strike_step } else { 10.0 };
    let atm = (spot / step).round() * step;
    let strike = (atm + (step_offset as f64) * step).max(step);
    (strike * 100.0).round() / 100.0
}

fn closest_strike_index(spot: f64, available_strikes: &[f64]) -> usize {
    let mut best_idx = 0usize;
    let mut best_diff = f64::INFINITY;
    for (i, &k) in available_strikes.iter().enumerate() {
        let d = (k - spot).abs();
        if d < best_diff {
            best_diff = d;
            best_idx = i;
        }
    }
    best_idx
}

/// Select a real NSE option strike using a signed ATM step offset (+N = higher, -N = lower).
pub fn select_strike_signed_from_list(
    spot: f64,
    available_strikes: &[f64],
    fallback_step: f64,
    step_offset: i32,
) -> f64 {
    if available_strikes.is_empty() {
        return select_strike_signed(spot, fallback_step, step_offset);
    }
    let best_idx = closest_strike_index(spot, available_strikes);
    let raw_idx = (best_idx as isize) + (step_offset as isize);
    let clamped = raw_idx.clamp(0, (available_strikes.len() as isize) - 1) as usize;
    available_strikes[clamped]
}

/// Build the signed ATM ±N strike ladder (default -10..=+10) from real NSE strikes or fallback steps.
pub fn build_signed_strike_ladder(
    spot: f64,
    available_strikes: &[f64],
    fallback_step: f64,
    max_steps: i32,
) -> Vec<(i32, f64)> {
    let max_s = max_steps.clamp(1, 10);
    let mut ladder = Vec::with_capacity((max_s * 2 + 1) as usize);
    if available_strikes.is_empty() {
        let mut last_k = -1.0_f64;
        for step in -max_s..=max_s {
            let k = select_strike_signed(spot, fallback_step, step);
            if k > 0.0 && (k - last_k).abs() >= 0.01 {
                ladder.push((step, k));
                last_k = k;
            }
        }
        return ladder;
    }

    let best_idx = closest_strike_index(spot, available_strikes);
    for step in -max_s..=max_s {
        let idx = (best_idx as isize) + (step as isize);
        if idx >= 0 && (idx as usize) < available_strikes.len() {
            ladder.push((step, available_strikes[idx as usize]));
        }
    }
    ladder
}

/// Select option strike around current price. Positive `offset_steps` moves safer away from price; negative moves closer.
#[allow(dead_code)]
pub fn select_strike(
    spot: f64,
    strike_step: f64,
    option_type: OptionType,
    offset_steps: i32,
) -> f64 {
    let signed = match option_type {
        OptionType::CE => offset_steps,
        OptionType::PE => -offset_steps,
    };
    select_strike_signed(spot, strike_step, signed)
}

/// Select a real NSE option strike from the synced contract master list when available.
#[allow(dead_code)]
pub fn select_strike_from_list(
    spot: f64,
    available_strikes: &[f64],
    fallback_step: f64,
    option_type: OptionType,
    offset_steps: i32,
) -> f64 {
    let signed = match option_type {
        OptionType::CE => offset_steps,
        OptionType::PE => -offset_steps,
    };
    select_strike_signed_from_list(spot, available_strikes, fallback_step, signed)
}

pub fn format_strike(strike: f64) -> String {
    if (strike - strike.round()).abs() < 0.01 {
        format!("{:.0}", strike.round())
    } else {
        format!("{strike:.1}")
    }
}

pub fn format_nfo_symbol(
    underlying: &str,
    expiry_yyyy_mm_dd: &str,
    strike: f64,
    opt_type: OptionType,
) -> String {
    let exp_tag = NaiveDate::parse_from_str(expiry_yyyy_mm_dd.trim(), "%Y-%m-%d")
        .map(|d| d.format("%y%b").to_string().to_uppercase())
        .unwrap_or_else(|_| "EXP".into());
    format!("{underlying}{exp_tag}{}{}", format_strike(strike), opt_type)
}

fn norm_cdf(x: f64) -> f64 {
    let sign = if x < 0.0 { -1.0 } else { 1.0 };
    let z = x.abs() / std::f64::consts::SQRT_2;
    let t = 1.0 / (1.0 + 0.3275911 * z);
    let y = 1.0
        - (((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736) * t
            + 0.254829592)
            * t
            * (-z * z).exp();
    0.5 * (1.0 + sign * y)
}

/// Fair option premium estimator (annualized volatility + 7% India rate).
pub fn estimate_option_premium(
    spot: f64,
    strike: f64,
    dte_days: f64,
    iv: f64,
    opt_type: OptionType,
) -> f64 {
    if spot <= 0.0 || strike <= 0.0 {
        return 0.05;
    }
    let t = (dte_days.max(0.25)) / 365.0;
    let sigma = iv.clamp(0.08, 1.5);
    let r = 0.07;
    let vol_sqrt_t = sigma * t.sqrt();
    let d1 = ((spot / strike).ln() + (r + 0.5 * sigma * sigma) * t) / vol_sqrt_t;
    let d2 = d1 - vol_sqrt_t;
    let disc = (-r * t).exp();
    let price = match opt_type {
        OptionType::CE => spot * norm_cdf(d1) - strike * disc * norm_cdf(d2),
        OptionType::PE => strike * disc * norm_cdf(-d2) - spot * norm_cdf(-d1),
    };
    ((price.max(0.5)) * 20.0).round() / 20.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strike_selection_from_list_and_dte_resolution() {
        assert_eq!(select_strike(1863.0, 20.0, OptionType::CE, 0), 1860.0);
        assert_eq!(select_strike(1863.0, 20.0, OptionType::CE, 2), 1900.0);
        assert_eq!(select_strike(1863.0, 20.0, OptionType::PE, 2), 1820.0);
        assert_eq!(select_strike(1863.0, 20.0, OptionType::CE, -1), 1840.0);

        let strikes = vec![1060.0, 1070.0, 1080.0, 1090.0, 1100.0];
        assert_eq!(
            select_strike_from_list(1078.0, &strikes, 10.0, OptionType::CE, 1),
            1090.0
        );
        assert_eq!(
            select_strike_from_list(1078.0, &strikes, 10.0, OptionType::PE, 1),
            1070.0
        );

        let today = NaiveDate::from_ymd_opt(2026, 12, 17).unwrap();
        assert_eq!(compute_dte("2026-12-29", today), 12);
        assert_eq!(compute_dte("2026-12-10", today), 0);
    }

    #[test]
    fn signed_strike_ladder_covers_atm_plus_minus_10() {
        assert_eq!(format_step_label(0), "ATM");
        assert_eq!(format_step_label(4), "ATM + 4");
        assert_eq!(format_step_label(-7), "ATM - 7");

        assert_eq!(select_strike_signed(1863.0, 20.0, 10), 2060.0);
        assert_eq!(select_strike_signed(1863.0, 20.0, -10), 1660.0);

        let ladder = build_signed_strike_ladder(1863.0, &[], 20.0, 10);
        assert_eq!(ladder.len(), 21);
        assert_eq!(ladder.first().copied(), Some((-10, 1660.0)));
        assert_eq!(ladder[10], (0, 1860.0));
        assert_eq!(ladder.last().copied(), Some((10, 2060.0)));
    }
}
