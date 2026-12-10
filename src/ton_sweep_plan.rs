use std::sync::Arc;

use crate::db_models::OrderRow;
use crate::wallet_pool::WalletSlot;

pub fn reserve_donors(
    donors: &[Arc<WalletSlot>],
    mut deficit: i64,
    min_sweep: i64,
    gas_buf: i64,
) -> Vec<(Arc<WalletSlot>, i64)> {
    let mut out = Vec::new();
    for donor in donors {
        if deficit <= 0 {
            break;
        }
        let avail = donor.spendable_nano() - gas_buf;
        if avail < min_sweep {
            continue;
        }
        let take = avail.min(deficit);
        if donor.try_reserve(take + gas_buf) {
            out.push((donor.clone(), take));
            deficit -= take;
        }
    }
    if deficit > 0 {
        for (d, amt) in out {
            d.release(amt + gas_buf);
        }
        return Vec::new();
    }
    out
}

/// Selects up to `max_orders` pending orders whose total cost fits within `budget_nano`.
#[must_use]
pub fn select_wave(pending: &[OrderRow], max_orders: usize, budget_nano: i64) -> Vec<OrderRow> {
    let mut wave = Vec::new();
    let mut running = 0_i64;
    for order in pending {
        if wave.len() >= max_orders {
            break;
        }
        let cost = order.item_price_nano + order.gas_fee_nano;
        if running + cost <= budget_nano {
            running += cost;
            wave.push(order.clone());
        }
    }
    wave
}
