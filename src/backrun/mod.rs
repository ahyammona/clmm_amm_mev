//! Cross-pool arb monitor: Raydium AMM v4 <-> Raydium CLMM
//!
//! Price derivation (both pools):
//!   Price is derived from pre/post token balance deltas on each transaction.
//!   The non-WSOL mint with the largest delta = the traded token.
//!   Price = |Δ wSOL| / |Δ token|  (SOL lamports per token unit)

use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};
use crate::ParsedConfirmedTransactionWithStatusMeta;
use crate::processor::types::DecodedInstruction;

const WSOL_MINT: &str        = "So11111111111111111111111111111111111111112";
const MIN_SOL_LAMPORTS: u64  = 100_000_000;   // 0.1 SOL minimum trade size
const MIN_NET_SPREAD_BPS: u64 = 10;            // 0.10% minimum net profit (lowered from 50)
const ROUND_TRIP_FEE_BPS: u64 = 50;            // AMM 0.25% + CLMM up to 0.25% round-trip
const GAS_LAMPORTS: u64      = 5_000_000;      // ~0.005 SOL for two transactions
// Cap our backrun size at 1 SOL — we don't copy the victim's volume for estimation
const MAX_BACKRUN_SOL: u64   = 1_000_000_000;  // 1 SOL
// Reject spreads above this: a 5%+ gap between AMM and CLMM on the same asset is
// almost certainly a stale price or a bad balance delta, not a real arb.
const MAX_SANE_SPREAD_BPS: u128 = 500;
// Price entries older than this are stale — skip them in check_arb
const PRICE_TTL_MS: u128     = 800;            // ~2 slots

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

#[derive(Debug, Clone)]
struct DexPrice {
    price_scaled: u128,        // SOL lamports per token unit ×1e9
    price_sol: f64,
    dex: &'static str,
    timestamp_ms: u128,
}

pub struct CrossDexDetector {
    prices: HashMap<String, [Option<DexPrice>; 2]>,
    focus_mints: HashSet<String>,
}

const AMM:  usize = 0;
const CLMM: usize = 1;

impl CrossDexDetector {
    pub fn new() -> Self {
        Self { prices: HashMap::new(), focus_mints: HashSet::new() }
    }

    pub fn new_with_focus(mints: &[&str]) -> Self {
        let focus_mints = mints.iter().map(|s| s.to_string()).collect();
        log::info!("CrossDexDetector Mev Backrunning Farmer On Raydium Clmm & Raydium AMM");
        Self { prices: HashMap::new(), focus_mints }
    }

    fn is_focused(&self, mint: &str) -> bool {
        self.focus_mints.is_empty() || self.focus_mints.contains(mint)
    }

    pub fn process(&mut self, txn: &ParsedConfirmedTransactionWithStatusMeta) {
        let ixs: Vec<&DecodedInstruction> = txn.transaction.message.instructions.iter()
            .chain(txn.meta.inner_instructions.iter())
            .collect();

        for ix in &ixs {
            match ix.dex.as_str() {
                "RaydiumAMM"  => self.handle_amm(ix, txn),
                "RaydiumCLMM" => self.handle_clmm(ix, txn),
                _ => {}
            }
        }
    }

    // ─── Raydium AMM ──────────────────────────────────────────────────────────
    //
    // FIX: The IDL decoder runs instruction variant names through inflector's
    // `.to_camel_case()`, which lowercases the first letter. The real decoded
    // names on the wire are:
    //   "swapBaseIn"   (discm 9)
    //   "swapBaseOut"  (discm 11)
    //   "swapBaseIn2"  (discm 16)   ← NEW pool variant, no Serum dependency
    //   "swapBaseOut2" (discm 17)   ← NEW pool variant, no Serum dependency
    //
    // The old code checked "SwapBaseIn2" / "SwapBaseOut2" (capital S) which
    // would NEVER match — those new instruction variants were silently ignored.

    fn handle_amm(
        &mut self,
        ix: &DecodedInstruction,
        txn: &ParsedConfirmedTransactionWithStatusMeta,
    ) {
        match ix.name.as_str() {
            "swapBaseIn" | "swapBaseOut" | "swapBaseIn2" | "swapBaseOut2" => {}
            _ => return,
        }
        self.record_from_balances(txn, AMM, "RaydiumAMM");
    }

    // ─── Raydium CLMM ─────────────────────────────────────────────────────────

    fn handle_clmm(
        &mut self,
        ix: &DecodedInstruction,
        txn: &ParsedConfirmedTransactionWithStatusMeta,
    ) {
        if ix.name != "swap" && ix.name != "swapV2" { return; }
        self.record_from_balances(txn, CLMM, "RaydiumCLMM");
    }

    // ─── Shared: derive price from token balance deltas ───────────────────────

    fn record_from_balances(
        &mut self,
        txn: &ParsedConfirmedTransactionWithStatusMeta,
        slot: usize,
        dex_label: &'static str,
    ) {
        let (mint, price_scaled, sol_volume) = match self.price_from_balances(txn) {
            Some(v) => v,
            None    => return,
        };

        if !self.is_focused(&mint) { return; }
        if sol_volume < MIN_SOL_LAMPORTS { return; }

        let price_sol = price_scaled as f64 / 1_000_000_000.0;

        println!(
            "{icon} {dex:<12} SWAP | mint: {mint} | price: {p:.9} SOL/token | vol: {v:.4} SOL",
            icon = if slot == AMM { "🔵" } else { "🟢" },
            dex  = dex_label,
            mint = mint,
            p    = price_sol,
            v    = sol_volume as f64 / 1e9,
        );

        self.set(&mint, slot, DexPrice {
            price_scaled,
            price_sol,
            dex: dex_label,
            timestamp_ms: now_ms(),
        });
        self.check_arb(&mint);
    }

    fn price_from_balances(
        &self,
        txn: &ParsedConfirmedTransactionWithStatusMeta,
    ) -> Option<(String, u128, u64)> {
        let pre  = txn.meta.pre_token_balances.as_ref()?;
        let post = txn.meta.post_token_balances.as_ref()?;

        let pre_map: HashMap<u8, u64> = pre.iter().filter_map(|b| {
            let amt: u64 = b.ui_token_amount.amount.parse().ok()?;
            Some((b.account_index, amt))
        }).collect();

        let mut sol_delta:  u64 = 0;
        let mut best_mint:  Option<String> = None;
        let mut best_delta: u64 = 0;

        for b in post {
            let post_amt: u64 = b.ui_token_amount.amount.parse().unwrap_or(0);
            let pre_amt        = pre_map.get(&b.account_index).copied().unwrap_or(0);
            let delta          = post_amt.abs_diff(pre_amt);

            if b.mint == WSOL_MINT {
                if delta > sol_delta { sol_delta = delta; }
            } else if delta > best_delta {
                best_delta = delta;
                best_mint  = Some(b.mint.clone());
            }
        }

        let mint = best_mint?;
        if best_delta == 0 || sol_delta == 0 { return None; }

        let price_scaled = (sol_delta as u128)
            .saturating_mul(1_000_000_000)
            / best_delta as u128;

        Some((mint, price_scaled, sol_delta))
    }

    fn set(&mut self, mint: &str, idx: usize, price: DexPrice) {
        self.prices.entry(mint.to_string()).or_insert([None, None])[idx] = Some(price);
    }

    fn check_arb(&self, mint: &str) {
        let entry = match self.prices.get(mint) { Some(e) => e, None => return };
        let amm   = match entry[AMM].as_ref()   { Some(p) => p, None => return };
        let clmm  = match entry[CLMM].as_ref()  { Some(p) => p, None => return };

        // FIX: Reject stale prices. If either price is older than ~2 slots,
        // the comparison is meaningless — the spread may have already closed.
        let now = now_ms();
        if now.saturating_sub(amm.timestamp_ms)  > PRICE_TTL_MS { return; }
        if now.saturating_sub(clmm.timestamp_ms) > PRICE_TTL_MS { return; }

        let (buy_p, sell_p, buy_dex, sell_dex) =
            if amm.price_scaled < clmm.price_scaled {
                (amm.price_scaled, clmm.price_scaled, "RaydiumAMM", "RaydiumCLMM")
            } else {
                (clmm.price_scaled, amm.price_scaled, "RaydiumCLMM", "RaydiumAMM")
            };

        if buy_p == 0 { return; }

        let spread_bps = sell_p.saturating_sub(buy_p).saturating_mul(10_000) / buy_p;

        // FIX: Sanity-check the spread. A >5% gap between AMM and CLMM on the
        // same liquid token is almost impossible in reality — it means one price
        // came from a tiny illiquid pool or the balance delta is wrong (e.g. a
        // dust swap in a pool with very few decimal places). The 152% case you
        // saw is exactly this: the code was calculating a nonsense price from a
        // near-zero token delta and reporting it as a profit opportunity.
        if spread_bps > MAX_SANE_SPREAD_BPS {
            println!(
                "⚠️  Ignoring implausible {}-bps ({:.2}%) spread for {} — likely bad delta or illiquid pool",
                spread_bps, spread_bps as f64 / 100.0, mint
            );
            return;
        }

        // FIX: Use a fixed conservative backrun size for profit estimation.
        // The victim's swap volume is irrelevant to what we would actually trade.
        // Using the victim's vol inflated/deflated estimates randomly.
        let backrun_vol = MAX_BACKRUN_SOL;

        let gross_profit_lamps = (backrun_vol as u128).saturating_mul(spread_bps) / 10_000;
        let fee_lamps          = (backrun_vol as u128).saturating_mul(ROUND_TRIP_FEE_BPS as u128) / 10_000;
        let net_profit_lamps: i128 =
            gross_profit_lamps as i128 - fee_lamps as i128 - GAS_LAMPORTS as i128;

        let is_profitable = net_profit_lamps > 0;
        let beats_min     = spread_bps >= (ROUND_TRIP_FEE_BPS + MIN_NET_SPREAD_BPS) as u128;

        // Road to profit: % of break-even fee threshold this spread covers.
        // 100% = break-even. >100% = profitable. Shows how close each signal is.
        let road_pct = if ROUND_TRIP_FEE_BPS > 0 {
            (spread_bps * 100) / ROUND_TRIP_FEE_BPS as u128
        } else {
            0
        };

        let (header_icon, header_label) = if beats_min && is_profitable {
            ("🎯", "BACKRUN OPPORTUNITY — PROFITABLE")
        } else if spread_bps > 0 {
            ("⚡", "BACKRUN SIGNAL — SUB-THRESHOLD (fees > spread)")
        } else {
            return;
        };

        let road_str = format!("{}%  (break-even @ 100%)", road_pct);

        println!();
        println!("╔══════════════════════════════════════════════════════════════════╗");
        println!("║  {}  {:<48}║", header_icon, header_label);
        println!("╠══════════════════════════════════════════════════════════════════╣");
        println!("║  Token mint : {}  ║", mint);
        println!("║  Buy  on    : {:<12}  price = {:.9} SOL/token           ║", buy_dex,  buy_p  as f64 / 1e9);
        println!("║  Sell on    : {:<12}  price = {:.9} SOL/token           ║", sell_dex, sell_p as f64 / 1e9);
        println!("║  Spread     : {} bps  ({:.4}%)                        ║", spread_bps, spread_bps as f64 / 100.0);
        println!("║  Road→Profit: {:<52}║", road_str);
        if is_profitable {
            println!("║  Est profit : +{:.6} SOL  (1 SOL backrun, after fees+gas)   ║", net_profit_lamps as f64 / 1e9);
        } else {
            println!("║  Est profit : {:.6} SOL  (1 SOL backrun, loss after fees)   ║", net_profit_lamps as f64 / 1e9);
        }
        println!("╚══════════════════════════════════════════════════════════════════╝");
        println!();
    }
}