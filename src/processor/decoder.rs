use super::types::*;
use crate::processor::models::mapper::{
    instruction::InstructionAccountMapper,
    event::DecodedEvent,
};
use crate::processor::models::serialize::token_serializable::convert_to_serializable;
use raydium_amm_interface::instructions::RaydiumAmmProgramIx;
use raydium_clmm_swap_interface::instructions::RaydiumClmmSwapProgramIx;
use spl_token::instruction::TokenInstruction;
use crate::TransactionProcessor;

impl TransactionProcessor {
    pub fn decode_instructions(
        &self,
        compiled_instructions: &[TransactionInstructionWithParent],
        inner_instructions: &[TransactionInstructionWithParent],
        _decoded_event: &Option<DecodedEvent>,
    ) -> anyhow::Result<(Vec<DecodedInstruction>, Vec<DecodedInstruction>)> {
        let mut decoded_compiled = Vec::new();
        let mut decoded_inner = Vec::new();

        for ix in compiled_instructions {
            if let Some(decoded) = self.decode_single_instruction(ix)? {
                decoded_compiled.push(decoded);
            }
        }
        for ix in inner_instructions {
            if let Some(decoded) = self.decode_single_instruction(ix)? {
                decoded_inner.push(decoded);
            }
        }

        Ok((decoded_compiled, decoded_inner))
    }

    pub fn decode_single_instruction(
        &self,
        instruction: &TransactionInstructionWithParent,
    ) -> anyhow::Result<Option<DecodedInstruction>> {
        let pid = instruction.instruction.program_id;
        if pid == self.raydium_amm_program_id {
            self.decode_raydium_amm_instruction(instruction)
        } else if pid == self.raydium_clmm_program_id {
            self.decode_raydium_clmm_instruction(instruction)
        } else if pid == self.token_program_id {
            self.decode_token_instruction(instruction)
        } else {
            Ok(None)
        }
    }

    fn decode_raydium_amm_instruction(
        &self,
        instruction: &TransactionInstructionWithParent,
    ) -> anyhow::Result<Option<DecodedInstruction>> {
        match RaydiumAmmProgramIx::deserialize(&instruction.instruction.data) {
            Ok(decoded_ix) => {
                let ix_name = decoded_ix.name();
                let mapped_accounts = match self.raydium_amm_idl.map_accounts(
                    &instruction.instruction.accounts,
                    &ix_name,
                ) {
                    Ok(a) => a,
                    Err(_) => {
                        log::warn!("Raydium AMM: could not map accounts for '{}'", ix_name);
                        vec![]
                    }
                };
                let data = serde_json::to_value(&decoded_ix)
                    .map_err(|e| anyhow::anyhow!("Failed to serialize raydium amm ix: {:?}", e))?;
                Ok(Some(DecodedInstruction {
                    name: ix_name,
                    dex: "RaydiumAMM".to_string(),
                    accounts: mapped_accounts,
                    data,
                    event: None,
                    program_id: instruction.instruction.program_id,
                    parent_program_id: instruction.parent_program_id,
                }))
            }
            Err(_) => Ok(None),
        }
    }

    fn decode_raydium_clmm_instruction(
        &self,
        instruction: &TransactionInstructionWithParent,
    ) -> anyhow::Result<Option<DecodedInstruction>> {
        match RaydiumClmmSwapProgramIx::deserialize(&instruction.instruction.data) {
            Ok(decoded_ix) => {
                let ix_name = decoded_ix.name();
                let mapped_accounts = match self.raydium_clmm_idl.map_accounts(
                    &instruction.instruction.accounts,
                    &ix_name,
                ) {
                    Ok(a) => a,
                    Err(_) => {
                        log::warn!("Raydium CLMM: could not map accounts for '{}'", ix_name);
                        vec![]
                    }
                };

                // serde_json cannot serialise u128 fields (sqrt_price_limit_x64,
                // liquidity, etc.) — they exceed JSON's safe integer range and
                // produce "number out of range". We only need the name + amount
                // for arb detection, so build a minimal safe JSON object instead
                // of serialising the full decoded struct.
                let data = match &decoded_ix {
                    RaydiumClmmSwapProgramIx::Swap(args) => serde_json::json!({
                        "amount": args.amount,
                        "other_amount_threshold": args.other_amount_threshold,
                        "sqrt_price_limit_x64": args.sqrt_price_limit_x64.to_string(),
                        "is_base_input": args.is_base_input,
                    }),
                    RaydiumClmmSwapProgramIx::SwapV2(args) => serde_json::json!({
                        "amount": args.amount,
                        "other_amount_threshold": args.other_amount_threshold,
                        "sqrt_price_limit_x64": args.sqrt_price_limit_x64.to_string(),
                        "is_base_input": args.is_base_input,
                    }),
                    // For all other CLMM instructions (add/remove liquidity, etc.)
                    // we don't need the data — just record the name.
                    _ => serde_json::json!({ "instruction": ix_name }),
                };

                Ok(Some(DecodedInstruction {
                    name: ix_name,
                    dex: "RaydiumCLMM".to_string(),
                    accounts: mapped_accounts,
                    data,
                    event: None,
                    program_id: instruction.instruction.program_id,
                    parent_program_id: instruction.parent_program_id,
                }))
            }
            Err(_) => Ok(None),
        }
    }

    fn decode_token_instruction(
        &self,
        instruction: &TransactionInstructionWithParent,
    ) -> anyhow::Result<Option<DecodedInstruction>> {
        match TokenInstruction::unpack(&instruction.instruction.data) {
            Ok(decoded_ix) => {
                let ix_name = self.get_instruction_name_with_typename(&decoded_ix);
                let serializable_ix = convert_to_serializable(decoded_ix);
                let mapped_accounts = self.token_idl.map_accounts(
                    &instruction.instruction.accounts,
                    &ix_name,
                )?;
                let data = serde_json::to_value(serializable_ix)
                    .map_err(|e| anyhow::anyhow!("Failed to serialize token ix: {:?}", e))?;
                Ok(Some(DecodedInstruction {
                    name: ix_name,
                    dex: "Token".to_string(),
                    accounts: mapped_accounts,
                    data,
                    event: None,
                    program_id: instruction.instruction.program_id,
                    parent_program_id: instruction.parent_program_id,
                }))
            }
            Err(_) => Ok(None),
        }
    }
}