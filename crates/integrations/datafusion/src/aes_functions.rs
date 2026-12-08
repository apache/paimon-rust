// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::sync::Arc;

use aws_lc_rs::aead::{self, Aad, LessSafeKey, Nonce, UnboundKey};
use aws_lc_rs::cipher::{
    self, DecryptionContext, EncryptionContext, PaddedBlockDecryptingKey, PaddedBlockEncryptingKey,
    UnboundCipherKey,
};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;

use crate::spark_functions::decoded;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Operation {
    Encrypt,
    Decrypt,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct AesFunction {
    operation: Operation,
    signature: Signature,
}

pub(crate) fn register(ctx: &SessionContext) {
    for (operation, volatility) in [
        (Operation::Encrypt, Volatility::Volatile),
        (Operation::Decrypt, Volatility::Immutable),
    ] {
        ctx.register_udf(ScalarUDF::from(AesFunction {
            operation,
            signature: Signature::user_defined(volatility),
        }));
    }
}

impl ScalarUDFImpl for AesFunction {
    fn name(&self) -> &str {
        match self.operation {
            Operation::Encrypt => "aes_encrypt",
            Operation::Decrypt => "aes_decrypt",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let max = if self.operation == Operation::Encrypt {
            6
        } else {
            5
        };
        if !(2..=max).contains(&types.len()) {
            return Err(DataFusionError::Plan(format!(
                "{} expects two to {max} arguments",
                self.name()
            )));
        }
        types
            .iter()
            .enumerate()
            .map(|(index, data_type)| {
                // Wide offsets avoid narrowing view arrays before the UDF runs.
                if matches!(index, 2 | 3) {
                    return Ok(DataType::LargeUtf8);
                }
                let data_type = decoded(data_type);
                if data_type.is_binary() || data_type.is_string() || data_type.is_null() {
                    Ok(DataType::LargeBinary)
                } else {
                    Err(DataFusionError::Plan(format!(
                        "{} argument {} requires binary or string input, got {data_type}",
                        self.name(),
                        index + 1
                    )))
                }
            })
            .collect()
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar_result = self.operation == Operation::Decrypt
            && args
                .args
                .iter()
                .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let arrays = argument_arrays(&args.args, args.number_rows)?;
        let argument_row = |index, row| {
            if matches!(&args.args[index], ColumnarValue::Scalar(_)) {
                0
            } else {
                row
            }
        };
        let input = arrays[0].as_binary::<i64>();
        let key = arrays[1].as_binary::<i64>();
        let names = arrays.get(2).map(|array| array.as_string::<i64>());
        let paddings = arrays.get(3).map(|array| array.as_string::<i64>());
        let binary_at = |index: usize, row: usize| {
            arrays.get(index).map_or(&[][..], |array| {
                array.as_binary::<i64>().value(argument_row(index, row))
            })
        };
        let mut output = BinaryBuilder::new();
        // Even literal encryption arguments must generate a fresh IV per row.
        let rows = if scalar_result { 1 } else { args.number_rows };
        for row in 0..rows {
            if arrays
                .iter()
                .enumerate()
                .any(|(index, array)| array.is_null(argument_row(index, row)))
            {
                output.append_null();
                continue;
            }
            let mode = Mode::parse(
                names.map_or("GCM", |array| array.value(argument_row(2, row))),
                paddings.map_or("DEFAULT", |array| array.value(argument_row(3, row))),
            )?;
            let input = input.value(argument_row(0, row));
            let key = AesKey::new(key.value(argument_row(1, row)))?;
            let value = match self.operation {
                Operation::Encrypt => {
                    mode.encrypt(input, key, binary_at(4, row), binary_at(5, row))?
                }
                Operation::Decrypt => mode.decrypt(input, key, binary_at(4, row))?,
            };
            check_output_size(output.values_slice().len(), value.len())?;
            output.append_value(value);
        }
        let output: ArrayRef = Arc::new(output.finish());
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                output.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

fn argument_arrays(args: &[ColumnarValue], number_rows: usize) -> Result<Vec<ArrayRef>> {
    // Materialize each scalar once, even when other arguments are arrays.
    args.iter()
        .map(|arg| {
            let rows = if matches!(arg, ColumnarValue::Scalar(_)) {
                1
            } else {
                number_rows
            };
            arg.to_array_of_size(rows)
        })
        .collect()
}

#[derive(Clone, Copy)]
enum Mode {
    Gcm,
    Cbc,
    Ecb,
}

struct AesKey<'a> {
    bytes: &'a [u8],
    aead: &'static aead::Algorithm,
    block: &'static cipher::Algorithm,
}

impl<'a> AesKey<'a> {
    fn new(bytes: &'a [u8]) -> Result<Self> {
        let (aead, block) = match bytes.len() {
            16 => (&aead::AES_128_GCM, &cipher::AES_128),
            24 => (&aead::AES_192_GCM, &cipher::AES_192),
            32 => (&aead::AES_256_GCM, &cipher::AES_256),
            _ => return Err(invalid("AES key must have 16, 24, or 32 bytes")),
        };
        Ok(Self { bytes, aead, block })
    }

    fn gcm(&self) -> Result<LessSafeKey> {
        UnboundKey::new(self.aead, self.bytes)
            .map(LessSafeKey::new)
            .map_err(|_| invalid("Could not initialize AES-GCM"))
    }
}

impl Mode {
    fn parse(mode: &str, padding: &str) -> Result<Self> {
        let mode = mode.to_ascii_uppercase();
        let padding = padding.to_ascii_uppercase();
        match (mode.as_str(), padding.as_str()) {
            ("GCM", "NONE" | "DEFAULT") => Ok(Self::Gcm),
            ("CBC", "PKCS" | "DEFAULT") => Ok(Self::Cbc),
            ("ECB", "PKCS" | "DEFAULT") => Ok(Self::Ecb),
            _ => Err(invalid("Unsupported AES mode and padding combination")),
        }
    }

    fn iv_len(self) -> usize {
        match self {
            Self::Gcm => 12,
            Self::Cbc => 16,
            Self::Ecb => 0,
        }
    }

    fn encrypt(self, input: &[u8], key: AesKey<'_>, iv: &[u8], aad: &[u8]) -> Result<Vec<u8>> {
        self.check_aad(aad)?;
        let mut generated = [0; 16];
        let iv = if iv.is_empty() {
            let iv = &mut generated[..self.iv_len()];
            if !iv.is_empty() {
                aws_lc_rs::rand::fill(iv).map_err(|_| invalid("Could not generate an AES IV"))?;
            }
            iv
        } else if iv.len() == self.iv_len() {
            iv
        } else {
            return Err(invalid("Invalid AES IV length"));
        };
        let mut ciphertext = input.to_vec();
        match self {
            Self::Gcm => {
                let nonce = Nonce::try_assume_unique_for_key(iv)
                    .map_err(|_| invalid("Invalid AES-GCM IV length"))?;
                key.gcm()?
                    .seal_in_place_append_tag(nonce, Aad::from(aad), &mut ciphertext)
                    .map_err(|_| invalid("AES encryption failed"))?;
            }
            Self::Cbc | Self::Ecb => {
                let block = UnboundCipherKey::new(key.block, key.bytes)
                    .map_err(|_| invalid("Could not initialize AES"))?;
                let (key, context) = match self {
                    Self::Cbc => (
                        PaddedBlockEncryptingKey::cbc_pkcs7(block),
                        EncryptionContext::Iv128(
                            iv.try_into()
                                .map_err(|_| invalid("Invalid AES-CBC IV length"))?,
                        ),
                    ),
                    _ => (
                        PaddedBlockEncryptingKey::ecb_pkcs7(block),
                        EncryptionContext::None,
                    ),
                };
                key.and_then(|key| key.less_safe_encrypt(&mut ciphertext, context))
                    .map_err(|_| invalid("AES encryption failed"))?;
            }
        }
        let mut output = Vec::with_capacity(iv.len() + ciphertext.len());
        output.extend_from_slice(iv);
        output.extend(ciphertext);
        Ok(output)
    }

    fn decrypt(self, input: &[u8], key: AesKey<'_>, aad: &[u8]) -> Result<Vec<u8>> {
        self.check_aad(aad)?;
        let (iv, ciphertext) = input
            .split_at_checked(self.iv_len())
            .ok_or_else(|| invalid("AES ciphertext is missing its IV"))?;
        let mut buffer = ciphertext.to_vec();
        let plaintext = match self {
            Self::Gcm => {
                let nonce = Nonce::try_assume_unique_for_key(iv)
                    .map_err(|_| invalid("Invalid AES-GCM IV length"))?;
                key.gcm()?.open_in_place(nonce, Aad::from(aad), &mut buffer)
            }
            Self::Cbc | Self::Ecb => {
                let block = UnboundCipherKey::new(key.block, key.bytes)
                    .map_err(|_| invalid("Could not initialize AES"))?;
                let (key, context) = match self {
                    Self::Cbc => (
                        PaddedBlockDecryptingKey::cbc_pkcs7(block),
                        DecryptionContext::Iv128(
                            iv.try_into()
                                .map_err(|_| invalid("Invalid AES-CBC IV length"))?,
                        ),
                    ),
                    _ => (
                        PaddedBlockDecryptingKey::ecb_pkcs7(block),
                        DecryptionContext::None,
                    ),
                };
                key.and_then(|key| key.decrypt(&mut buffer, context))
            }
        }
        .map_err(|_| invalid("AES decryption failed"))?;
        let length = plaintext.len();
        buffer.truncate(length);
        Ok(buffer)
    }

    fn check_aad(self, aad: &[u8]) -> Result<()> {
        if !matches!(self, Self::Gcm) && !aad.is_empty() {
            return Err(invalid("AES additional authenticated data requires GCM"));
        }
        Ok(())
    }
}

fn invalid(message: &str) -> DataFusionError {
    DataFusionError::Execution(message.to_string())
}

fn check_output_size(current_bytes: usize, value_bytes: usize) -> Result<()> {
    if current_bytes.saturating_add(value_bytes) > i32::MAX as usize {
        return Err(invalid(
            "AES result exceeds the Arrow Binary array size limit",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aes_keeps_scalars_single_row_in_mixed_batches() {
        let column = ScalarValue::LargeBinary(Some(b"row".to_vec()))
            .to_array_of_size(2)
            .unwrap();
        let args = [
            ColumnarValue::Array(Arc::clone(&column)),
            ColumnarValue::Scalar(ScalarValue::LargeBinary(Some(b"metadata".to_vec()))),
        ];
        let arrays = argument_arrays(&args, 2).unwrap();
        assert!(Arc::ptr_eq(&arrays[0], &column));
        assert_eq!(arrays[1].len(), 1);
    }

    #[test]
    fn aes_checks_total_output_bytes_before_appending() {
        let limit = i32::MAX as usize;
        check_output_size(limit - 1, 1).unwrap();
        assert!(matches!(
            check_output_size(limit - 1, 2),
            Err(DataFusionError::Execution(_))
        ));
    }
}
