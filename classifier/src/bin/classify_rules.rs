use crossbeam_channel::bounded;
use memchr::memchr;
use memmap2::MmapOptions;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::thread;
use std::time::Instant;

// --- 1. JSON Schema ---
#[derive(Serialize, Deserialize, Clone)]
pub struct JsonRule {
    pub class_name: String,
    pub condition: JsonCondition,
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(tag = "operator")]
pub enum JsonCondition {
    GreaterThan { col: String, val: f32 },
    LessThan { col: String, val: f32 },
    Between { col: String, min: f32, max: f32 },
    Equals { col: String, val: f32 },
    And { conditions: Vec<JsonCondition> },
    Or { conditions: Vec<JsonCondition> },
}

// --- 2. Compiled Fast Schema ---
pub struct CompiledRule {
    pub class_name: String,
    pub condition: FastCondition,
}

pub enum FastCondition {
    GreaterThan { col_idx: usize, val: f32 },
    LessThan { col_idx: usize, val: f32 },
    Between { col_idx: usize, min: f32, max: f32 },
    Equals { col_idx: usize, val: f32 },
    And { conditions: Vec<FastCondition> },
    Or { conditions: Vec<FastCondition> },
}

// --- 3. Compiler Functions ---
fn compile_rules(json_rules: Vec<JsonRule>, map: &HashMap<String, usize>) -> Vec<CompiledRule> {
    json_rules.into_iter().map(|rule| CompiledRule {
        class_name: rule.class_name,
        condition: compile_condition(rule.condition, map),
    }).collect()
}

fn compile_condition(cond: JsonCondition, map: &HashMap<String, usize>) -> FastCondition {
    match cond {
        JsonCondition::GreaterThan { col, val } => FastCondition::GreaterThan { 
            col_idx: *map.get(&col).expect(&format!("Invalid col: {}", col)), val 
        },
        JsonCondition::LessThan { col, val } => FastCondition::LessThan { 
            col_idx: *map.get(&col).expect(&format!("Invalid col: {}", col)), val 
        },
        JsonCondition::Between { col, min, max } => FastCondition::Between { 
            col_idx: *map.get(&col).expect(&format!("Invalid col: {}", col)), min, max 
        },
        JsonCondition::Equals { col, val } => FastCondition::Equals { 
            col_idx: *map.get(&col).expect(&format!("Invalid col: {}", col)), val 
        },
        JsonCondition::And { conditions } => FastCondition::And {
            conditions: conditions.into_iter().map(|c| compile_condition(c, map)).collect()
        },
        JsonCondition::Or { conditions } => FastCondition::Or {
            conditions: conditions.into_iter().map(|c| compile_condition(c, map)).collect()
        },
    }
}

// --- 4. Hot Loop Evaluator ---
fn evaluate(cond: &FastCondition, row_cols: &[&[u8]]) -> bool {
    match cond {
        FastCondition::GreaterThan { col_idx, val } => {
            let parsed = fast_parse_f32(row_cols[*col_idx]); 
            parsed > *val
        },
        FastCondition::LessThan { col_idx, val } => {
            let parsed = fast_parse_f32(row_cols[*col_idx]); 
            parsed < *val
        },
        FastCondition::Between { col_idx, min, max } => {
            let parsed = fast_parse_f32(row_cols[*col_idx]);
            parsed >= *min && parsed <= *max
        },
        FastCondition::Equals { col_idx, val } => {
            let parsed = fast_parse_f32(row_cols[*col_idx]);
            (parsed - *val).abs() < f32::EPSILON
        },
        FastCondition::And { conditions } => conditions.iter().all(|c| evaluate(c, row_cols)),
        FastCondition::Or { conditions } => conditions.iter().any(|c| evaluate(c, row_cols)),
    }
}

// Basic float parser (returns 0.0 if empty or invalid)
fn fast_parse_f32(bytes: &[u8]) -> f32 {
    unsafe { std::str::from_utf8_unchecked(bytes) }.parse::<f32>().unwrap_or(0.0)
}

fn main() {
    println!("Booting up dynamic AST classifier...");
    let start_time = Instant::now();

    // 1. Build the column mapping dictionary
    let mut column_map = HashMap::new();
    column_map.insert("customer_id".to_string(), 0);
    column_map.insert("account_balance".to_string(), 1);
    column_map.insert("credit_score".to_string(), 2);
    column_map.insert("age".to_string(), 3);
    column_map.insert("is_active".to_string(), 4);
    for i in 5..100 {
        column_map.insert(format!("feature_{}", i), i);
    }

    // 2. Load and Compile JSON
    let rules_file = File::open("rules.json").expect("Make sure to run generate_rules first!");
    let json_rules: Vec<JsonRule> = serde_json::from_reader(rules_file).unwrap();
    let compiled_rules = compile_rules(json_rules, &column_map);
    println!("Compiled {} rules successfully.", compiled_rules.len());

    let input_path = "../data-generator/massive_banking_data.csv";
    let output_path = "classified_customers.csv";

    // 3. Mmap & Channel Setup
    let file = File::open(input_path).expect("Failed to open data file");
    let mmap = unsafe { MmapOptions::new().map(&file).unwrap() };

    let (tx, rx) = bounded::<Vec<u8>>(100);
    let writer_thread = thread::spawn(move || {
        let out_file = File::create(output_path).unwrap();
        let mut writer = BufWriter::with_capacity(16 * 1024 * 1024, out_file);
        writer.write_all(b"customer_id,class_name\n").unwrap();

        while let Ok(chunk) = rx.recv() {
            writer.write_all(&chunk).unwrap();
        }
        writer.flush().unwrap();
    });

    // 4. Chunk Boundaries
    let chunk_size = 64 * 1024 * 1024;
    let mut chunks = Vec::new();
    let mut start = 0;

    while start < mmap.len() {
        let mut end = std::cmp::min(start + chunk_size, mmap.len());
        if end < mmap.len() {
            if let Some(newline_pos) = memchr(b'\n', &mmap[end..]) {
                end += newline_pos + 1;
            } else {
                end = mmap.len();
            }
        }
        chunks.push(&mmap[start..end]);
        start = end;
    }

    // 5. Parallel Execution
    chunks.into_par_iter().for_each_with(tx, |tx, chunk| {
        let mut local_output = Vec::with_capacity(2 * 1024 * 1024);

        for row in chunk.split(|&b| b == b'\n') {
            if row.is_empty() { continue; }

            // Split into raw byte array columns
            let cols: Vec<&[u8]> = row.split(|&b| b == b',').collect();
            if cols.is_empty() { continue; }
            
            let id_bytes = cols[0];

            // Evaluate against all rules
            for rule in &compiled_rules {
                if evaluate(&rule.condition, &cols) {
                    local_output.extend_from_slice(id_bytes);
                    local_output.push(b',');
                    local_output.extend_from_slice(rule.class_name.as_bytes());
                    local_output.push(b'\n');
                }
            }
        }

        if !local_output.is_empty() {
            tx.send(local_output).expect("Channel closed");
        }
    });

    writer_thread.join().unwrap();
    println!("Classification complete! Time taken: {:.2?}", start_time.elapsed());
}