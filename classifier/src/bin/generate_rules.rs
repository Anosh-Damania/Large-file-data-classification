use serde::{Deserialize, Serialize};
use std::fs::File;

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

fn main() {
    let mut rules = Vec::new();

    // Recreate the Persona 1 rule using the flexible AST
    rules.push(JsonRule {
        class_name: "class_combo_persona_1".to_string(),
        condition: JsonCondition::And {
            conditions: vec![
                JsonCondition::GreaterThan { col: "account_balance".to_string(), val: 5000.0 },
                JsonCondition::GreaterThan { col: "credit_score".to_string(), val: 500.0 },
                JsonCondition::Equals { col: "is_active".to_string(), val: 1.0 },
            ],
        },
    });

    // Test a generic feature rule!
    rules.push(JsonRule {
        class_name: "high_feature_42".to_string(),
        condition: JsonCondition::GreaterThan { col: "feature_42".to_string(), val: 95.0 },
    });

    let file = File::create("rules.json").unwrap();
    serde_json::to_writer_pretty(file, &rules).unwrap();
    println!("Successfully generated AST rules into rules.json");
}