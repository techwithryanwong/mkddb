//! Explain output: text, JSON (Mongo-compatible-ish), tree view; optimizer trace
//! with considered alternatives and cost numbers; index bounds; rejected plans.
//! Plan stability: users can pin a plan hash / provide hints.
//!
//! TODO(M4): structures `ExplainNode { op, cost, rows_est, rows_actual, children,
//! index, bounds, details }` serialized to text/JSON; plus query profile counters
//! (rows examined, keys examined, time per stage) on actual execution.

use std::collections::BTreeMap;

#[derive(Debug, Default, Clone)]
pub struct ExplainNode {
    pub operator: String,
    pub estimated_rows: f64,
    pub actual_rows: Option<u64>,
    pub cost: f64,
    pub details: BTreeMap<String, String>,
    pub children: Vec<ExplainNode>,
}

pub fn render_text(root: &ExplainNode) -> String {
    fn walk(node: &ExplainNode, depth: usize, out: &mut String) {
        out.push_str(&format!(
            "{}{} (est rows {:.0}, cost {:.1})\n",
            "  ".repeat(depth),
            node.operator,
            node.estimated_rows,
            node.cost
        ));
        for c in &node.children {
            walk(c, depth + 1, out);
        }
    }
    let mut s = String::new();
    walk(root, 0, &mut s);
    s
}
