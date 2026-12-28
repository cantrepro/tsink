use super::ValueLane;

#[path = "ingest_pipeline.rs"]
mod pipeline;

fn lane_name(lane: ValueLane) -> &'static str {
    match lane {
        ValueLane::Numeric => "numeric",
        ValueLane::Blob => "blob",
    }
}
