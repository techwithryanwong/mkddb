//! Geospatial index: 2dsphere (S2 cells) and 2d (geohash/quadtree) with distance
//! queries and geometry predicates.
//!
//! TODO(M6):
//! - indexing: parse GeoJSON (Point, LineString, Polygon, Multi*, GeometryCollection),
//!   cover with S2 cells (2dsphere) or encode geohash cells (2d)
//! - queries: near + maxDistance (spherical distance), $geoWithin (polygon/circle/box),
//!   $geoIntersects; bbox scan over cells -> candidates -> exact geometry verify
//! - accuracy: haversine/earth radius 6378137 m (WGS84 consistency with Mongo)
//! - geometry validation errors; antimeridian handling; polygon winding

use mkdoc_core::Result;

use crate::spec::IndexSpec;
use crate::{Index, IndexKey, IndexStats, SlotRef};

pub struct GeoIndex {
    pub spec: IndexSpec,
}

/// TODO(M6): typed geo query.
pub enum GeoQuery {
    Near {
        lon: f64,
        lat: f64,
        max_meters: f64,
    },
    WithinBox {
        min_lon: f64,
        min_lat: f64,
        max_lon: f64,
        max_lat: f64,
    },
    Intersects(String),
}

impl GeoIndex {
    pub fn search(&self, _query: &GeoQuery) -> Result<Vec<SlotRef>> {
        todo!("M6: geo search")
    }
}

impl Index for GeoIndex {
    fn spec(&self) -> &IndexSpec {
        &self.spec
    }
    fn insert(&mut self, _key: &IndexKey, _doc: SlotRef) -> Result<()> {
        todo!("M6: geo insert")
    }
    fn remove(&mut self, _key: &IndexKey, _doc: SlotRef) -> Result<()> {
        todo!("M6: geo remove")
    }
    fn lookup_eq(&self, _key: &IndexKey) -> Result<Vec<SlotRef>> {
        todo!("M6: geo exact-cell lookup")
    }
    fn lookup_range(
        &self,
        _lo: std::ops::Bound<&IndexKey>,
        _hi: std::ops::Bound<&IndexKey>,
    ) -> Result<Vec<SlotRef>> {
        todo!("M6: geo cell-range lookup")
    }
    fn stats(&self) -> IndexStats {
        IndexStats::default()
    }
}
