//! Ported from github.com/grafana/mimir/pkg/streamingpromql/types/functions.go.

use mimir_promql::posrange::PositionRange;

use crate::types::annotations::Annotation;

pub type AnnotationGenerator = Box<dyn Fn(&str, PositionRange) -> Annotation + Send + Sync>;
pub type EmitAnnotationFunc = Box<dyn Fn(AnnotationGenerator) + Send + Sync>;
/// Borrowed annotation sink used on hot paths. Callers pass a stack closure, so emitting an
/// annotation does not require a boxed closure or a shared/mutex-protected buffer per series.
pub type EmitAnnotationCallback<'a> = dyn FnMut(AnnotationGenerator) + 'a;

pub fn emit_with(
    emit: &EmitAnnotationFunc,
    f: impl Fn(PositionRange) -> Annotation + Send + Sync + 'static,
) {
    emit(Box::new(move |_metric_name, pos| f(pos)));
}
