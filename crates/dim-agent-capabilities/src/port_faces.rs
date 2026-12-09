use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Copy, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Empty {}

pub(crate) async fn read<T, E, F: Future<Output = Result<T, E>>>(
    cancel: CancellationToken,
    cancelled: impl FnOnce() -> E,
    read: impl FnOnce(CancellationToken) -> F,
) -> Result<T, E> {
    if cancel.is_cancelled() {
        return Err(cancelled());
    }
    let child = cancel.child_token();
    let _abandoned = child.clone().drop_guard();
    tokio::select! {
        result = read(child) => result,
        _ = cancel.cancelled() => Err(cancelled()),
    }
}
